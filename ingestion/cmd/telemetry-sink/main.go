package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/consumer"
	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/uploader"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	var (
		natsURL       = flag.String("nats-url", envOrDefault("NATS_URL", "nats://127.0.0.1:4222"), "NATS server URL")
		stream        = flag.String("stream", envOrDefault("TELEMETRY_STREAM", "OTEL_TELEMETRY"), "JetStream stream name")
		consumerName  = flag.String("consumer", envOrDefault("TELEMETRY_CONSUMER", "telemetry-sink"), "JetStream durable consumer name")
		subject       = flag.String("subject", envOrDefault("TELEMETRY_SUBJECT", "otel.>"), "NATS subject filter")
		dlqSubject    = flag.String("dlq-subject", envOrDefault("TELEMETRY_DLQ_SUBJECT", "dp.dlq.telemetry"), "DLQ subject")
		denylistPath  = flag.String("denylist", envOrDefault("DENYLIST_PATH", "definitions/leakage/denylist.yaml"), "Path to LeakageDenylist YAML")
		outputMode    = flag.String("output-mode", envOrDefault("SINK_OUTPUT_MODE", "local"), "Storage mode: local or r2")
		dataRoot      = flag.String("data-root", envOrDefault("DP_DATA_ROOT", ".local-data"), "LocalFS root directory")
		flushInterval  = flag.Duration("flush-interval", 15*time.Second, "Parquet batch flush interval")
		flushMaxRows   = flag.Int("flush-max-rows", 5000, "Max rows buffered per date partition before flush")
		otlpHTTPListen = flag.String("otlp-http-listen", envOrDefault("OTLP_HTTP_LISTEN", ":4318"), "OTLP JSON HTTP bridge listen address (empty to disable)")
	)
	flag.Parse()

	dl, err := normalize.LoadDenylistFile(*denylistPath)
	if err != nil {
		log.Fatalf("load denylist: %v", err)
	}

	var up uploader.Uploader
	switch *outputMode {
	case "local":
		up, err = uploader.NewLocalFS(*dataRoot)
	case "r2":
		up, err = uploader.NewR2Uploader(uploader.R2Config{
			Endpoint:        os.Getenv("R2_ENDPOINT"),
			Bucket:          os.Getenv("R2_BUCKET"),
			AccessKeyID:     os.Getenv("R2_ACCESS_KEY_ID"),
			SecretAccessKey: os.Getenv("R2_SECRET_ACCESS_KEY"),
			Prefix:          os.Getenv("R2_PREFIX"),
		})
	default:
		log.Fatalf("unsupported --output-mode=%q (want local or r2)", *outputMode)
	}
	if err != nil {
		log.Fatalf("init uploader (%s): %v", *outputMode, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(*natsURL)
	if err != nil {
		log.Fatalf("connect nats %s: %v", *natsURL, err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatalf("init jetstream: %v", err)
	}

	consCfg := consumer.Config{
		Stream:       *stream,
		ConsumerName: *consumerName,
		DLQSubject:   *dlqSubject,
	}
	if err := consumer.EnsureTopology(ctx, js, consCfg); err != nil {
		log.Fatalf("ensure jetstream topology: %v", err)
	}

	var httpSrv *http.Server
	if *otlpHTTPListen != "" {
		httpSrv = NewOTLPHTTPServer(*otlpHTTPListen, js)
		go func() {
			log.Printf("otlp-http bridge listening on %s", *otlpHTTPListen)
			if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("otlp-http bridge failed: %v", err)
			}
		}()
	}

	buf := NewPartitionBuffer(up, *flushMaxRows)
	go buf.RunPeriodicFlush(ctx, *flushInterval)

	log.Printf("telemetry-sink ready stream=%s consumer=%s subject=%s mode=%s flush=%s max_rows=%d", *stream, *consumerName, *subject, *outputMode, *flushInterval, *flushMaxRows)

	c := consumer.New(js, consCfg, func(msgCtx context.Context, subj string, payload []byte) error {
		if len(payload) == 0 {
			return fmt.Errorf("%w: empty payload on %s", consumer.ErrPermanent, subj)
		}
		ingestedAt := time.Now().UTC()

		switch {
		case strings.Contains(subj, "metrics"):
			recs, err := normalize.DecodeOTLPMetricsJSON(payload, ingestedAt, dl)
			if len(recs) > 0 {
				if addErr := buf.AddMetrics(msgCtx, recs); addErr != nil {
					return addErr
				}
			}
			if err != nil {
				if errors.Is(err, normalize.ErrInvalidRecord) {
					return fmt.Errorf("%w: %v", consumer.ErrPermanent, err)
				}
				return err
			}
			return nil
		case strings.Contains(subj, "logs"):
			recs, err := normalize.DecodeOTLPLogsJSON(payload, ingestedAt, dl)
			if len(recs) > 0 {
				if addErr := buf.AddLogs(msgCtx, recs); addErr != nil {
					return addErr
				}
			}
			if err != nil {
				if errors.Is(err, normalize.ErrInvalidRecord) {
					return fmt.Errorf("%w: %v", consumer.ErrPermanent, err)
				}
				return err
			}
			return nil
		default:
			return fmt.Errorf("%w: unsupported telemetry subject %s", consumer.ErrPermanent, subj)
		}
	})

	if err := c.Start(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("consumer stopped with error: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if httpSrv != nil {
		_ = httpSrv.Shutdown(shutdownCtx)
	}
	if err := buf.FlushAll(shutdownCtx); err != nil {
		log.Printf("telemetry-sink final flush warning: %v", err)
	}
	log.Println("telemetry-sink shutdown complete")
}
