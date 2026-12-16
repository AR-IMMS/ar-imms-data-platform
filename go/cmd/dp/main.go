package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/planner"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/runner"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/telemetry"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/watch"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "validate":
		err = runValidate(os.Args[2:])
	case "provision":
		err = runProvision(ctx, os.Args[2:])
	case "watch":
		err = runWatch(ctx, os.Args[2:])
	case "planner":
		err = runPlanner(ctx, os.Args[2:])
	case "worker":
		err = runWorker(ctx, os.Args[2:])
	case "run-local":
		err = runLocalCmd(ctx, os.Args[2:])
	case "replay":
		err = runReplay(ctx, os.Args[2:])
	case "backfill":
		err = runBackfill(ctx, os.Args[2:])
	case "dlq":
		err = runDLQ(ctx, os.Args[2:])
	case "telemetry-ingest":
		err = runTelemetryIngest(ctx, os.Args[2:])
	case "telemetry-sink":
		err = runTelemetrySink(ctx, os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "dp - AR-IMMS Data Platform CLI")
	fmt.Fprintln(os.Stderr, "Subcommands:")
	fmt.Fprintln(os.Stderr, "  validate     Validate YAML definitions against JSON schemas")
	fmt.Fprintln(os.Stderr, "  provision    Provision NATS JetStream streams, KV buckets, and disjoint consumers")
	fmt.Fprintln(os.Stderr, "  watch        Scan chaos-runner runs/ and emit DP_RUNS events")
	fmt.Fprintln(os.Stderr, "  planner      Run stateless DAG planner (DP_RUNS + DP_EVENTS -> DP_TASKS)")
	fmt.Fprintln(os.Stderr, "  worker       Run a stage pull-consumer worker (--stage extract|normalize)")
	fmt.Fprintln(os.Stderr, "  run-local    Run L0+L1 ingestion in-process on a local fixture (no NATS)")
	fmt.Fprintln(os.Stderr, "  replay       Re-run pipeline from stored layer (--from-stage normalize|align|features|labels)")
	fmt.Fprintln(os.Stderr, "  backfill     Scan chaos runs/ once and enqueue ready experiments")
	fmt.Fprintln(os.Stderr, "  dlq          Inspect or retry dead-letter queue entries (dlq list | dlq retry)")
	fmt.Fprintln(os.Stderr, "  telemetry-ingest  Receive OTLP/HTTP JSON and publish to NATS TELEMETRY stream")
	fmt.Fprintln(os.Stderr, "  telemetry-sink    Consume NATS TELEMETRY stream and write Zstd Parquet files")
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func connectJS(natsURL string) (*nats.Conn, jetstream.JetStream, error) {
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return nil, nil, fmt.Errorf("connect nats %s: %w", natsURL, err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	defsDir := fs.String("definitions", "definitions", "path to definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "path to definition JSON schemas directory")
	asJSON := fs.Bool("json", false, "output bundle hashes as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"bundle_hash": bundle.BundleHash,
			"hashes":      bundle.Hashes,
			"counts": map[string]int{
				"sources":     len(bundle.Sources),
				"metrics":     len(bundle.Metrics),
				"log_streams": len(bundle.LogStreams),
				"traces":      len(bundle.Traces),
				"topology":    len(bundle.Topology),
				"denylists":   len(bundle.Denylists),
				"features":    len(bundle.Features),
				"labels":      len(bundle.Labels),
				"eval_suites": len(bundle.EvalSuites),
			},
		})
	}

	fmt.Printf("definitions valid: bundle_hash=%s sources=%d metrics=%d logs=%d traces=%d\n",
		bundle.BundleHash[:12], len(bundle.Sources), len(bundle.Metrics), len(bundle.LogStreams), len(bundle.Traces))
	return nil
}

func runProvision(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("provision", flag.ContinueOnError)
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	telemetryMaxAgeFlag := fs.String("telemetry-max-age", envOr(bus.EnvTelemetryMaxAge, bus.DefaultTelemetryMaxAge.String()), "MaxAge retention for NATS TELEMETRY stream")
	if err := fs.Parse(args); err != nil {
		return err
	}
	telemetryMaxAge, err := time.ParseDuration(*telemetryMaxAgeFlag)
	if err != nil {
		return fmt.Errorf("invalid --telemetry-max-age %q: %w", *telemetryMaxAgeFlag, err)
	}
	if telemetryMaxAge <= 0 {
		return fmt.Errorf("--telemetry-max-age %q must be positive", *telemetryMaxAgeFlag)
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	opts := bus.DefaultProvisionOptions()
	opts.TelemetryMaxAge = telemetryMaxAge
	if err := bus.Provision(ctx, js, opts); err != nil {
		return err
	}
	fmt.Printf("provisioned JetStream streams (telemetry_max_age=%s), KV buckets, and %d disjoint consumers\n", opts.TelemetryMaxAge, len(bus.TaskConsumerSpecs()))
	return nil
}

func runWatch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	runsDir := fs.String("runs-dir", envOr("CHAOS_RUNS_DIR", "../ar-imms-infra/tools/chaos-runner/runs"), "chaos-runner runs directory")
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	settle := fs.Duration("settle-delay", 60*time.Second, "delay after recovery.end before extraction")
	interval := fs.Duration("interval", 10*time.Second, "poll interval")
	once := fs.Bool("once", false, "scan once and exit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	pub := bus.NewPublisher(js)

	w := watch.NewWatcher(*runsDir, *settle, 5)
	for {
		res, err := w.Scan(ctx)
		if err != nil {
			return err
		}
		for _, warn := range res.Warnings {
			fmt.Fprintf(os.Stderr, "WARN: %s\n", warn)
		}
		for _, ev := range res.Ready {
			if err := pub.PublishRunReady(ctx, ev); err != nil {
				return err
			}
			fmt.Printf("published run ready: %s\n", ev.ExperimentKey)
		}
		if *once {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(*interval):
		}
	}
}

func runBackfill(ctx context.Context, args []string) error {
	return runWatch(ctx, append([]string{"--once"}, args...))
}

func runPlanner(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("planner", flag.ContinueOnError)
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	dataRoot := fs.String("data-root", envOr("DP_DATA_ROOT", "./data"), "data storage root")
	defsDir := fs.String("definitions", "definitions", "definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "schemas directory")
	codeVer := fs.String("code-version", envOr("DP_CODE_VERSION", "0.1.0-dev"), "code version")
	if err := fs.Parse(args); err != nil {
		return err
	}
	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}
	store, err := storage.NewLocalFS(*dataRoot)
	if err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	p, err := planner.NewPlanner(js, store, bundle, bus.NewPublisher(js), *codeVer)
	if err != nil {
		return err
	}
	fmt.Println("planner running...")
	err = p.Run(ctx)
	if err == context.Canceled {
		return nil
	}
	return err
}

func runWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	stage := fs.String("stage", "", "consumer stage (extract|normalize)")
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	dataRoot := fs.String("data-root", envOr("DP_DATA_ROOT", "./data"), "data storage root")
	defsDir := fs.String("definitions", "definitions", "definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "schemas directory")
	codeVer := fs.String("code-version", envOr("DP_CODE_VERSION", "0.1.0-dev"), "code version")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *stage != task.StageExtract && *stage != task.StageNormalize {
		return fmt.Errorf("invalid --stage %q (Go worker supports extract|normalize)", *stage)
	}
	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}
	store, err := storage.NewLocalFS(*dataRoot)
	if err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	disp := runner.NewDispatcher(store, bundle, *codeVer)
	w := bus.NewWorker(js, bus.NewPublisher(js), bus.WorkerConfig{ConsumerName: *stage}, disp.HandleTask)
	fmt.Printf("worker listening on consumer=%s...\n", *stage)
	err = w.Run(ctx)
	if err == context.Canceled {
		return nil
	}
	return err
}

func runLocalCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run-local", flag.ContinueOnError)
	fixtureDir := fs.String("fixture", "testdata/fixtures/run-fixture-01", "fixture run directory")
	dataRoot := fs.String("data-root", envOr("DP_DATA_ROOT", ".local-data"), "data storage root")
	defsDir := fs.String("definitions", "definitions", "definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "schemas directory")
	codeVer := fs.String("code-version", envOr("DP_CODE_VERSION", "0.1.0-dev"), "code version")
	if err := fs.Parse(args); err != nil {
		return err
	}
	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}
	store, err := storage.NewLocalFS(*dataRoot)
	if err != nil {
		return err
	}
	disp := runner.NewDispatcher(store, bundle, *codeVer)
	sum, err := runner.RunLocal(ctx, disp, *fixtureDir)
	if err != nil {
		return err
	}
	fmt.Printf("run-local completed: experiments=%d tasks=%d manifests=%d data_root=%s\n",
		sum.Experiments, sum.TasksRun, len(sum.Manifests), *dataRoot)
	return nil
}

func runReplay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fromStage := fs.String("from-stage", task.StageNormalize, "stage to replay from (normalize|align|features|labels)")
	runID := fs.String("run-id", "", "optional run_id filter")
	localMode := fs.Bool("local", false, "execute replay in-process without NATS (supported for normalize)")
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	dataRoot := fs.String("data-root", envOr("DP_DATA_ROOT", "./data"), "data storage root")
	defsDir := fs.String("definitions", "definitions", "definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "schemas directory")
	codeVer := fs.String("code-version", envOr("DP_CODE_VERSION", "0.1.0-dev"), "code version")
	if err := fs.Parse(args); err != nil {
		return err
	}
	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}
	store, err := storage.NewLocalFS(*dataRoot)
	if err != nil {
		return err
	}
	opts := planner.ReplayOptions{FromStage: *fromStage, RunID: *runID, CodeVersion: *codeVer}

	if *localMode {
		if *fromStage != task.StageNormalize {
			return fmt.Errorf("--local replay only supports --from-stage normalize in Phase 1")
		}
		disp := runner.NewDispatcher(store, bundle, *codeVer)
		sum, err := runner.ReplayLocal(ctx, disp, bundle, opts)
		if err != nil {
			return err
		}
		fmt.Printf("replay --local completed: stage=%s experiments=%d tasks=%d upstream_calls=0\n",
			*fromStage, sum.Experiments, sum.TasksRun)
		return nil
	}

	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	res, err := planner.Replay(ctx, store, bundle, bus.NewPublisher(js), opts)
	if err != nil {
		return err
	}
	fmt.Printf("replay enqueued: stage=%s tasks=%d upstream_calls=0\n", *fromStage, len(res.Enqueued))
	return nil
}

func runDLQ(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: dp dlq <list|retry> [flags]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("dlq "+sub, flag.ContinueOnError)
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	taskID := fs.String("task-id", "", "specific task_id to retry (empty = all)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	switch sub {
	case "list":
		entries, err := bus.ListDLQ(ctx, js)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(entries)
	case "retry":
		var ids []string
		if *taskID != "" {
			ids = []string{*taskID}
		}
		n, err := bus.RetryDLQ(ctx, js, bus.NewPublisher(js), ids...)
		if err != nil {
			return err
		}
		fmt.Printf("retried %d DLQ task(s)\n", n)
		return nil
	default:
		return fmt.Errorf("unknown dlq action %q (expected list|retry)", sub)
	}
}

func runTelemetryIngest(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("telemetry-ingest", flag.ContinueOnError)
	listen := fs.String("listen", envOr("DP_TELEMETRY_LISTEN", ":4318"), "OTLP/HTTP JSON listen address")
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	pub, err := telemetry.NewJetStreamPublisher(js)
	if err != nil {
		return err
	}
	ing, err := telemetry.NewIngestor(pub)
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              *listen,
		Handler:           ing,
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		fmt.Printf("telemetry-ingest listening on %s...\n", *listen)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return <-errCh
	case err := <-errCh:
		return err
	}
}

func runTelemetrySink(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("telemetry-sink", flag.ContinueOnError)
	natsURL := fs.String("nats-url", envOr("NATS_URL", nats.DefaultURL), "NATS server URL")
	dataRoot := fs.String("data-root", envOr("DP_DATA_ROOT", "./data"), "data storage root")
	consumer := fs.String("consumer", bus.ConsumerParquetSink, "durable JetStream consumer name")
	batchSize := fs.Int("batch-size", 2000, "max rows per Parquet flush")
	flushInterval := fs.Duration("flush-interval", 5*time.Second, "max time before flushing buffered rows")
	if err := fs.Parse(args); err != nil {
		return err
	}
	store, err := storage.NewLocalFS(*dataRoot)
	if err != nil {
		return err
	}
	nc, js, err := connectJS(*natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()

	sink, err := telemetry.NewParquetSink(js, store, telemetry.SinkConfig{
		ConsumerName:  *consumer,
		BatchSize:     *batchSize,
		FlushInterval: *flushInterval,
	})
	if err != nil {
		return err
	}
	fmt.Printf("telemetry-sink consuming stream=%s consumer=%s...\n", bus.StreamTelemetry, *consumer)
	return sink.Run(ctx)
}
