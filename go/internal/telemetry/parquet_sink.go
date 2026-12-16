package telemetry

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

// SinkConfig configures batching and pull behavior for ParquetSink.
type SinkConfig struct {
	ConsumerName  string
	BatchSize     int
	FlushInterval time.Duration
	AckWait       time.Duration
	MaxAckPending int
	FetchWait     time.Duration
}

// DefaultSinkConfig returns balanced defaults for streaming Parquet ingestion.
func DefaultSinkConfig() SinkConfig {
	return SinkConfig{
		ConsumerName:  bus.ConsumerParquetSink,
		BatchSize:     2000,
		FlushInterval: 5 * time.Second,
		AckWait:       60 * time.Second,
		MaxAckPending: 1024,
		FetchWait:     500 * time.Millisecond,
	}
}

func (c SinkConfig) withDefaults() SinkConfig {
	d := DefaultSinkConfig()
	if strings.TrimSpace(c.ConsumerName) == "" {
		c.ConsumerName = d.ConsumerName
	}
	if c.BatchSize <= 0 {
		c.BatchSize = d.BatchSize
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = d.FlushInterval
	}
	if c.AckWait <= 0 {
		c.AckWait = d.AckWait
	}
	if c.MaxAckPending <= 0 {
		c.MaxAckPending = d.MaxAckPending
	}
	if c.FetchWait <= 0 {
		c.FetchWait = d.FetchWait
	}
	return c
}

// ParquetSink consumes telemetry.metrics and telemetry.logs from NATS JetStream
// and writes batched Zstd-compressed Parquet files partitioned by UTC date.
type ParquetSink struct {
	js    jetstream.JetStream
	store storage.Store
	cfg   SinkConfig
	now   func() time.Time
}

// NewParquetSink constructs a ParquetSink.
func NewParquetSink(js jetstream.JetStream, store storage.Store, cfg SinkConfig) (*ParquetSink, error) {
	if js == nil {
		return nil, fmt.Errorf("jetstream client is required")
	}
	if store == nil {
		return nil, fmt.Errorf("storage store is required")
	}
	return &ParquetSink{
		js:    js,
		store: store,
		cfg:   cfg.withDefaults(),
		now:   func() time.Time { return time.Now().UTC() },
	}, nil
}

// Run consumes telemetry messages until ctx is canceled, flushing any remaining buffered rows before returning.
func (s *ParquetSink) Run(ctx context.Context) error {
	cons, err := s.js.CreateOrUpdateConsumer(ctx, bus.StreamTelemetry, jetstream.ConsumerConfig{
		Name:           s.cfg.ConsumerName,
		Durable:        s.cfg.ConsumerName,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        s.cfg.AckWait,
		MaxAckPending:  s.cfg.MaxAckPending,
		FilterSubjects: []string{bus.SubjectTelemetryMetrics, bus.SubjectTelemetryLogs},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return fmt.Errorf("ensure consumer %s: %w", s.cfg.ConsumerName, err)
	}

	var (
		metricRows []normalize.MetricRow
		logRows    []normalize.LogRow
		pending    []jetstream.Msg
	)

	flush := func(flushCtx context.Context) error {
		if len(metricRows) == 0 && len(logRows) == 0 && len(pending) == 0 {
			return nil
		}
		if err := s.writeAndAck(flushCtx, metricRows, logRows, pending); err != nil {
			return err
		}
		metricRows = nil
		logRows = nil
		pending = nil
		return nil
	}

	ticker := time.NewTicker(s.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = flush(flushCtx)
			return nil
		case <-ticker.C:
			if err := flush(ctx); err != nil {
				return err
			}
		default:
		}

		fetchSize := s.cfg.BatchSize - (len(metricRows) + len(logRows))
		if fetchSize < 1 {
			fetchSize = 1
		}
		if fetchSize > 256 {
			fetchSize = 256
		}
		batch, err := cons.Fetch(fetchSize, jetstream.FetchMaxWait(s.cfg.FetchWait))
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			if errors.Is(err, context.DeadlineExceeded) {
				goto maybeTicker
			}
			return fmt.Errorf("fetch telemetry batch: %w", err)
		}

		for msg := range batch.Messages() {
			switch msg.Subject() {
			case bus.SubjectTelemetryMetrics:
				rows, decErr := DecodeOTLPMetricsJSON(msg.Data())
				if decErr != nil {
					_ = msg.Term()
					continue
				}
				metricRows = append(metricRows, rows...)
				pending = append(pending, msg)
			case bus.SubjectTelemetryLogs:
				rows, decErr := DecodeOTLPLogsJSON(msg.Data())
				if decErr != nil {
					_ = msg.Term()
					continue
				}
				logRows = append(logRows, rows...)
				pending = append(pending, msg)
			default:
				_ = msg.Term()
			}

			if len(metricRows)+len(logRows) >= s.cfg.BatchSize {
				if err := flush(ctx); err != nil {
					return err
				}
			}
		}

	maybeTicker:
		select {
		case <-ticker.C:
			if err := flush(ctx); err != nil {
				return err
			}
		default:
		}
	}
}

func (s *ParquetSink) writeAndAck(
	ctx context.Context,
	metricRows []normalize.MetricRow,
	logRows []normalize.LogRow,
	pending []jetstream.Msg,
) error {
	now := s.now().UTC()
	if err := writePartitionedParquet(ctx, s.store, "metrics", now, metricRows, func(r normalize.MetricRow) int64 { return r.TsMs }); err != nil {
		nakAll(pending)
		return err
	}
	if err := writePartitionedParquet(ctx, s.store, "logs", now, logRows, func(r normalize.LogRow) int64 { return r.TsMs }); err != nil {
		nakAll(pending)
		return err
	}
	for _, msg := range pending {
		if err := msg.Ack(); err != nil {
			return fmt.Errorf("ack telemetry msg: %w", err)
		}
	}
	return nil
}

func writePartitionedParquet[T any](
	ctx context.Context,
	store storage.Store,
	signal string,
	fallback time.Time,
	rows []T,
	tsMillis func(T) int64,
) error {
	if len(rows) == 0 {
		return nil
	}
	byDate := make(map[string][]T)
	var dates []string
	for _, r := range rows {
		ts := fallback
		if ms := tsMillis(r); ms > 0 {
			ts = time.UnixMilli(ms).UTC()
		}
		dt := ts.Format("2006-01-02")
		if _, exists := byDate[dt]; !exists {
			dates = append(dates, dt)
		}
		byDate[dt] = append(byDate[dt], r)
	}
	for _, dt := range dates {
		id := strings.ReplaceAll(uuid.NewString(), "-", "")[:8]
		relPath := path.Join("telemetry", signal, "dt="+dt, fmt.Sprintf("part-%d-%s.parquet", fallback.UnixMilli(), id))
		if _, err := parquetio.WriteFile(ctx, store, relPath, byDate[dt]); err != nil {
			return err
		}
	}
	return nil
}

func nakAll(msgs []jetstream.Msg) {
	for _, msg := range msgs {
		_ = msg.Nak()
	}
}
