package bus

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamRuns      = "DP_RUNS"
	StreamTasks     = "DP_TASKS"
	StreamEvents    = "DP_EVENTS"
	StreamDLQ       = "DP_DLQ"
	StreamTelemetry = "TELEMETRY"

	SubjectTelemetryMetrics = "telemetry.metrics"
	SubjectTelemetryLogs    = "telemetry.logs"
	SubjectTelemetryTraces  = "telemetry.traces"

	ConsumerParquetSink = "parquet_sink"

	DefaultTelemetryMaxAge = 24 * time.Hour
	EnvTelemetryMaxAge     = "DP_TELEMETRY_MAX_AGE"

	BucketTaskState = "dp_task_state"
	BucketRegistry  = "dp_registry"
)

// ConsumerSpec describes one durable pull consumer on DP_TASKS.
type ConsumerSpec struct {
	Name          string
	FilterSubject string
}

// TaskConsumerSpecs returns the 8 strictly disjoint consumers for DP_TASKS.
func TaskConsumerSpecs() []ConsumerSpec {
	return []ConsumerSpec{
		{Name: "extract", FilterSubject: "dp.task.extract.*"},
		{Name: "normalize", FilterSubject: "dp.task.normalize.*"},
		{Name: "align", FilterSubject: "dp.task.align"},
		{Name: "enrich", FilterSubject: "dp.task.enrich"},
		{Name: "features", FilterSubject: "dp.task.features"},
		{Name: "labels", FilterSubject: "dp.task.labels"},
		{Name: "dataset", FilterSubject: "dp.task.dataset"},
		{Name: "evaluate", FilterSubject: "dp.task.evaluate"},
	}
}

// ProvisionOptions tunes JetStream stream and consumer parameters.
type ProvisionOptions struct {
	AckWait         time.Duration
	MaxDeliver      int
	BackOff         []time.Duration
	MaxAckPending   int
	Duplicates      time.Duration
	Replicas        int
	TelemetryMaxAge time.Duration
}

// DefaultProvisionOptions returns production-grade JetStream settings.
func DefaultProvisionOptions() ProvisionOptions {
	return ProvisionOptions{
		AckWait:         2 * time.Minute,
		MaxDeliver:      6,
		BackOff:         []time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute},
		MaxAckPending:   16,
		Duplicates:      10 * time.Minute,
		Replicas:        1,
		TelemetryMaxAge: DefaultTelemetryMaxAge,
	}
}

// TelemetryMaxAgeFromEnv reads DP_TELEMETRY_MAX_AGE and defaults to DefaultTelemetryMaxAge (24h).
func TelemetryMaxAgeFromEnv() (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(EnvTelemetryMaxAge))
	if raw == "" {
		return DefaultTelemetryMaxAge, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("parse %s=%q: %w", EnvTelemetryMaxAge, raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s=%q must be positive", EnvTelemetryMaxAge, raw)
	}
	return d, nil
}

// Provision creates or updates all AR-IMMS Data Platform streams, KV buckets, and disjoint consumers.
func Provision(ctx context.Context, js jetstream.JetStream, opts ProvisionOptions) error {
	if opts.AckWait <= 0 {
		opts.AckWait = 2 * time.Minute
	}
	if opts.MaxDeliver <= 0 {
		opts.MaxDeliver = 6
	}
	if opts.MaxAckPending <= 0 {
		opts.MaxAckPending = 16
	}
	if opts.Duplicates <= 0 {
		opts.Duplicates = 10 * time.Minute
	}
	if opts.Replicas <= 0 {
		opts.Replicas = 1
	}
	if opts.TelemetryMaxAge <= 0 {
		opts.TelemetryMaxAge = DefaultTelemetryMaxAge
	}

	specs := TaskConsumerSpecs()
	filters := make([]string, len(specs))
	for i, s := range specs {
		filters[i] = s.FilterSubject
	}
	if err := ValidateDisjointSubjects(filters); err != nil {
		return err
	}

	streams := []jetstream.StreamConfig{
		{
			Name:      StreamRuns,
			Subjects:  []string{"dp.runs.>"},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    90 * 24 * time.Hour,
			Replicas:  opts.Replicas,
		},
		{
			Name:       StreamTasks,
			Subjects:   []string{"dp.task.>"},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			Duplicates: opts.Duplicates,
			Replicas:   opts.Replicas,
		},
		{
			Name:      StreamEvents,
			Subjects:  []string{"dp.evt.>"},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    90 * 24 * time.Hour,
			Replicas:  opts.Replicas,
		},
		{
			Name: StreamDLQ,
			Subjects: []string{
				"dp.dlq.>",
				"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.DP_TASKS.>",
			},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    90 * 24 * time.Hour,
			Replicas:  opts.Replicas,
		},
		{
			Name:      StreamTelemetry,
			Subjects:  []string{"telemetry.>"},
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
			MaxAge:    opts.TelemetryMaxAge,
			Replicas:  opts.Replicas,
		},
	}

	for _, sc := range streams {
		if _, err := js.CreateOrUpdateStream(ctx, sc); err != nil {
			return fmt.Errorf("provision stream %s: %w", sc.Name, err)
		}
	}

	for _, cs := range specs {
		cc := jetstream.ConsumerConfig{
			Name:          cs.Name,
			Durable:       cs.Name,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       opts.AckWait,
			MaxDeliver:    opts.MaxDeliver,
			MaxAckPending: opts.MaxAckPending,
			FilterSubject: cs.FilterSubject,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		}
		if len(opts.BackOff) > 0 {
			cc.BackOff = opts.BackOff
		}
		if _, err := js.CreateOrUpdateConsumer(ctx, StreamTasks, cc); err != nil {
			return fmt.Errorf("provision consumer %s (%s): %w", cs.Name, cs.FilterSubject, err)
		}
	}

	// Planner durable consumers on DP_RUNS and DP_EVENTS.
	if _, err := js.CreateOrUpdateConsumer(ctx, StreamRuns, jetstream.ConsumerConfig{
		Name:          "planner-runs",
		Durable:       "planner-runs",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       opts.AckWait,
		MaxDeliver:    opts.MaxDeliver,
		FilterSubject: "dp.runs.>",
		DeliverPolicy: jetstream.DeliverAllPolicy,
	}); err != nil {
		return fmt.Errorf("provision planner-runs: %w", err)
	}

	if _, err := js.CreateOrUpdateConsumer(ctx, StreamEvents, jetstream.ConsumerConfig{
		Name:          "planner-evts",
		Durable:       "planner-evts",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       opts.AckWait,
		MaxDeliver:    opts.MaxDeliver,
		FilterSubject: "dp.evt.>",
		DeliverPolicy: jetstream.DeliverAllPolicy,
	}); err != nil {
		return fmt.Errorf("provision planner-evts: %w", err)
	}

	if _, err := js.CreateOrUpdateConsumer(ctx, StreamTelemetry, jetstream.ConsumerConfig{
		Name:           ConsumerParquetSink,
		Durable:        ConsumerParquetSink,
		AckPolicy:      jetstream.AckExplicitPolicy,
		AckWait:        opts.AckWait,
		MaxDeliver:     opts.MaxDeliver,
		MaxAckPending:  opts.MaxAckPending,
		FilterSubjects: []string{SubjectTelemetryMetrics, SubjectTelemetryLogs},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	}); err != nil {
		return fmt.Errorf("provision %s: %w", ConsumerParquetSink, err)
	}

	for _, bucket := range []string{BucketTaskState, BucketRegistry} {
		if _, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket:   bucket,
			History:  5,
			Storage:  jetstream.FileStorage,
			Replicas: opts.Replicas,
		}); err != nil {
			return fmt.Errorf("provision kv bucket %s: %w", bucket, err)
		}
	}

	return nil
}
