package bus

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startEmbeddedNATS(t *testing.T, storeDir string) (*server.Server, *nats.Conn, jetstream.JetStream) {
	t.Helper()
	opts := &server.Options{
		Host:                   "127.0.0.1",
		Port:                   -1, // random available port
		JetStream:              true,
		StoreDir:               storeDir,
		DisableJetStreamBanner: true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatalf("nats server not ready")
	}

	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		ns.Shutdown()
		t.Fatalf("nats connect: %v", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("jetstream new: %v", err)
	}
	return ns, nc, js
}

func TestWorkQueueDisjointConsumersAndNegativeOverlap(t *testing.T) {
	ctx := context.Background()
	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	opts := ProvisionOptions{
		AckWait:       2 * time.Second,
		MaxDeliver:    3,
		MaxAckPending: 8,
		Duplicates:    1 * time.Minute,
	}
	if err := Provision(ctx, js, opts); err != nil {
		t.Fatalf("Provision failed: %v", err)
	}

	// Negative test 1: static validator catches overlapping filter subjects.
	if err := ValidateDisjointSubjects([]string{"dp.task.extract.*", "dp.task.>"}); err == nil {
		t.Fatalf("expected static validator to reject overlapping dp.task.>")
	}
	if err := ValidateDisjointSubjects([]string{"dp.task.extract.*", "dp.task.extract.prometheus"}); err == nil {
		t.Fatalf("expected static validator to reject overlapping dp.task.extract.prometheus")
	}

	// Negative test 2: NATS Server itself rejects adding an overlapping consumer on WorkQueue DP_TASKS.
	_, err := js.CreateOrUpdateConsumer(ctx, StreamTasks, jetstream.ConsumerConfig{
		Name:          "overlapping",
		Durable:       "overlapping",
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "dp.task.>",
	})
	if err == nil {
		t.Fatalf("expected NATS WorkQueue stream to reject overlapping consumer filter dp.task.>")
	}
}

func TestPublishDeduplicationByTaskID(t *testing.T) {
	ctx := context.Background()
	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := Provision(ctx, js, ProvisionOptions{AckWait: time.Second, MaxDeliver: 3, Duplicates: time.Minute}); err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(js)

	env := task.Envelope{
		TaskID:  "dedup-task-001",
		Stage:   task.StageNormalize,
		Subtype: task.SubtypeMetrics,
		RunID:   "run-1",
	}
	if err := pub.PublishTask(ctx, env); err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishTask(ctx, env); err != nil {
		t.Fatal(err)
	}

	s, err := js.Stream(ctx, StreamTasks)
	if err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 1 {
		t.Fatalf("expected 1 deduplicated message in DP_TASKS, got %d", info.State.Msgs)
	}
}

func TestCrashBeforeAckRecoveryAndManifestIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := Provision(ctx, js, ProvisionOptions{
		AckWait:    300 * time.Millisecond,
		MaxDeliver: 4,
		Duplicates: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(js)
	lfs, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	env := task.Envelope{
		TaskID:        "crash-recover-01",
		Stage:         task.StageNormalize,
		Subtype:       task.SubtypeMetrics,
		RunID:         "run-1",
		ExperimentKey: "run-1/SCN-01/v/r0",
	}
	if err := pub.PublishTask(ctx, env); err != nil {
		t.Fatal(err)
	}

	exp, _ := storage.ParseExperimentID(env.ExperimentKey)
	outDir := storage.NormalizedDir("metrics", exp)
	outFile := outDir + "/part-" + env.TaskID + ".parquet"

	// Worker 1 writes data + manifest, then crashes (ctx canceled before ack).
	w1Ctx, w1Cancel := context.WithCancel(ctx)
	var writes atomic.Int32
	w1 := NewWorker(js, pub, WorkerConfig{ConsumerName: "normalize", PollWait: 100 * time.Millisecond}, func(c context.Context, e task.Envelope) (TaskOutcome, error) {
		sha, werr := lfs.WriteAtomic(c, outFile, []byte("parquet-ok"))
		if werr != nil {
			return TaskOutcome{}, werr
		}
		if merr := storage.WriteManifest(c, lfs, outDir, &storage.Manifest{
			TaskID:        e.TaskID,
			Stage:         e.Stage,
			Subtype:       e.Subtype,
			RunID:         e.RunID,
			ExperimentKey: e.ExperimentKey,
			Outputs:       []storage.ArtifactRef{{Path: outFile, SHA256: sha, SizeBytes: 10}},
		}); merr != nil {
			return TaskOutcome{}, merr
		}
		writes.Add(1)
		// Simulate abrupt worker crash before Ack!
		w1Cancel()
		return TaskOutcome{}, errors.New("crashed")
	})
	_ = w1.Run(w1Ctx)

	// Worker 2 starts after AckWait expires; must see committed manifest, skip rewrite, and Ack.
	var skipped atomic.Bool
	w2Ctx, w2Cancel := context.WithCancel(ctx)
	w2 := NewWorker(js, pub, WorkerConfig{ConsumerName: "normalize", PollWait: 100 * time.Millisecond}, func(c context.Context, e task.Envelope) (TaskOutcome, error) {
		if _, ok, _ := storage.IsCommitted(c, lfs, outDir, e.TaskID); ok {
			skipped.Store(true)
			w2Cancel()
			return TaskOutcome{ManifestDir: outDir}, nil
		}
		writes.Add(1)
		w2Cancel()
		return TaskOutcome{ManifestDir: outDir}, nil
	})
	_ = w2.Run(w2Ctx)

	if !skipped.Load() {
		t.Fatalf("expected worker 2 to detect committed manifest and skip rewrite")
	}
	if writes.Load() != 1 {
		t.Fatalf("expected exactly 1 write across crash+recovery, got %d", writes.Load())
	}

	// Stream DP_TASKS should now be empty (WorkQueue acked).
	s, _ := js.Stream(ctx, StreamTasks)
	info, _ := s.Info(ctx)
	if info.State.Msgs != 0 {
		t.Fatalf("expected 0 messages remaining in WorkQueue DP_TASKS, got %d", info.State.Msgs)
	}
}

func TestHeartbeatKeepsSlowTaskAlivePastAckWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := Provision(ctx, js, ProvisionOptions{
		AckWait:    250 * time.Millisecond,
		MaxDeliver: 3,
		Duplicates: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(js)
	if err := pub.PublishTask(ctx, task.Envelope{
		TaskID:  "slow-task-01",
		Stage:   task.StageExtract,
		Subtype: task.SubtypePrometheus,
		RunID:   "run-1",
	}); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	wCtx, wCancel := context.WithCancel(ctx)
	w := NewWorker(js, pub, WorkerConfig{ConsumerName: "extract", PollWait: 100 * time.Millisecond}, func(c context.Context, e task.Envelope) (TaskOutcome, error) {
		calls.Add(1)
		// Sleep ~3x AckWait; InProgress heartbeat must prevent redelivery.
		time.Sleep(750 * time.Millisecond)
		wCancel()
		return TaskOutcome{ManifestDir: "raw/ok"}, nil
	})
	_ = w.Run(wCtx)

	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 delivery thanks to InProgress heartbeat, got %d", calls.Load())
	}
}

func TestPoisonTaskMovesToDLQAndCanBeRetried(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := Provision(ctx, js, ProvisionOptions{
		AckWait:    500 * time.Millisecond,
		MaxDeliver: 3,
		Duplicates: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(js)
	if err := pub.PublishTask(ctx, task.Envelope{
		TaskID:  "poison-task-01",
		Stage:   task.StageExtract,
		Subtype: task.SubtypeLoki,
		RunID:   "run-1",
	}); err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int32
	var shouldFail atomic.Bool
	shouldFail.Store(true)
	wCtx, wCancel := context.WithCancel(ctx)
	w := NewWorker(js, pub, WorkerConfig{
		ConsumerName: "extract",
		PollWait:     80 * time.Millisecond,
		NakDelay:     30 * time.Millisecond,
	}, func(c context.Context, e task.Envelope) (TaskOutcome, error) {
		n := attempts.Add(1)
		if shouldFail.Load() {
			return TaskOutcome{}, fmt.Errorf("transient source 503 (attempt %d)", n)
		}
		wCancel()
		return TaskOutcome{ManifestDir: "raw/recovered"}, nil
	})

	go func() {
		// Wait for DLQ entry to appear after 3 failed deliveries.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			entries, err := ListDLQ(ctx, js)
			if err == nil && len(entries) == 1 {
				shouldFail.Store(false)
				if _, rerr := RetryDLQ(ctx, js, pub, "poison-task-01"); rerr != nil {
					t.Errorf("RetryDLQ failed: %v", rerr)
				}
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	_ = w.Run(wCtx)

	if attempts.Load() != 4 {
		t.Fatalf("expected 3 failed attempts + 1 retried success = 4, got %d", attempts.Load())
	}
	rem, err := ListDLQ(ctx, js)
	if err != nil {
		t.Fatal(err)
	}
	if len(rem) != 0 {
		t.Fatalf("expected 0 remaining DLQ entries after retry, got %d", len(rem))
	}
}

func TestNATSServerRestartPreservesPendingTasks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	storeDir := t.TempDir()
	ns1, nc1, js1 := startEmbeddedNATS(t, storeDir)
	if err := Provision(ctx, js1, ProvisionOptions{AckWait: time.Second, MaxDeliver: 3, Duplicates: time.Minute}); err != nil {
		t.Fatal(err)
	}
	pub1 := NewPublisher(js1)
	if err := pub1.PublishTask(ctx, task.Envelope{
		TaskID:  "persist-task-01",
		Stage:   task.StageAlign,
		RunID:   "run-1",
	}); err != nil {
		t.Fatal(err)
	}
	nc1.Close()
	ns1.Shutdown()

	// Restart NATS on the exact same StoreDir.
	ns2, nc2, js2 := startEmbeddedNATS(t, storeDir)
	defer func() {
		nc2.Close()
		ns2.Shutdown()
	}()

	var gotID string
	wCtx, wCancel := context.WithCancel(ctx)
	w := NewWorker(js2, NewPublisher(js2), WorkerConfig{ConsumerName: "align", PollWait: 100 * time.Millisecond}, func(c context.Context, e task.Envelope) (TaskOutcome, error) {
		gotID = e.TaskID
		wCancel()
		return TaskOutcome{}, nil
	})
	_ = w.Run(wCtx)

	if gotID != "persist-task-01" {
		t.Fatalf("expected persist-task-01 after NATS restart, got %q", gotID)
	}
}

func TestTelemetryStreamProvisionAndMaxAge(t *testing.T) {
	ctx := context.Background()
	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	opts := DefaultProvisionOptions()
	if err := Provision(ctx, js, opts); err != nil {
		t.Fatalf("Provision default failed: %v", err)
	}
	stream, err := js.Stream(ctx, StreamTelemetry)
	if err != nil {
		t.Fatalf("get telemetry stream: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.Config.Retention != jetstream.LimitsPolicy {
		t.Fatalf("expected LimitsPolicy, got %v", info.Config.Retention)
	}
	if len(info.Config.Subjects) != 1 || info.Config.Subjects[0] != "telemetry.>" {
		t.Fatalf("unexpected subjects: %v", info.Config.Subjects)
	}
	if info.Config.MaxAge != 24*time.Hour {
		t.Fatalf("expected default MaxAge 24h, got %v", info.Config.MaxAge)
	}
	cons, err := js.Consumer(ctx, StreamTelemetry, ConsumerParquetSink)
	if err != nil {
		t.Fatalf("expected %s consumer: %v", ConsumerParquetSink, err)
	}
	cInfo, err := cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	if len(cInfo.Config.FilterSubjects) != 2 {
		t.Fatalf("expected 2 filter subjects, got %v", cInfo.Config.FilterSubjects)
	}

	opts.TelemetryMaxAge = 12 * time.Hour
	if err := Provision(ctx, js, opts); err != nil {
		t.Fatalf("Provision custom max age failed: %v", err)
	}
	info, err = stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info after update: %v", err)
	}
	if info.Config.MaxAge != 12*time.Hour {
		t.Fatalf("expected updated MaxAge 12h, got %v", info.Config.MaxAge)
	}
}

func TestTelemetryMaxAgeFromEnv(t *testing.T) {
	t.Setenv(EnvTelemetryMaxAge, "")
	d, err := TelemetryMaxAgeFromEnv()
	if err != nil || d != 24*time.Hour {
		t.Fatalf("expected 24h default, got %v, %v", d, err)
	}

	t.Setenv(EnvTelemetryMaxAge, "6h")
	d, err = TelemetryMaxAgeFromEnv()
	if err != nil || d != 6*time.Hour {
		t.Fatalf("expected 6h, got %v, %v", d, err)
	}

	for _, bad := range []string{"0s", "-1h", "not-a-duration"} {
		t.Setenv(EnvTelemetryMaxAge, bad)
		if _, err := TelemetryMaxAgeFromEnv(); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
