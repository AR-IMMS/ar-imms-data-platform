package planner

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startTestBus(t *testing.T) (*server.Server, *nats.Conn, jetstream.JetStream) {
	t.Helper()
	opts := &server.Options{
		Host:                   "127.0.0.1",
		Port:                   -1,
		JetStream:              true,
		StoreDir:               t.TempDir(),
		DisableJetStreamBanner: true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		ns.Shutdown()
		t.Fatal(err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatal(err)
	}
	if err := bus.Provision(context.Background(), js, bus.ProvisionOptions{
		AckWait:    time.Second,
		MaxDeliver: 3,
		Duplicates: time.Minute,
	}); err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatal(err)
	}
	return ns, nc, js
}

type recordingPublisher struct {
	tasks  []task.Envelope
	events []task.EventEnvelope
}

func (r *recordingPublisher) PublishTask(_ context.Context, env task.Envelope) error {
	r.tasks = append(r.tasks, env)
	return nil
}

func (r *recordingPublisher) PublishEvent(_ context.Context, evt task.EventEnvelope) error {
	r.events = append(r.events, evt)
	return nil
}

func TestConcurrentPlannersFanInExactlyOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ns, nc, js := startTestBus(t)
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	defsDir := filepath.Join("..", "..", "..", "definitions")
	schemasDir := filepath.Join("..", "..", "..", "schemas", "definitions")
	bundle, err := config.LoadBundle(defsDir, schemasDir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pub := bus.NewPublisher(js)

	p1, err := NewPlanner(js, store, bundle, pub, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := NewPlanner(js, store, bundle, pub, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}

	go func() { _ = p1.Run(ctx) }()
	go func() { _ = p2.Run(ctx) }()

	expKey := "run-1/SCN-01/default/r0"
	exp, _ := storage.ParseExperimentID(expKey)

	// Write dummy L1 manifests for all 4 normalize subtypes (include a ground_truth path under chaos to verify filtering).
	for _, sub := range []string{task.SubtypeChaos, task.SubtypeMetrics, task.SubtypeLogs, task.SubtypeSpans} {
		dir := storage.NormalizedDir(sub, exp)
		outPath := dir + "/part-1.parquet"
		if sub == task.SubtypeChaos {
			outPath = storage.NormalizedDir("ground_truth", exp) + "/part-1.parquet"
		}
		sha, err := store.WriteAtomic(ctx, outPath, []byte("dummy"))
		if err != nil {
			t.Fatal(err)
		}
		outputs := []storage.ArtifactRef{{Path: outPath, SHA256: sha, SizeBytes: 5}}
		if sub == task.SubtypeChaos {
			topoPath := storage.NormalizedDir("topology_entities", exp) + "/part-1.parquet"
			tsha, _ := store.WriteAtomic(ctx, topoPath, []byte("topo"))
			outputs = append(outputs, storage.ArtifactRef{Path: topoPath, SHA256: tsha, SizeBytes: 4})
		}
		if err := storage.WriteManifest(ctx, store, dir, &storage.Manifest{
			TaskID:        "norm-" + sub,
			Stage:         task.StageNormalize,
			Subtype:       sub,
			RunID:         exp.RunID,
			ExperimentKey: expKey,
			Outputs:       outputs,
		}); err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishEvent(ctx, task.EventEnvelope{
			TaskID:        "norm-" + sub,
			Stage:         task.StageNormalize,
			Subtype:       sub,
			Outcome:       "completed",
			RunID:         exp.RunID,
			ExperimentKey: expKey,
			ManifestDir:   dir,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Count align tasks received on DP_TASKS consumer "align", and verify zero GT inputs leak into align.
	var alignCount atomic.Int32
	wCtx, wCancel := context.WithTimeout(ctx, 2*time.Second)
	defer wCancel()
	w := bus.NewWorker(js, pub, bus.WorkerConfig{ConsumerName: "align", PollWait: 100 * time.Millisecond}, func(c context.Context, e task.Envelope) (bus.TaskOutcome, error) {
		for _, in := range e.Inputs {
			if isGroundTruthTablePath(in.Path) {
				t.Errorf("ground truth path %s leaked into align task inputs", in.Path)
			}
		}
		alignCount.Add(1)
		alignDir := "aligned/step=15s/" + exp.PartitionPath()
		ash, _ := store.WriteAtomic(c, alignDir+"/metrics.parquet", []byte("aligned"))
		_ = storage.WriteManifest(c, store, alignDir, &storage.Manifest{
			TaskID:        e.TaskID,
			Stage:         task.StageAlign,
			RunID:         e.RunID,
			ExperimentKey: e.ExperimentKey,
			Outputs:       []storage.ArtifactRef{{Path: alignDir + "/metrics.parquet", SHA256: ash, SizeBytes: 7}},
		})
		return bus.TaskOutcome{ManifestDir: alignDir}, nil
	})
	_ = w.Run(wCtx)

	if alignCount.Load() != 1 {
		t.Fatalf("expected exactly 1 align task from concurrent planners, got %d", alignCount.Load())
	}

	// Verify align completion triggers enrich -> features cleanly with zero GT paths.
	var enrichCount, featuresCount atomic.Int32
	eCtx, eCancel := context.WithTimeout(ctx, 2*time.Second)
	defer eCancel()
	ew := bus.NewWorker(js, pub, bus.WorkerConfig{ConsumerName: "enrich", PollWait: 80 * time.Millisecond}, func(c context.Context, e task.Envelope) (bus.TaskOutcome, error) {
		for _, in := range e.Inputs {
			if isGroundTruthTablePath(in.Path) {
				t.Errorf("ground truth path %s leaked into enrich inputs", in.Path)
			}
		}
		enrichCount.Add(1)
		return bus.TaskOutcome{ManifestDir: "aligned/step=15s/" + exp.PartitionPath()}, nil
	})
	fw := bus.NewWorker(js, pub, bus.WorkerConfig{ConsumerName: "features", PollWait: 80 * time.Millisecond}, func(c context.Context, e task.Envelope) (bus.TaskOutcome, error) {
		for _, in := range e.Inputs {
			if isGroundTruthTablePath(in.Path) {
				t.Errorf("ground truth path %s leaked into features inputs", in.Path)
			}
		}
		featuresCount.Add(1)
		return bus.TaskOutcome{}, nil
	})
	go func() { _ = ew.Run(eCtx) }()
	_ = fw.Run(eCtx)

	if enrichCount.Load() != 1 || featuresCount.Load() != 1 {
		t.Fatalf("expected enrich=1 and features=1, got enrich=%d features=%d", enrichCount.Load(), featuresCount.Load())
	}

	// Verify KV state recorded labels, align, enrich, and features enqueued.
	kv, err := js.KeyValue(ctx, bus.BucketTaskState)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := kv.Get(ctx, stateKVKey(expKey))
	if err != nil {
		t.Fatal(err)
	}
	var st ExperimentState
	if err := json.Unmarshal(entry.Value(), &st); err != nil {
		t.Fatal(err)
	}
	if !st.AlignEnqueued || !st.LabelsEnqueued || !st.EnrichEnqueued || !st.FeaturesEnqueued {
		t.Fatalf("expected all stage flags true, got %+v", st)
	}
}

func TestReplayFromNormalizeUsesL0AndUpdatedDenylist(t *testing.T) {
	ctx := context.Background()
	defsDir := filepath.Join("..", "..", "..", "definitions")
	schemasDir := filepath.Join("..", "..", "..", "schemas", "definitions")
	bundle, err := config.LoadBundle(defsDir, schemasDir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	exp, _ := storage.ParseExperimentID("run-r1/SCN-02/default/r0")
	l0Dir := storage.RawMetricDir(exp, "host.cpu.utilization", "abc12345")
	l0File := l0Dir + "/part-0-100.json.gz"
	sha, err := store.WriteAtomic(ctx, l0File, []byte("gz-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
		TaskID:        "extract-prom-1",
		Stage:         task.StageExtract,
		Subtype:       task.SubtypePrometheus,
		RunID:         exp.RunID,
		ExperimentKey: exp.String(),
		Outputs:       []storage.ArtifactRef{{Path: l0File, SHA256: sha, SizeBytes: 8}},
	}); err != nil {
		t.Fatal(err)
	}

	pub1 := &recordingPublisher{}
	res1, err := Replay(ctx, store, bundle, pub1, ReplayOptions{FromStage: task.StageNormalize, RunID: exp.RunID})
	if err != nil {
		t.Fatal(err)
	}
	if len(res1.Enqueued) != 1 || res1.Enqueued[0].Stage != task.StageNormalize || res1.Enqueued[0].Subtype != task.SubtypeMetrics {
		t.Fatalf("unexpected replay tasks: %+v", res1.Enqueued)
	}

	// Simulate updating LeakageDenylist hash -> replayed normalize task must get a new TaskID.
	bundle.Hashes["LeakageDenylist/default"] = "updated-denylist-hash"
	pub2 := &recordingPublisher{}
	res2, err := Replay(ctx, store, bundle, pub2, ReplayOptions{FromStage: task.StageNormalize, RunID: exp.RunID})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Enqueued[0].TaskID == res1.Enqueued[0].TaskID {
		t.Fatalf("expected updated TaskID after denylist hash change")
	}
}
