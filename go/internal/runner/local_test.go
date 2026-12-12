package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/planner"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

type failingCountExtractor struct {
	calls *atomic.Int32
}

func (f failingCountExtractor) Extract(context.Context, storage.Store, *config.Bundle, source.ExtractRequest) (source.ExtractResult, error) {
	f.calls.Add(1)
	return source.ExtractResult{}, errors.New("extractor must NOT be called during normalize replay")
}

func TestRunLocalEndToEndLeakageDeterminismAndReplay(t *testing.T) {
	ctx := context.Background()
	repoRoot := filepath.Join("..", "..", "..")
	bundle, err := config.LoadBundle(
		filepath.Join(repoRoot, "definitions"),
		filepath.Join(repoRoot, "schemas", "definitions"),
	)
	if err != nil {
		t.Fatal(err)
	}

	dataRoot := t.TempDir()
	store, err := storage.NewLocalFS(dataRoot)
	if err != nil {
		t.Fatal(err)
	}
	disp := NewDispatcher(store, bundle, "0.1.0-test")

	fixtureDir := filepath.Join(repoRoot, "testdata", "fixtures", "run-fixture-01")
	sum, err := RunLocal(ctx, disp, fixtureDir)
	if err != nil {
		t.Fatalf("RunLocal failed: %v", err)
	}
	if sum.Experiments != 4 {
		t.Fatalf("expected 4 experiments, got %d", sum.Experiments)
	}

	// 1. Verify L0 raw retains chaos-tooling entries (e.g. container.cpu.utilization contains toxiproxy).
	rawFiles, err := store.List(ctx, "raw/source=prometheus")
	if err != nil {
		t.Fatal(err)
	}
	foundRawToxiproxy := false
	for _, f := range rawFiles {
		if strings.Contains(f, "def=container.cpu.utilization@") && strings.HasSuffix(f, ".json.gz") {
			gz, _ := store.Read(ctx, f)
			raw, _ := source.DecompressGzip(gz)
			if strings.Contains(string(raw), "toxiproxy") {
				foundRawToxiproxy = true
				break
			}
		}
	}
	if !foundRawToxiproxy {
		t.Fatalf("expected L0 raw to retain toxiproxy telemetry verbatim for auditability")
	}

	// 2. Verify L1 Parquet has 0 leakage rows across metrics, logs, and spans.
	normFiles, err := store.List(ctx, "normalized")
	if err != nil {
		t.Fatal(err)
	}
	parquetHashes1 := make(map[string]string)
	for _, f := range normFiles {
		if !strings.HasSuffix(f, ".parquet") {
			continue
		}
		b, err := store.Read(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.Sum256(b)
		parquetHashes1[f] = hex.EncodeToString(h[:])

		switch {
		case strings.Contains(f, "table=metrics/"):
			rows, err := parquetio.ReadFile[normalize.MetricRow](ctx, store, f)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				if r.Container == "toxiproxy" || r.Container == "edge-loadgen" || strings.Contains(r.LabelsJSON, "chaos-runner") {
					t.Fatalf("leakage metric survived into L1 %s: %+v", f, r)
				}
			}
		case strings.Contains(f, "table=logs/"):
			rows, err := parquetio.ReadFile[normalize.LogRow](ctx, store, f)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				if r.Service == "toxiproxy" || strings.Contains(r.Body, "/chaos/") || strings.Contains(r.Body, "toxic") {
					t.Fatalf("leakage log survived into L1 %s: %+v", f, r)
				}
			}
		case strings.Contains(f, "table=spans/"):
			rows, err := parquetio.ReadFile[normalize.SpanRow](ctx, store, f)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				if strings.Contains(r.Name, "/chaos/") || r.Service == "toxiproxy" {
					t.Fatalf("leakage span survived into L1 %s: %+v", f, r)
				}
			}
		}
	}

	// 3. Re-running normalization from L0 via ReplayLocal with identical bundle produces identical Parquet SHA-256!
	// Replace all extractors with failing mock to prove 0 upstream calls happen during replay.
	var extCalls atomic.Int32
	failExt := failingCountExtractor{calls: &extCalls}
	disp.ChaosExt = failExt
	disp.PromExt = failExt
	disp.LokiExt = failExt
	disp.TempoExt = failExt
	disp.ReplayMap = map[string]source.Extractor{
		task.SubtypePrometheus: failExt,
		task.SubtypeLoki:       failExt,
		task.SubtypeTempo:      failExt,
	}

	// Clean normalized/ and replay from L0 -> SHA-256 of every Parquet file must match run 1.
	for _, f := range normFiles {
		_ = store.Delete(ctx, f)
	}
	if _, err := ReplayLocal(ctx, disp, bundle, planner.ReplayOptions{
		FromStage:   task.StageNormalize,
		RunID:       "run-fixture-01",
		CodeVersion: "0.1.0-test",
	}); err != nil {
		t.Fatalf("ReplayLocal failed: %v", err)
	}
	if extCalls.Load() != 0 {
		t.Fatalf("expected 0 extractor calls during replay, got %d", extCalls.Load())
	}

	for f, wantSHA := range parquetHashes1 {
		b, err := store.Read(ctx, f)
		if err != nil {
			t.Fatalf("missing replayed parquet %s: %v", f, err)
		}
		got := sha256.Sum256(b)
		if hex.EncodeToString(got[:]) != wantSHA {
			t.Fatalf("non-deterministic parquet %s after replay: %s != %s", path.Base(f), hex.EncodeToString(got[:]), wantSHA)
		}
	}

	// 4. Add a new LeakageDenylist matcher and replay from L0 -> newly matched container is dropped.
	dl := bundle.Denylists["default"]
	dl.Spec.Metrics.LabelMatchers = append(dl.Spec.Metrics.LabelMatchers, `container_name="edge-gateway"`)
	bundle.Denylists["default"] = dl
	_, short, _ := config.HashCanonical(dl)
	bundle.Hashes["LeakageDenylist/default"] = short + "-updated"

	if _, err := ReplayLocal(ctx, disp, bundle, planner.ReplayOptions{
		FromStage:   task.StageNormalize,
		RunID:       "run-fixture-01",
		CodeVersion: "0.1.0-test",
	}); err != nil {
		t.Fatalf("ReplayLocal with updated denylist failed: %v", err)
	}
	if extCalls.Load() != 0 {
		t.Fatalf("expected 0 extractor calls on denylist replay, got %d", extCalls.Load())
	}

	// Verify latest metrics parquet dropped edge-gateway too.
	afterFiles, _ := store.List(ctx, "normalized/table=metrics")
	for _, f := range afterFiles {
		if path.Base(f) != storage.ManifestFilename {
			continue
		}
		m, err := storage.ReadManifest(ctx, store, path.Dir(f))
		if err != nil {
			t.Fatal(err)
		}
		if m.DefinitionHashes["LeakageDenylist/default"] != short+"-updated" {
			continue
		}
		rows, err := parquetio.ReadFile[normalize.MetricRow](ctx, store, m.Outputs[0].Path)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.Container == "edge-gateway" {
				t.Fatalf("updated denylist did not filter edge-gateway on replay")
			}
		}
	}
}
