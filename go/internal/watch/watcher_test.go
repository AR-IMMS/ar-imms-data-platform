package watch

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWatcherIgnoresIncompleteAndDetectsReadyAndRetention(t *testing.T) {
	ctx := context.Background()
	runsDir := t.TempDir()

	// Incomplete run (only run.json, no ground-truth.jsonl).
	incDir := filepath.Join(runsDir, "run-incomplete")
	if err := os.MkdirAll(incDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(incDir, "run.json"), []byte(`{"run_id":"run-incomplete","started_at":"2026-12-12T00:00:00Z"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// Old run (> 5 days) with one finished GT line and one trailing partial line.
	oldDir := filepath.Join(runsDir, "run-old")
	if err := os.MkdirAll(oldDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldDir, "run.json"), []byte(`{"run_id":"run-old","started_at":"2026-12-01T00:00:00Z"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	gtLine := `{"schema_version":"1.0","run_id":"run-old","experiment_id":"run-old/SCN-01/default/r0","scenario_id":"SCN-01","variant":"default","repeat_index":0,"status":"completed","phases":{"baseline":{"start":"2026-12-01T00:00:00Z","end":"2026-12-01T00:01:00Z"},"recovery":{"start":"2026-12-01T00:02:00Z","end":"2026-12-01T00:03:00Z"}}}`
	partial := `{"schema_version":"1.0","run_id":"run-old"`
	if err := os.WriteFile(filepath.Join(oldDir, "ground-truth.jsonl"), []byte(gtLine+"\n"+partial+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	w := NewWatcher(runsDir, 60*time.Second, 5, WithNow(func() time.Time { return now }))

	res, err := w.Scan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Ready) != 1 {
		t.Fatalf("expected 1 ready experiment, got %d", len(res.Ready))
	}
	ev := res.Ready[0]
	if ev.ExperimentKey != "run-old/SCN-01/default/r0" {
		t.Fatalf("unexpected key: %s", ev.ExperimentKey)
	}
	wantSettle := time.Date(2026, 12, 1, 0, 4, 0, 0, time.UTC)
	if !ev.SettleAfter.Equal(wantSettle) {
		t.Fatalf("expected SettleAfter %s, got %s", wantSettle, ev.SettleAfter)
	}
	if len(res.Warnings) != 1 {
		t.Fatalf("expected 1 retention warning, got %v", res.Warnings)
	}

	// Second scan must not re-emit already seen experiment.
	res2, err := w.Scan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Ready) != 0 {
		t.Fatalf("expected 0 new ready experiments on repeat scan, got %d", len(res2.Ready))
	}
}
