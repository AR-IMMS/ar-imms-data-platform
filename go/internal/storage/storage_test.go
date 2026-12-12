package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLocalFSAtomicWriteCrashSafety(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	lfs, err := NewLocalFS(root)
	if err != nil {
		t.Fatal(err)
	}

	// Write initial committed version.
	rel := "normalized/table=metrics/run_id=r1/part-1.parquet"
	if _, err := lfs.WriteAtomic(ctx, rel, []byte("v1-payload")); err != nil {
		t.Fatal(err)
	}

	// Simulate crash before rename on overwrite.
	lfs.BeforeRenameHook = func(tmpPath, finalPath string) error {
		return errors.New("simulated crash before rename")
	}
	if _, err := lfs.WriteAtomic(ctx, rel, []byte("v2-corrupt")); err == nil {
		t.Fatalf("expected error from BeforeRenameHook")
	}
	lfs.BeforeRenameHook = nil

	// Original file must still contain v1-payload intact, and List must hide any temp files.
	got, err := lfs.Read(ctx, rel)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "v1-payload" {
		t.Fatalf("expected v1-payload, got %q", string(got))
	}
	files, err := lfs.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0] != rel {
		t.Fatalf("unexpected listed files: %v", files)
	}
}

func TestPathTraversalRejected(t *testing.T) {
	ctx := context.Background()
	lfs, err := NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"../escape", "a/../../escape", "/abs/path"} {
		if _, err := lfs.WriteAtomic(ctx, bad, []byte("x")); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("expected ErrInvalidPath for %q, got %v", bad, err)
		}
	}
}

func TestManifestDeterminismAndCommitMarker(t *testing.T) {
	ctx := context.Background()
	lfs, err := NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	exp, err := ParseExperimentID("run-20261211T092210Z-7f3a/SCN-02/default/r0")
	if err != nil {
		t.Fatal(err)
	}
	dir := NormalizedDir("metrics", exp)
	partPath := dir + "/part-t1.parquet"

	// Before _MANIFEST.json exists, IsCommitted must return false.
	sha, err := lfs.WriteAtomic(ctx, partPath, []byte("parquet-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	_, committed, err := IsCommitted(ctx, lfs, dir, "task-123")
	if err != nil || committed {
		t.Fatalf("expected uncommitted before manifest, got committed=%v err=%v", committed, err)
	}

	m1 := &Manifest{
		TaskID:        "task-123",
		Stage:         "normalize",
		Subtype:       "metrics",
		RunID:         exp.RunID,
		ExperimentKey: exp.String(),
		Inputs:        []ArtifactRef{{Path: "raw/a.gz", SHA256: "abc", SizeBytes: 10}},
		DefinitionHashes: map[string]string{
			"LeakageDenylist/default": "deadbeef",
		},
		CodeVersion: "0.1.0",
		RowCounts:   map[string]int64{"metrics": 5},
		Outputs:     []ArtifactRef{{Path: partPath, SHA256: sha, SizeBytes: 13}},
		CompletedAt: time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC),
	}
	if err := WriteManifest(ctx, lfs, dir, m1); err != nil {
		t.Fatal(err)
	}

	readBack, committed, err := IsCommitted(ctx, lfs, dir, "task-123")
	if err != nil || !committed {
		t.Fatalf("expected committed, got committed=%v err=%v", committed, err)
	}

	// Changing CompletedAt must produce the exact same ContentHash.
	m2 := *m1
	m2.CompletedAt = m1.CompletedAt.Add(2 * time.Hour)
	ch2, err := m2.ComputeContentHash()
	if err != nil {
		t.Fatal(err)
	}
	if readBack.ContentHash != ch2 {
		t.Fatalf("content hash changed across timestamps: %s vs %s", readBack.ContentHash, ch2)
	}

	// Mismatched taskID must report committed=false.
	_, committedOther, err := IsCommitted(ctx, lfs, dir, "task-999")
	if err != nil || committedOther {
		t.Fatalf("expected committed=false for different task_id")
	}
}

func TestJanitorCleansStaleTempsOnly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	oldTmp := filepath.Join(root, ".file.tmp-old123")
	newTmp := filepath.Join(root, ".file.tmp-new123")
	realFile := filepath.Join(root, "real.parquet")

	for _, p := range []string{oldTmp, newTmp, realFile} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	staleTime := now.Add(-2 * time.Hour)
	freshTime := now.Add(-1 * time.Minute)
	if err := os.Chtimes(oldTmp, staleTime, staleTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(newTmp, freshTime, freshTime); err != nil {
		t.Fatal(err)
	}

	removed, err := CleanStaleTemps(ctx, root, 30*time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("expected 1 removed file, got %d", removed)
	}
	if _, err := os.Stat(oldTmp); !os.IsNotExist(err) {
		t.Fatalf("expected oldTmp removed")
	}
	if _, err := os.Stat(newTmp); err != nil {
		t.Fatalf("expected newTmp preserved: %v", err)
	}
	if _, err := os.Stat(realFile); err != nil {
		t.Fatalf("expected realFile preserved: %v", err)
	}
}
