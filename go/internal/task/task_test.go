package task

import (
	"testing"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

func TestComputeTaskIDDeterminism(t *testing.T) {
	in1 := []storage.ArtifactRef{
		{Path: "raw/b.gz", SHA256: "222", SizeBytes: 20},
		{Path: "raw/a.gz", SHA256: "111", SizeBytes: 10},
	}
	in2 := []storage.ArtifactRef{
		{Path: "raw/a.gz", SHA256: "111", SizeBytes: 10},
		{Path: "raw/b.gz", SHA256: "222", SizeBytes: 20},
	}
	defs1 := map[string]string{"b": "2", "a": "1"}
	defs2 := map[string]string{"a": "1", "b": "2"}
	p1 := map[string]any{"step": "15s", "exp": "run1/SCN-01/v/r0"}
	p2 := map[string]any{"exp": "run1/SCN-01/v/r0", "step": "15s"}

	id1, err := ComputeTaskID(StageNormalize, SubtypeMetrics, in1, defs1, "0.1.0", p1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := ComputeTaskID(StageNormalize, SubtypeMetrics, in2, defs2, "0.1.0", p2)
	if err != nil {
		t.Fatal(err)
	}
	if len(id1) != 24 || id1 != id2 {
		t.Fatalf("expected identical 24-hex task IDs, got %q vs %q", id1, id2)
	}

	// Changing definition hash (e.g., LeakageDenylist) must yield a distinct TaskID.
	defs3 := map[string]string{"a": "1", "b": "changed"}
	id3, err := ComputeTaskID(StageNormalize, SubtypeMetrics, in2, defs3, "0.1.0", p2)
	if err != nil {
		t.Fatal(err)
	}
	if id3 == id1 {
		t.Fatalf("expected different TaskID when definition hash changed")
	}
}
