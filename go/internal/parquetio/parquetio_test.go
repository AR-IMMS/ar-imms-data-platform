package parquetio

import (
	"context"
	"testing"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

type testMetricRow struct {
	TsMs     int64   `parquet:"ts_ms"`
	EntityID string  `parquet:"entity_id"`
	MetricID string  `parquet:"metric_id"`
	Value    float64 `parquet:"value"`
}

func TestParquetRoundTripAndDeterministicSHA256(t *testing.T) {
	ctx := context.Background()
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	rows := []testMetricRow{
		{TsMs: 1700000000000, EntityID: "host:win-ws01", MetricID: "host.cpu.utilization", Value: 0.42},
		{TsMs: 1700000015000, EntityID: "host:win-ws01", MetricID: "host.cpu.utilization", Value: 0.85},
	}

	ref1, err := WriteFile(ctx, store, "normalized/a.parquet", rows)
	if err != nil {
		t.Fatal(err)
	}
	ref2, err := WriteFile(ctx, store, "normalized/b.parquet", rows)
	if err != nil {
		t.Fatal(err)
	}
	if ref1.SHA256 != ref2.SHA256 {
		t.Fatalf("expected deterministic Parquet SHA-256, got %s != %s", ref1.SHA256, ref2.SHA256)
	}

	got, err := ReadFile[testMetricRow](ctx, store, "normalized/a.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(rows) || got[0] != rows[0] || got[1] != rows[1] {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, rows)
	}
}
