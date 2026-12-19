package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/uploader"
)

func TestPartitionBufferMultiDayAndAutoFlush(t *testing.T) {
	ctx := context.Background()
	lfs, err := uploader.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	buf := NewPartitionBuffer(lfs, 2)
	val1 := 0.55
	val2 := 0.72
	ingested := time.Date(2026, 12, 20, 0, 1, 0, 0, time.UTC)

	// Two records on 2026-12-19 (triggers auto-flush at maxRows=2) + one record on 2026-12-18
	recs := []normalize.MetricRecordV1{
		{
			SchemaVersion:   normalize.TelemetryV1SchemaVersion,
			EventTimeUTC:    time.Date(2026, 12, 19, 23, 59, 0, 0, time.UTC),
			IngestedTimeUTC: ingested,
			NodeID:          "node-01",
			MetricName:      "system.cpu.utilization",
			Value:           &val1,
		},
		{
			SchemaVersion:   normalize.TelemetryV1SchemaVersion,
			EventTimeUTC:    time.Date(2026, 12, 19, 23, 59, 15, 0, time.UTC),
			IngestedTimeUTC: ingested,
			NodeID:          "node-01",
			MetricName:      "system.cpu.utilization",
			Value:           &val2,
		},
		{
			SchemaVersion:   normalize.TelemetryV1SchemaVersion,
			EventTimeUTC:    time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC),
			IngestedTimeUTC: ingested,
			NodeID:          "node-02",
			MetricName:      "system.memory.utilization",
		},
	}

	if err := buf.AddMetrics(ctx, recs); err != nil {
		t.Fatalf("AddMetrics: %v", err)
	}

	filesAfterAuto, err := lfs.List(ctx, "telemetry/v1/metrics")
	if err != nil {
		t.Fatal(err)
	}
	if len(filesAfterAuto) != 1 || !strings.HasPrefix(filesAfterAuto[0], "telemetry/v1/metrics/dt=2026-12-19/part-") {
		t.Fatalf("expected auto-flush only for dt=2026-12-19, got %v", filesAfterAuto)
	}

	if err := buf.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	filesAll, err := lfs.List(ctx, "telemetry/v1/metrics")
	if err != nil {
		t.Fatal(err)
	}
	if len(filesAll) != 2 {
		t.Fatalf("expected 2 parquet files across 2 dates, got %v", filesAll)
	}
	if !strings.HasPrefix(filesAll[0], "telemetry/v1/metrics/dt=2026-12-18/part-") {
		t.Fatalf("expected dt=2026-12-18 partition from event_time_utc, got %v", filesAll)
	}
}
