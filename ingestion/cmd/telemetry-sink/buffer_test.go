package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/normalize"
	parquetio "github.com/AR-IMMS/ar-imms-data-platform/ingestion/parquet"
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

func TestPartitionBufferSortsRowsBeforeParquetFlush(t *testing.T) {
	ctx := context.Background()
	lfs, err := uploader.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	buf := NewPartitionBuffer(lfs, 100)
	t1 := time.Date(2026, 12, 19, 10, 0, 15, 0, time.UTC)
	t0 := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	err = buf.AddMetrics(ctx, []normalize.MetricRecordV1{
		{SchemaVersion: "1.0", EventTimeUTC: t1, IngestedTimeUTC: t1, NodeID: "node-b", MetricName: "cpu"},
		{SchemaVersion: "1.0", EventTimeUTC: t1, IngestedTimeUTC: t1, NodeID: "node-a", MetricName: "cpu"},
		{SchemaVersion: "1.0", EventTimeUTC: t0, IngestedTimeUTC: t1, NodeID: "node-a", MetricName: "cpu"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := buf.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	files, err := lfs.List(ctx, "telemetry/v1/metrics")
	if err != nil || len(files) != 1 {
		t.Fatalf("expected 1 parquet file, got %v err=%v", files, err)
	}
	got, err := parquetio.ReadFile[normalize.MetricRecordV1](ctx, lfs, files[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].NodeID != "node-a" || !got[0].EventTimeUTC.Equal(t0) || got[1].NodeID != "node-a" || got[2].NodeID != "node-b" {
		t.Fatalf("rows not sorted by (node_id, event_time_utc): %+v", got)
	}
}

func TestPartitionBufferFlushStalePreventsDoubleFlushRuntFiles(t *testing.T) {
	ctx := context.Background()
	lfs, err := uploader.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	curTime := time.Date(2026, 12, 19, 10, 9, 45, 0, time.UTC)
	buf := NewPartitionBuffer(lfs, 2)
	buf.nowFn = func() time.Time { return curTime }

	// 09:45 -> maxRows=2 triggers an immediate flush (file #1).
	if err := buf.AddMetrics(ctx, []normalize.MetricRecordV1{
		{SchemaVersion: "1.0", EventTimeUTC: curTime, IngestedTimeUTC: curTime, NodeID: "node-1", MetricName: "cpu"},
		{SchemaVersion: "1.0", EventTimeUTC: curTime, IngestedTimeUTC: curTime, NodeID: "node-1", MetricName: "mem"},
	}); err != nil {
		t.Fatal(err)
	}

	// 09:50 -> leftover scrape cycle arrives right after maxRows flush, plus a log record.
	curTime = curTime.Add(5 * time.Second)
	if err := buf.AddMetrics(ctx, []normalize.MetricRecordV1{
		{SchemaVersion: "1.0", EventTimeUTC: curTime, IngestedTimeUTC: curTime, NodeID: "node-1", MetricName: "cpu"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := buf.AddLogs(ctx, []normalize.LogRecordV1{
		{SchemaVersion: "1.0", EventTimeUTC: curTime, IngestedTimeUTC: curTime, NodeID: "node-1"},
	}); err != nil {
		t.Fatal(err)
	}

	// 10:00 (10s later, when the old fixed ticker fired) -> MUST NOT flush runt files.
	curTime = curTime.Add(10 * time.Second)
	if err := buf.FlushStale(ctx, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	mFiles, _ := lfs.List(ctx, "telemetry/v1/metrics")
	lFiles, _ := lfs.List(ctx, "telemetry/v1/logs")
	if len(mFiles) != 1 || len(lFiles) != 0 {
		t.Fatalf("unexpected runt flush at +10s: metrics=%d logs=%d", len(mFiles), len(lFiles))
	}

	// 19:49 (9m59s since 09:50) -> still < 10m, must not flush yet.
	curTime = time.Date(2026, 12, 19, 10, 19, 49, 0, time.UTC)
	if err := buf.FlushStale(ctx, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	mFiles, _ = lfs.List(ctx, "telemetry/v1/metrics")
	lFiles, _ = lfs.List(ctx, "telemetry/v1/logs")
	if len(mFiles) != 1 || len(lFiles) != 0 {
		t.Fatalf("unexpected early flush at 9m59s: metrics=%d logs=%d", len(mFiles), len(lFiles))
	}

	// 19:50 (10m00s since 09:50) -> stale partitions flush cleanly.
	curTime = time.Date(2026, 12, 19, 10, 19, 50, 0, time.UTC)
	if err := buf.FlushStale(ctx, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	mFiles, _ = lfs.List(ctx, "telemetry/v1/metrics")
	lFiles, _ = lfs.List(ctx, "telemetry/v1/logs")
	if len(mFiles) != 2 || len(lFiles) != 1 {
		t.Fatalf("expected stale flush at 10m00s (metrics=2, logs=1), got metrics=%d logs=%d", len(mFiles), len(lFiles))
	}
}
