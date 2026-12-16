package telemetry

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

func TestParquetSinkEndToEndMetricsAndLogsWithNodeID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := bus.Provision(ctx, js, bus.DefaultProvisionOptions()); err != nil {
		t.Fatalf("provision: %v", err)
	}
	pub, err := NewJetStreamPublisher(js)
	if err != nil {
		t.Fatal(err)
	}
	ing, err := NewIngestor(pub)
	if err != nil {
		t.Fatal(err)
	}

	metricsPayload := `{
		"resourceMetrics": [{
			"resource": {
				"attributes": [
					{"key": "node_id", "value": {"stringValue": "11111111-2222-4333-8444-555555555555"}},
					{"key": "host.name", "value": {"stringValue": "edge-01"}},
					{"key": "service.name", "value": {"stringValue": "otelcol"}}
				]
			},
			"scopeMetrics": [{
				"metrics": [
					{
						"name": "system.cpu.utilization",
						"gauge": {
							"dataPoints": [{
								"timeUnixNano": "1734307200000000000",
								"asDouble": 0.42,
								"attributes": [{"key": "state", "value": {"stringValue": "user"}}]
							}]
						}
					},
					{
						"name": "system.network.io",
						"sum": {
							"dataPoints": [{
								"timeUnixNano": "1734307205000000000",
								"asInt": "2048"
							}]
						}
					}
				]
			}]
		}]
	}`

	logsPayload := `{
		"resourceLogs": [{
			"resource": {
				"attributes": [
					{"key": "node_id", "value": {"stringValue": "11111111-2222-4333-8444-555555555555"}},
					{"key": "host.name", "value": {"stringValue": "edge-01"}},
					{"key": "service.name", "value": {"stringValue": "checkout"}}
				]
			},
			"scopeLogs": [{
				"logRecords": [{
					"timeUnixNano": "1734307210000000000",
					"severityText": "ERROR",
					"body": {"stringValue": "upstream timeout"},
					"traceId": "0102030405060708090a0b0c0d0e0f10",
					"spanId": "0102030405060708",
					"attributes": [{"key": "http.status_code", "value": {"intValue": "504"}}]
				}]
			}]
		}]
	}`

	for _, tc := range []struct {
		path string
		body string
	}{
		{path: "/v1/metrics", body: metricsPayload},
		{path: "/v1/logs", body: logsPayload},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		ing.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", tc.path, rec.Code, rec.Body.String())
		}
	}

	// Poison message must be termed without blocking valid messages.
	if err := pub.Publish(ctx, bus.SubjectTelemetryMetrics, []byte(`{invalid-json`)); err != nil {
		t.Fatal(err)
	}

	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewParquetSink(js, store, SinkConfig{
		BatchSize:     100,
		FlushInterval: 50 * time.Millisecond,
		FetchWait:     50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, runCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sink.Run(runCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	var metricFiles, logFiles []string
	for time.Now().Before(deadline) {
		metricFiles, _ = store.List(ctx, "telemetry/metrics")
		logFiles, _ = store.List(ctx, "telemetry/logs")
		if len(metricFiles) > 0 && len(logFiles) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	runCancel()
	if err := <-done; err != nil {
		t.Fatalf("sink run failed: %v", err)
	}

	if len(metricFiles) == 0 || len(logFiles) == 0 {
		t.Fatalf("expected metric and log parquet files, got metrics=%v logs=%v", metricFiles, logFiles)
	}
	if !strings.Contains(metricFiles[0], "dt=2024-12-16/") {
		t.Fatalf("unexpected metric partition path: %s", metricFiles[0])
	}

	mRows, err := parquetio.ReadFile[normalize.MetricRow](ctx, store, metricFiles[0])
	if err != nil {
		t.Fatalf("read metric parquet: %v", err)
	}
	if len(mRows) != 2 {
		t.Fatalf("expected 2 metric rows, got %d", len(mRows))
	}
	if mRows[0].NodeID != "11111111-2222-4333-8444-555555555555" || mRows[0].MetricID != "system.cpu.utilization" || mRows[0].Value != 0.42 {
		t.Fatalf("unexpected first metric row: %+v", mRows[0])
	}
	if mRows[1].NodeID != "11111111-2222-4333-8444-555555555555" || mRows[1].MetricID != "system.network.io" || mRows[1].Value != 2048 {
		t.Fatalf("unexpected second metric row: %+v", mRows[1])
	}

	lRows, err := parquetio.ReadFile[normalize.LogRow](ctx, store, logFiles[0])
	if err != nil {
		t.Fatalf("read log parquet: %v", err)
	}
	if len(lRows) != 1 {
		t.Fatalf("expected 1 log row, got %d", len(lRows))
	}
	if lRows[0].NodeID != "11111111-2222-4333-8444-555555555555" || lRows[0].Severity != "ERROR" || lRows[0].Body != "upstream timeout" || lRows[0].TraceID != "0102030405060708090a0b0c0d0e0f10" {
		t.Fatalf("unexpected log row: %+v", lRows[0])
	}
}

func TestParquetSinkFlushesOnBatchSizeAndShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := bus.Provision(ctx, js, bus.DefaultProvisionOptions()); err != nil {
		t.Fatal(err)
	}
	pub, err := NewJetStreamPublisher(js)
	if err != nil {
		t.Fatal(err)
	}

	payload := []byte(`{"resourceMetrics":[{"resource":{"attributes":[{"key":"ar_imms.node_id","value":{"stringValue":"node-fallback"}}]},"scopeMetrics":[{"metrics":[{"name":"cpu","gauge":{"dataPoints":[{"timeUnixNano":"1734307200000000000","asDouble":1.5}]}}]}]}]}`)
	for i := 0; i < 3; i++ {
		if err := pub.Publish(ctx, bus.SubjectTelemetryMetrics, bytes.Clone(payload)); err != nil {
			t.Fatal(err)
		}
	}

	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Large flush interval so batch-size=2 flushes first, and the 3rd row flushes on cancel.
	sink, err := NewParquetSink(js, store, SinkConfig{
		BatchSize:     2,
		FlushInterval: time.Minute,
		FetchWait:     50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, runCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sink.Run(runCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		files, _ := store.List(ctx, "telemetry/metrics")
		if len(files) >= 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	runCancel()
	if err := <-done; err != nil {
		t.Fatalf("sink run: %v", err)
	}

	files, err := store.List(ctx, "telemetry/metrics")
	if err != nil {
		t.Fatal(err)
	}
	var totalRows int
	for _, f := range files {
		rows, err := parquetio.ReadFile[normalize.MetricRow](ctx, store, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.NodeID != "node-fallback" {
				t.Fatalf("expected fallback node_id, got %+v", r)
			}
			totalRows++
		}
	}
	if totalRows != 3 {
		t.Fatalf("expected 3 total rows across batch+shutdown flushes, got %d", totalRows)
	}
}
