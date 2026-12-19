package normalize

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	parquetio "github.com/AR-IMMS/ar-imms-data-platform/ingestion/parquet"
	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/uploader"
)

func TestLoadDenylistFileAndFiltering(t *testing.T) {
	path := filepath.Join("..", "..", "definitions", "leakage", "denylist.yaml")
	dl, err := LoadDenylistFile(path)
	if err != nil {
		t.Fatalf("LoadDenylistFile(%s): %v", path, err)
	}

	if !dl.DropLog("toxiproxy", "starting toxic") {
		t.Fatalf("expected toxiproxy log to be dropped")
	}
	if !dl.DropMetric(map[string]string{"process_executable_name": "chaos-runner-linux"}, "host", "node-01") {
		t.Fatalf("expected chaos-runner metric to be dropped")
	}
	if dl.DropLog("edge-probe", "connection timeout") {
		t.Fatalf("expected edge-probe normal error log to be kept")
	}
	if !dl.DropSpan("edge-loadgen", "", "GET /health") {
		t.Fatalf("expected edge-loadgen span to be dropped")
	}
}

func TestMetricRowParquetRoundTrip(t *testing.T) {
	ctx := context.Background()
	up, err := uploader.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	rows := []MetricRow{{
		TsMs:          1700000000000,
		RunID:         "live",
		ExperimentKey: "live/prod/default/r0",
		EntityID:      "host:node-01",
		EntityKind:    "host",
		Host:          "node-01",
		MetricID:      "host.cpu.utilization",
		Value:         0.73,
		LabelsJSON:    "{}",
		SchemaVersion: SchemaVersion,
	}}
	ref, err := parquetio.WriteFile(ctx, up, "metrics/part-0.parquet", rows)
	if err != nil {
		t.Fatal(err)
	}
	if ref.SizeBytes == 0 || ref.SHA256 == "" {
		t.Fatalf("unexpected ArtifactRef: %+v", ref)
	}
	got, err := parquetio.ReadFile[MetricRow](ctx, up, "metrics/part-0.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != rows[0] {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", got, rows)
	}
}

func TestDecodeOTLPMetricsJSONAndParquetV1(t *testing.T) {
	ctx := context.Background()
	up, err := uploader.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ingested := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)

	payload := []byte(`{
		"resourceMetrics": [{
			"resource": {
				"attributes": [
					{"key": "ar_imms.node_id", "value": {"stringValue": "node-07"}},
					{"key": "service.name", "value": {"stringValue": "edge-worker"}}
				]
			},
			"scopeMetrics": [{
				"metrics": [
					{
						"name": "system.cpu.utilization",
						"unit": "1",
						"gauge": {
							"dataPoints": [
								{
									"timeUnixNano": "1797674400000000000",
									"asDouble": 0.84,
									"attributes": [{"key": "core", "value": {"stringValue": "3"}}]
								},
								{
									"timeUnixNano": "1797674415000000000"
								}
							]
						}
					}
				]
			}]
		}]
	}`)

	recs, err := DecodeOTLPMetricsJSON(payload, ingested, nil)
	if err != nil {
		t.Fatalf("DecodeOTLPMetricsJSON failed: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(recs))
	}
	if recs[0].SchemaVersion != TelemetryV1SchemaVersion || recs[0].NodeID != "node-07" {
		t.Fatalf("unexpected header: %+v", recs[0])
	}
	if recs[0].Value == nil || *recs[0].Value != 0.84 {
		t.Fatalf("expected value 0.84, got %v", recs[0].Value)
	}
	if recs[0].Attributes["core"] != "3" {
		t.Fatalf("expected core=3 attribute, got %+v", recs[0].Attributes)
	}
	// Explicit Nullability: missing value must stay nil, never coerced to 0.0
	if recs[1].Value != nil {
		t.Fatalf("expected nil value for missing datapoint value, got %v", *recs[1].Value)
	}

	// Parquet Zstd round-trip
	rel := "telemetry/v1/metrics/dt=2026-12-19/part-test.parquet"
	if _, err := parquetio.WriteFile(ctx, up, rel, recs); err != nil {
		t.Fatalf("WriteFile MetricRecordV1: %v", err)
	}
	got, err := parquetio.ReadFile[MetricRecordV1](ctx, up, rel)
	if err != nil {
		t.Fatalf("ReadFile MetricRecordV1: %v", err)
	}
	if len(got) != 2 || got[1].Value != nil || got[0].Attributes["core"] != "3" {
		t.Fatalf("Parquet v1 round-trip mismatch: %+v", got)
	}
}

func TestDecodeOTLPLogsJSONAndStrictProducerDLQ(t *testing.T) {
	ingested := time.Date(2026, 12, 19, 10, 5, 0, 0, time.UTC)

	// Missing ar_imms.node_id -> ErrInvalidRecord (DLQ)
	missingNode := []byte(`{
		"resourceLogs": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "edge"}}]},
			"scopeLogs": [{"logRecords": [{"timeUnixNano": "1797674400000000000", "body": {"stringValue": "err"}}]}]
		}]
	}`)
	if _, err := DecodeOTLPLogsJSON(missingNode, ingested, nil); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord for missing node_id, got %v", err)
	}

	// Missing timeUnixNano -> ErrInvalidRecord (DLQ)
	missingTs := []byte(`{
		"resourceLogs": [{
			"resource": {"attributes": [{"key": "ar_imms.node_id", "value": {"stringValue": "node-07"}}]},
			"scopeLogs": [{"logRecords": [{"body": {"stringValue": "err"}}]}]
		}]
	}`)
	if _, err := DecodeOTLPLogsJSON(missingTs, ingested, nil); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("expected ErrInvalidRecord for missing timeUnixNano, got %v", err)
	}

	// Valid log + explicit nil severity
	validLog := []byte(`{
		"resourceLogs": [{
			"resource": {"attributes": [{"key": "ar_imms.node_id", "value": {"stringValue": "node-07"}}]},
			"scopeLogs": [{"logRecords": [
				{"timeUnixNano": "1797674400000000000", "severityText": "warn", "body": {"stringValue": "high temp"}},
				{"timeUnixNano": "1797674405000000000", "body": {"stringValue": "raw line"}}
			]}]
		}]
	}`)
	recs, err := DecodeOTLPLogsJSON(validLog, ingested, nil)
	if err != nil {
		t.Fatalf("DecodeOTLPLogsJSON failed: %v", err)
	}
	if len(recs) != 2 || recs[0].Severity == nil || *recs[0].Severity != "WARN" {
		t.Fatalf("expected WARN severity, got %+v", recs)
	}
	if recs[1].Severity != nil || recs[1].ServiceName != nil {
		t.Fatalf("expected nil severity & service_name, got %+v", recs[1])
	}

	// Real otlp-ingress uses "node_id" directly (and must not duplicate it into attributes)
	ingressLog := []byte(`{
		"resourceLogs": [{
			"resource": {"attributes": [
				{"key": "node_id", "value": {"stringValue": "node-real-01"}},
				{"key": "host.name", "value": {"stringValue": "rack-a1"}}
			]},
			"scopeLogs": [{"logRecords": [
				{"timeUnixNano": "1797674400000000000", "severityText": "ERROR", "body": {"stringValue": "io err"}}
			]}]
		}]
	}`)
	realRecs, err := DecodeOTLPLogsJSON(ingressLog, ingested, nil)
	if err != nil {
		t.Fatalf("DecodeOTLPLogsJSON(node_id): %v", err)
	}
	if len(realRecs) != 1 || realRecs[0].NodeID != "node-real-01" {
		t.Fatalf("expected node-real-01, got %+v", realRecs)
	}
	if _, dup := realRecs[0].Attributes["node_id"]; dup {
		t.Fatalf("node_id must not be duplicated inside attributes: %+v", realRecs[0].Attributes)
	}
	if realRecs[0].Attributes["host.name"] != "rack-a1" {
		t.Fatalf("expected host.name=rack-a1 in attributes, got %+v", realRecs[0].Attributes)
	}
}
