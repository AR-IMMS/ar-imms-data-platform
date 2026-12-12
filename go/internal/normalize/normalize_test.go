package normalize

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

func loadTestBundle(t *testing.T) *config.Bundle {
	t.Helper()
	defsDir := filepath.Join("..", "..", "..", "definitions")
	schemasDir := filepath.Join("..", "..", "..", "schemas", "definitions")
	b, err := config.LoadBundle(defsDir, schemasDir)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestNormalizeLeakageDenylistAndDeterminism(t *testing.T) {
	ctx := context.Background()
	bundle := loadTestBundle(t)
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	exp, _ := storage.ParseExperimentID("run-1/SCN-04/default/r0")

	// Metrics: 1 real worker series + 1 toxiproxy series (must be dropped).
	promJSON := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"host_name":"win-ws01","container_name":"edge-worker"},"values":[[1700000000,"0.55"]]},` +
		`{"metric":{"host_name":"win-ws01","container_name":"toxiproxy"},"values":[[1700000000,"0.99"]]}` +
		`]}}`
	gzProm, _ := source.CompressGzip([]byte(promJSON))
	promPath := storage.RawMetricDir(exp, "container.cpu.utilization", "abc12345") + "/part-0-15.json.gz"
	shaProm, err := store.WriteAtomic(ctx, promPath, gzProm)
	if err != nil {
		t.Fatal(err)
	}

	dir1, err := NormalizeMetrics(ctx, store, bundle, "task-norm-1", exp, []storage.ArtifactRef{
		{Path: promPath, SHA256: shaProm, SizeBytes: int64(len(gzProm))},
	}, map[string]string{"bundle": bundle.BundleHash}, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}

	m1, err := storage.ReadManifest(ctx, store, dir1)
	if err != nil {
		t.Fatal(err)
	}
	if m1.RowCounts["metrics"] != 1 || m1.RowCounts["dropped_leakage"] != 1 {
		t.Fatalf("unexpected row counts: %+v", m1.RowCounts)
	}

	rows, err := parquetio.ReadFile[MetricRow](ctx, store, m1.Outputs[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Container != "edge-worker" {
		t.Fatalf("expected only edge-worker metric, got %+v", rows)
	}

	// Logs: 1 normal log + 1 /chaos/latency log (must be dropped).
	lokiJSON := `{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"edge-worker","host_name":"win-ws01"},"values":[` +
		`["1700000000000000000","{\"level\":\"info\",\"msg\":\"handled request\",\"trace_id\":\"t1\"}"],` +
		`["1700000001000000000","{\"level\":\"warn\",\"msg\":\"POST /chaos/latency injected\"}"]` +
		`]}]}}`
	gzLoki, _ := source.CompressGzip([]byte(lokiJSON))
	lokiPath := storage.RawLogsDir(exp, "logs.edge-probe", "11112222") + "/part-0.json.gz"
	shaLoki, _ := store.WriteAtomic(ctx, lokiPath, gzLoki)

	logDir, err := NormalizeLogs(ctx, store, bundle, "task-logs-1", exp, []storage.ArtifactRef{
		{Path: lokiPath, SHA256: shaLoki, SizeBytes: int64(len(gzLoki))},
	}, map[string]string{"bundle": bundle.BundleHash}, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}
	lm, _ := storage.ReadManifest(ctx, store, logDir)
	if lm.RowCounts["logs"] != 1 || lm.RowCounts["dropped_leakage"] != 1 {
		t.Fatalf("unexpected log row counts: %+v", lm.RowCounts)
	}
	logRows, _ := parquetio.ReadFile[LogRow](ctx, store, lm.Outputs[0].Path)
	if len(logRows) != 1 || strings.Contains(logRows[0].Body, "/chaos/") {
		t.Fatalf("leakage log survived normalization: %+v", logRows)
	}
}

func TestNormalizeSpansTempoBase64IDsAndCallEdges(t *testing.T) {
	ctx := context.Background()
	bundle := loadTestBundle(t)
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	exp, _ := storage.ParseExperimentID("run-b64/SCN-04/default/r0")

	// Base64 trace/span IDs as returned by Tempo /api/traces/<id>.
	// "CZuJ1jxucMVb3ITcvRkttQ==" -> "099b89d63c6e70c55bdc84dcbd192db5"
	// "loKat0ycRqM="             -> "96829ab74c9c46a3"
	// "AQIDBAUGBwg="             -> "0102030405060708"
	traceJSON := `{"traces":[{"batches":[` +
		`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"edge-gateway"}},{"key":"host.name","value":{"stringValue":"DESKTOP-HHD59JA"}}]},` +
		`"scopeSpans":[{"spans":[{"traceId":"CZuJ1jxucMVb3ITcvRkttQ==","spanId":"loKat0ycRqM=","name":"GET /api/ping","kind":"SPAN_KIND_SERVER","startTimeUnixNano":"1797047585756000000","endTimeUnixNano":"1797047585766000000","attributes":[{"key":"http.response.status_code","value":{"intValue":"200"}}],"status":{"code":"STATUS_CODE_OK"}}]}]},` +
		`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"edge-worker"}},{"key":"host.name","value":{"stringValue":"DESKTOP-HHD59JA"}}]},` +
		`"scopeSpans":[{"spans":[{"traceId":"CZuJ1jxucMVb3ITcvRkttQ==","spanId":"AQIDBAUGBwg=","parentSpanId":"loKat0ycRqM=","name":"POST /work","kind":"SPAN_KIND_SERVER","startTimeUnixNano":"1797047585758000000","endTimeUnixNano":"1797047585764000000","attributes":[{"key":"http.status_code","value":{"intValue":"503"}}],"status":{"code":"STATUS_CODE_ERROR"}}]}]}` +
		`]}]}`
	gzTrace, _ := source.CompressGzip([]byte(traceJSON))
	rawPath := storage.RawTracesDir(exp, "traces.edge-probe", "deadbeef") + "/part-000.json.gz"
	shaTrace, err := store.WriteAtomic(ctx, rawPath, gzTrace)
	if err != nil {
		t.Fatal(err)
	}

	outDir, err := NormalizeSpans(ctx, store, bundle, "task-spans-b64", exp, []storage.ArtifactRef{
		{Path: rawPath, SHA256: shaTrace, SizeBytes: int64(len(gzTrace))},
	}, map[string]string{"bundle": bundle.BundleHash}, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}
	m, err := storage.ReadManifest(ctx, store, outDir)
	if err != nil {
		t.Fatal(err)
	}
	if m.RowCounts["spans"] != 2 || m.RowCounts["span_call_edges"] != 1 {
		t.Fatalf("expected 2 spans and 1 call edge, got %+v", m.RowCounts)
	}

	spans, err := parquetio.ReadFile[SpanRow](ctx, store, m.Outputs[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	if spans[0].TraceID != "099b89d63c6e70c55bdc84dcbd192db5" {
		t.Fatalf("unexpected decoded trace_id: %q", spans[0].TraceID)
	}
	if spans[0].SpanID != "96829ab74c9c46a3" || spans[0].HTTPStatus != 200 {
		t.Fatalf("unexpected decoded gateway span: %+v", spans[0])
	}
	if spans[1].SpanID != "0102030405060708" || spans[1].ParentSpanID != "96829ab74c9c46a3" || spans[1].HTTPStatus != 503 {
		t.Fatalf("unexpected decoded worker span: %+v", spans[1])
	}

	edges, err := parquetio.ReadFile[TopologyEdgeRow](ctx, store, m.Outputs[1].Path)
	if err != nil {
		t.Fatal(err)
	}
	if len(edges) != 1 || edges[0].SrcEntityID != "service:edge-gateway" || edges[0].DstEntityID != "service:edge-worker" {
		t.Fatalf("unexpected call edges: %+v", edges)
	}
}

func TestNormalizeComposeContainerAliasesAndInventoryHostLabel(t *testing.T) {
	ctx := context.Background()
	bundle := loadTestBundle(t)
	store, err := storage.NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	exp, _ := storage.ParseExperimentID("run-live-fmt/SCN-02/default/r0")

	// 1. Compose container names: worker maps to canonical edge-worker; toxiproxy & edge-loadgen drop.
	promJSON := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"host_name":"DESKTOP-HHD59JA","container_name":"ar-imms-edge-probe-edge-worker-1"},"values":[[1700000000,"67108864"]]},` +
		`{"metric":{"host_name":"DESKTOP-HHD59JA","container_name":"ar-imms-edge-probe-toxiproxy-1"},"values":[[1700000000,"3604480"]]},` +
		`{"metric":{"host_name":"DESKTOP-HHD59JA","container_name":"ar-imms-edge-probe-edge-loadgen-1"},"values":[[1700000000,"2269184"]]}` +
		`]}}`
	gzProm, _ := source.CompressGzip([]byte(promJSON))
	promPath := storage.RawMetricDir(exp, "container.memory.rss_bytes", "mem12345") + "/part-0-15.json.gz"
	shaProm, _ := store.WriteAtomic(ctx, promPath, gzProm)

	mDir, err := NormalizeMetrics(ctx, store, bundle, "task-mem-alias", exp, []storage.ArtifactRef{
		{Path: promPath, SHA256: shaProm, SizeBytes: int64(len(gzProm))},
	}, map[string]string{"bundle": bundle.BundleHash}, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}
	mm, _ := storage.ReadManifest(ctx, store, mDir)
	if mm.RowCounts["metrics"] != 1 || mm.RowCounts["dropped_leakage"] != 2 {
		t.Fatalf("expected 1 kept worker metric and 2 dropped chaos containers, got %+v", mm.RowCounts)
	}
	mRows, _ := parquetio.ReadFile[MetricRow](ctx, store, mm.Outputs[0].Path)
	if mRows[0].EntityID != "container:DESKTOP-HHD59JA:edge-worker" || mRows[0].Container != "edge-worker" {
		t.Fatalf("unexpected aliased container metric: %+v", mRows[0])
	}

	// 2. Chaos normalizer maps host="local" -> inventory prometheus_host_label ("DESKTOP-HHD59JA").
	invYAML := `apiVersion: chaos.ar-imms/v1
kind: Inventory
metadata:
  name: single-host-acceptance
hosts:
  - name: local
    telemetry:
      prometheus_host_label: DESKTOP-HHD59JA
containers:
  - name: edge-worker
    host: local
services:
  - name: toxiproxy
    host: local
`
	gtJSON := `{"experiment_id":"run-live-fmt/SCN-02/default/r0","scenario_id":"SCN-02","variant":"default","repeat_index":0,"mode":"fast-demo","seed":42,"fault_type":"container_memory_limit","status":"completed","target_hosts":["local"],"root_cause_entity":{"kind":"container","host":"local","service":"edge-worker","name":"edge-worker"},"affected_entities":[{"kind":"container","host":"local","service":"edge-worker","name":"edge-worker"}]}` + "\n"

	invPath := storage.RawChaosDir(exp.RunID) + "/inventory.yaml"
	gtPath := storage.RawChaosDir(exp.RunID) + "/ground-truth.jsonl"
	shaInv, _ := store.WriteAtomic(ctx, invPath, []byte(invYAML))
	shaGT, _ := store.WriteAtomic(ctx, gtPath, []byte(gtJSON))

	cDir, err := NormalizeChaos(ctx, store, bundle, "task-chaos-alias", exp, []storage.ArtifactRef{
		{Path: invPath, SHA256: shaInv, SizeBytes: int64(len(invYAML))},
		{Path: gtPath, SHA256: shaGT, SizeBytes: int64(len(gtJSON))},
	}, map[string]string{"bundle": bundle.BundleHash}, "0.1.0")
	if err != nil {
		t.Fatal(err)
	}
	cm, _ := storage.ReadManifest(ctx, store, cDir)
	gtRows, _ := parquetio.ReadFile[GroundTruthRow](ctx, store, cm.Outputs[0].Path)
	if len(gtRows) != 1 || gtRows[0].RootCauseEntityID != "container:DESKTOP-HHD59JA:edge-worker" {
		t.Fatalf("expected DESKTOP-HHD59JA root cause entity, got %+v", gtRows)
	}
	if !strings.Contains(gtRows[0].TargetHostsJSON, "DESKTOP-HHD59JA") {
		t.Fatalf("expected target host DESKTOP-HHD59JA, got %s", gtRows[0].TargetHostsJSON)
	}
}
