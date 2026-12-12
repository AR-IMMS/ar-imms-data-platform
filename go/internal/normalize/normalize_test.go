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
