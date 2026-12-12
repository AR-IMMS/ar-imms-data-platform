package source_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/loki"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/prometheus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/tempo"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

func testSourceDef(maxPts, pageLimit int) config.SourceDefinition {
	return config.SourceDefinition{
		APIVersion: config.ExpectedAPIVersion,
		Kind:       "SourceDefinition",
		Metadata:   config.Metadata{ID: "test", Version: 1},
		Spec: config.SourceSpec{
			RateLimitRPS:      100,
			MaxConcurrency:    4,
			RequestTimeout:    "2s",
			MaxPointsPerChunk: maxPts,
			PageLimit:         pageLimit,
			Retry:             &config.RetryConfig{MaxAttempts: 4, BaseBackoff: "5ms", MaxBackoff: "20ms"},
		},
	}
}

func TestPrometheusRetryAndChunking(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"host_name":"win-ws01"},"values":[[1700000010,"0.5"]]}]}}`))
	}))
	defer srv.Close()

	store, _ := storage.NewLocalFS(t.TempDir())
	srcDef := testSourceDef(10, 100) // 10 points * 15s = 150s per chunk
	bundle := &config.Bundle{
		Sources: map[string]config.SourceDefinition{"prometheus": srcDef},
		Metrics: map[string]config.MetricDefinition{
			"host.cpu.utilization": {
				Metadata: config.Metadata{ID: "host.cpu.utilization", Version: 1},
				Spec:     config.MetricSpec{Source: "prometheus", Query: "up"},
			},
		},
		Hashes: map[string]string{"MetricDefinition/host.cpu.utilization": "abcdef123456"},
		Short8: map[string]string{"MetricDefinition/host.cpu.utilization": "abcdef12"},
	}

	ext := prometheus.NewExtractor(srv.URL, srcDef)
	start := time.Unix(1700000000, 0).UTC()
	end := start.Add(5 * time.Minute) // 300s => 2 chunks of 150s
	exp, _ := storage.ParseExperimentID("run-1/SCN-01/v/r0")

	res, err := ext.Extract(ctx, store, bundle, source.ExtractRequest{
		TaskID:      "t-prom-1",
		RunID:       "run-1",
		ExpKey:      exp,
		WindowStart: start,
		WindowEnd:   end,
		Step:        15 * time.Second,
	})
	if err != nil {
		t.Fatalf("Extract failed: %v", err)
	}
	if len(res.ManifestDirs) != 1 {
		t.Fatalf("expected 1 manifest dir, got %d", len(res.ManifestDirs))
	}
	m, ok, err := storage.IsCommitted(ctx, store, res.PrimaryDir, "t-prom-1")
	if err != nil || !ok {
		t.Fatalf("expected committed manifest, got ok=%v err=%v", ok, err)
	}
	if len(m.Outputs) < 2 {
		t.Fatalf("expected >= 2 chunked outputs for 300s @ maxPts=10, got %d", len(m.Outputs))
	}
	if calls.Load() < 4 {
		t.Fatalf("expected 2 initial 503 retries + 2 chunks >= 4 calls, got %d", calls.Load())
	}
}

func TestLokiPaginationAndBoundaryDedup(t *testing.T) {
	ctx := context.Background()
	var page atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := page.Add(1)
		if p == 1 {
			// limit=2 -> returns 2 lines, last ts = 1002
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"edge-worker"},"values":[["1000","l1"],["1002","l2"]]}]}}`))
			return
		}
		if p == 2 {
			// Page 2 overlaps boundary ["1002","l2"] and adds ["1005","l3"]
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"edge-worker"},"values":[["1002","l2"],["1005","l3"]]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"streams","result":[]}}`))
	}))
	defer srv.Close()

	store, _ := storage.NewLocalFS(t.TempDir())
	srcDef := testSourceDef(100, 2)
	bundle := &config.Bundle{
		Sources: map[string]config.SourceDefinition{"loki": srcDef},
		LogStreams: map[string]config.LogStreamDefinition{
			"logs.edge-probe": {
				Metadata: config.Metadata{ID: "logs.edge-probe", Version: 1},
				Spec:     config.LogStreamSpec{Source: "loki", Selector: `{service_name="edge-worker"}`},
			},
		},
		Hashes: map[string]string{"LogStreamDefinition/logs.edge-probe": "11112222"},
		Short8: map[string]string{"LogStreamDefinition/logs.edge-probe": "11112222"},
	}

	ext := loki.NewExtractor(srv.URL, srcDef)
	exp, _ := storage.ParseExperimentID("run-1/SCN-01/v/r0")
	res, err := ext.Extract(ctx, store, bundle, source.ExtractRequest{
		TaskID:      "t-loki-1",
		RunID:       "run-1",
		ExpKey:      exp,
		WindowStart: time.Unix(0, 900).UTC(),
		WindowEnd:   time.Unix(0, 2000).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := storage.ReadManifest(ctx, store, res.PrimaryDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Outputs) != 2 {
		t.Fatalf("expected 2 paginated outputs, got %d", len(m.Outputs))
	}

	// Verify boundary line ["1002","l2"] was deduplicated from page 2.
	gz2, _ := store.Read(ctx, m.Outputs[1].Path)
	raw2, _ := source.DecompressGzip(gz2)
	var resp2 loki.QueryRangeResponse
	if err := json.Unmarshal(raw2, &resp2); err != nil {
		t.Fatal(err)
	}
	vals := resp2.Data.Result[0].Values
	if len(vals) != 1 || vals[0][0] != "1005" {
		t.Fatalf("expected boundary duplicate dropped leaving only 1005, got %+v", vals)
	}
}

func TestTempoDeterministicSamplingCap(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/search" {
			_, _ = w.Write([]byte(`{"traces":[{"traceID":"tr-a"},{"traceID":"tr-b"},{"traceID":"tr-c"},{"traceID":"tr-d"}]}`))
			return
		}
		_, _ = fmt.Fprintf(w, `{"batches":[],"trace_id":"%s"}`, r.URL.Path)
	}))
	defer srv.Close()

	store, _ := storage.NewLocalFS(t.TempDir())
	srcDef := testSourceDef(100, 100)
	bundle := &config.Bundle{
		Sources: map[string]config.SourceDefinition{"tempo": srcDef},
		Traces: map[string]config.TraceQueryDefinition{
			"traces.edge-probe": {
				Metadata: config.Metadata{ID: "traces.edge-probe", Version: 1},
				Spec: config.TraceQuerySpec{
					Source:   "tempo",
					Services: []string{"edge-gateway"},
					Sampling: config.TraceSamplingCfg{Strategy: "deterministic_hash", MaxTraces: 2},
				},
			},
		},
		Hashes: map[string]string{"TraceQueryDefinition/traces.edge-probe": "33334444"},
		Short8: map[string]string{"TraceQueryDefinition/traces.edge-probe": "33334444"},
	}

	ext := tempo.NewExtractor(srv.URL, srcDef)
	exp, _ := storage.ParseExperimentID("run-1/SCN-01/v/r0")
	res, err := ext.Extract(ctx, store, bundle, source.ExtractRequest{
		TaskID:      "t-tempo-1",
		RunID:       "run-1",
		ExpKey:      exp,
		WindowStart: time.Unix(1700000000, 0).UTC(),
		WindowEnd:   time.Unix(1700000100, 0).UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	m, _ := storage.ReadManifest(ctx, store, res.PrimaryDir)
	gz, _ := store.Read(ctx, m.Outputs[0].Path)
	raw, _ := source.DecompressGzip(gz)
	var tb tempo.TraceBundle
	_ = json.Unmarshal(raw, &tb)
	if len(tb.Traces) != 2 {
		t.Fatalf("expected deterministic cap of 2 traces, got %d", len(tb.Traces))
	}
}
