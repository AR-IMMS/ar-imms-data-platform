package replay

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// Extractor reads pre-recorded Prometheus/Loki/Tempo JSON responses from a fixture directory
// and writes them into L0 raw snapshots exactly like live extractors.
type Extractor struct {
	Subtype string // prometheus | loki | tempo
}

func NewExtractor(subtype string) *Extractor {
	return &Extractor{Subtype: subtype}
}

func (e *Extractor) Extract(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	if req.FixtureDir == "" {
		return source.ExtractResult{}, fmt.Errorf("replay extractor: FixtureDir is required")
	}

	switch e.Subtype {
	case task.SubtypePrometheus:
		return e.extractMetrics(ctx, store, bundle, req)
	case task.SubtypeLoki:
		return e.extractLogs(ctx, store, bundle, req)
	case task.SubtypeTempo:
		return e.extractTraces(ctx, store, bundle, req)
	default:
		return source.ExtractResult{}, fmt.Errorf("replay extractor: unsupported subtype %q", e.Subtype)
	}
}

func (e *Extractor) extractMetrics(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	promDir := filepath.Join(req.FixtureDir, "prometheus")
	metricIDs := make([]string, 0, len(bundle.Metrics))
	for id := range bundle.Metrics {
		metricIDs = append(metricIDs, id)
	}
	sort.Strings(metricIDs)

	var res source.ExtractResult
	start, end := source.SnapToGrid(req.WindowStart, req.WindowEnd, req.Step)
	for _, mid := range metricIDs {
		defKey := "MetricDefinition/" + mid
		l0Dir := storage.RawMetricDir(req.ExpKey, mid, bundle.Short8[defKey])
		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		// Look for experiment-specific file first, then shared metric_id.json, else empty response.
		rawBytes := readFixtureOrEmpty(
			[]string{
				filepath.Join(promDir, storage.SanitizeToken(req.ExpKey.Scenario)+"_"+mid+".json"),
				filepath.Join(promDir, mid+".json"),
			},
			`{"status":"success","data":{"resultType":"matrix","result":[]}}`,
		)
		gz, err := source.CompressGzip(rawBytes)
		if err != nil {
			return res, err
		}
		outPath := fmt.Sprintf("%s/part-%d-%d.json.gz", l0Dir, start.UnixMilli(), end.UnixMilli())
		sha, err := store.WriteAtomic(ctx, outPath, gz)
		if err != nil {
			return res, err
		}
		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:           req.TaskID,
			Stage:            task.StageExtract,
			Subtype:          task.SubtypePrometheus,
			RunID:            req.RunID,
			ExperimentKey:    req.ExpKey.String(),
			DefinitionHashes: map[string]string{defKey: bundle.Hashes[defKey]},
			CodeVersion:      req.CodeVersion,
			Outputs:          []storage.ArtifactRef{{Path: outPath, SHA256: sha, SizeBytes: int64(len(gz))}},
		}); err != nil {
			return res, err
		}
		res.ManifestDirs = append(res.ManifestDirs, l0Dir)
	}
	if len(res.ManifestDirs) > 0 {
		res.PrimaryDir = res.ManifestDirs[0]
	}
	return res, nil
}

func (e *Extractor) extractLogs(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	lokiDir := filepath.Join(req.FixtureDir, "loki")
	logIDs := make([]string, 0, len(bundle.LogStreams))
	for id := range bundle.LogStreams {
		logIDs = append(logIDs, id)
	}
	sort.Strings(logIDs)

	var res source.ExtractResult
	for _, lid := range logIDs {
		defKey := "LogStreamDefinition/" + lid
		l0Dir := storage.RawLogsDir(req.ExpKey, lid, bundle.Short8[defKey])
		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		rawBytes := readFixtureOrEmpty(
			[]string{
				filepath.Join(lokiDir, storage.SanitizeToken(req.ExpKey.Scenario)+"_"+lid+".json"),
				filepath.Join(lokiDir, lid+".json"),
			},
			`{"status":"success","data":{"resultType":"streams","result":[]}}`,
		)
		gz, err := source.CompressGzip(rawBytes)
		if err != nil {
			return res, err
		}
		outPath := fmt.Sprintf("%s/part-0000-%d-%d.json.gz", l0Dir, req.WindowStart.UTC().UnixNano(), req.WindowEnd.UTC().UnixNano())
		sha, err := store.WriteAtomic(ctx, outPath, gz)
		if err != nil {
			return res, err
		}
		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:           req.TaskID,
			Stage:            task.StageExtract,
			Subtype:          task.SubtypeLoki,
			RunID:            req.RunID,
			ExperimentKey:    req.ExpKey.String(),
			DefinitionHashes: map[string]string{defKey: bundle.Hashes[defKey]},
			CodeVersion:      req.CodeVersion,
			Outputs:          []storage.ArtifactRef{{Path: outPath, SHA256: sha, SizeBytes: int64(len(gz))}},
		}); err != nil {
			return res, err
		}
		res.ManifestDirs = append(res.ManifestDirs, l0Dir)
	}
	if len(res.ManifestDirs) > 0 {
		res.PrimaryDir = res.ManifestDirs[0]
	}
	return res, nil
}

func (e *Extractor) extractTraces(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	tempoDir := filepath.Join(req.FixtureDir, "tempo")
	traceIDs := make([]string, 0, len(bundle.Traces))
	for id := range bundle.Traces {
		traceIDs = append(traceIDs, id)
	}
	sort.Strings(traceIDs)

	var res source.ExtractResult
	for _, tid := range traceIDs {
		defKey := "TraceQueryDefinition/" + tid
		l0Dir := storage.RawTracesDir(req.ExpKey, tid, bundle.Short8[defKey])
		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		rawBytes := readFixtureOrEmpty(
			[]string{
				filepath.Join(tempoDir, storage.SanitizeToken(req.ExpKey.Scenario)+"_"+tid+".json"),
				filepath.Join(tempoDir, tid+".json"),
			},
			`{"traces":[]}`,
		)
		gz, err := source.CompressGzip(rawBytes)
		if err != nil {
			return res, err
		}
		outPath := l0Dir + "/part-000.json.gz"
		sha, err := store.WriteAtomic(ctx, outPath, gz)
		if err != nil {
			return res, err
		}
		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:           req.TaskID,
			Stage:            task.StageExtract,
			Subtype:          task.SubtypeTempo,
			RunID:            req.RunID,
			ExperimentKey:    req.ExpKey.String(),
			DefinitionHashes: map[string]string{defKey: bundle.Hashes[defKey]},
			CodeVersion:      req.CodeVersion,
			Outputs:          []storage.ArtifactRef{{Path: outPath, SHA256: sha, SizeBytes: int64(len(gz))}},
		}); err != nil {
			return res, err
		}
		res.ManifestDirs = append(res.ManifestDirs, l0Dir)
	}
	if len(res.ManifestDirs) > 0 {
		res.PrimaryDir = res.ManifestDirs[0]
	}
	return res, nil
}

func readFixtureOrEmpty(candidates []string, fallback string) []byte {
	for _, p := range candidates {
		if b, err := os.ReadFile(p); err == nil {
			return b
		}
	}
	return []byte(fallback)
}
