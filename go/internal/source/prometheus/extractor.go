package prometheus

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// Extractor queries Prometheus /api/v1/query_range per MetricDefinition and stores gzipped raw snapshots.
type Extractor struct {
	BaseURL string
	HTTP    *source.HTTPClient
}

func NewExtractor(baseURL string, src config.SourceDefinition) *Extractor {
	return &Extractor{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    source.NewHTTPClient(src),
	}
}

func (e *Extractor) Extract(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	step := req.Step
	if step <= 0 {
		step = 15 * time.Second
	}
	rateWin := req.RateWindow
	if rateWin == "" {
		rateWin = "1m"
	}
	start, end := source.SnapToGrid(req.WindowStart, req.WindowEnd, step)

	maxPts := 10000
	if srcDef, ok := bundle.Sources["prometheus"]; ok && srcDef.Spec.MaxPointsPerChunk > 0 {
		maxPts = srcDef.Spec.MaxPointsPerChunk
	}
	chunkDur := time.Duration(maxPts) * step

	metricIDs := make([]string, 0, len(bundle.Metrics))
	for id := range bundle.Metrics {
		metricIDs = append(metricIDs, id)
	}
	sort.Strings(metricIDs)

	var res source.ExtractResult
	for _, mid := range metricIDs {
		def := bundle.Metrics[mid]
		defKey := "MetricDefinition/" + mid
		short8 := bundle.Short8[defKey]
		l0Dir := storage.RawMetricDir(req.ExpKey, mid, short8)

		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		query := RenderQuery(def.Spec.Query, rateWin)
		var outputs []storage.ArtifactRef

		for cur := start; !cur.After(end); cur = cur.Add(chunkDur) {
			chunkEnd := cur.Add(chunkDur - step)
			if chunkEnd.After(end) {
				chunkEnd = end
			}
			u := fmt.Sprintf("%s/api/v1/query_range?query=%s&start=%s&end=%s&step=%ds",
				e.BaseURL,
				url.QueryEscape(query),
				strconv.FormatInt(cur.Unix(), 10),
				strconv.FormatInt(chunkEnd.Unix(), 10),
				int64(step.Seconds()),
			)
			body, err := e.HTTP.GetBytes(ctx, u)
			if err != nil {
				return res, fmt.Errorf("prometheus metric %s [%s..%s]: %w", mid, cur.Format(time.RFC3339), chunkEnd.Format(time.RFC3339), err)
			}
			gz, err := source.CompressGzip(body)
			if err != nil {
				return res, err
			}
			outPath := fmt.Sprintf("%s/part-%d-%d.json.gz", l0Dir, cur.UnixMilli(), chunkEnd.UnixMilli())
			sha, err := store.WriteAtomic(ctx, outPath, gz)
			if err != nil {
				return res, err
			}
			outputs = append(outputs, storage.ArtifactRef{
				Path:      outPath,
				SHA256:    sha,
				SizeBytes: int64(len(gz)),
			})
			if chunkEnd.Equal(end) {
				break
			}
		}

		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:        req.TaskID,
			Stage:         task.StageExtract,
			Subtype:       task.SubtypePrometheus,
			RunID:         req.RunID,
			ExperimentKey: req.ExpKey.String(),
			DefinitionHashes: map[string]string{
				defKey: bundle.Hashes[defKey],
			},
			CodeVersion: req.CodeVersion,
			Outputs:     outputs,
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

// RenderQuery substitutes {{ .RateWindow }} cleanly without template overhead.
func RenderQuery(q, rateWindow string) string {
	return strings.TrimSpace(strings.ReplaceAll(q, "{{ .RateWindow }}", rateWindow))
}
