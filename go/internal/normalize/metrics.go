package normalize

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

type promQueryRangeResp struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// NormalizeMetrics reads L0 Prometheus snapshots, applies LeakageDenylist, and writes L1 metrics Parquet.
func NormalizeMetrics(
	ctx context.Context,
	store storage.Store,
	bundle *config.Bundle,
	taskID string,
	exp storage.ExperimentKey,
	inputs []storage.ArtifactRef,
	defHashes map[string]string,
	codeVersion string,
) (string, error) {
	outDir := storage.NormalizedDir("metrics", exp)
	if _, committed, err := storage.IsCommitted(ctx, store, outDir, taskID); err == nil && committed {
		return outDir, nil
	}

	deny, err := CompileDenylist(bundle)
	if err != nil {
		return "", err
	}
	resolver := NewEntityResolver(bundle)

	var rows []MetricRow
	var droppedLeakage int64

	sortedInputs := append([]storage.ArtifactRef(nil), inputs...)
	sort.Slice(sortedInputs, func(i, j int) bool { return sortedInputs[i].Path < sortedInputs[j].Path })

	for _, in := range sortedInputs {
		metricID := extractDefIDFromPath(in.Path)
		def, hasDef := bundle.Metrics[metricID]

		gzBytes, err := store.Read(ctx, in.Path)
		if err != nil {
			return "", fmt.Errorf("read raw metric %s: %w", in.Path, err)
		}
		raw, err := source.DecompressGzip(gzBytes)
		if err != nil {
			return "", fmt.Errorf("gunzip %s: %w", in.Path, err)
		}
		var resp promQueryRangeResp
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", fmt.Errorf("decode prom json %s: %w", in.Path, err)
		}

		for _, series := range resp.Data.Result {
			labels := series.Metric
			host := resolver.ResolveHostAlias(resolver.FirstLabel(labels, "host"))
			container := resolver.ResolveContainerAlias(resolver.FirstLabel(labels, "container"))
			service := resolver.ResolveServiceAlias(resolver.FirstLabel(labels, "service"))

			kind := "host"
			entityName := host
			if hasDef {
				kind = def.Spec.Entity.Kind
				switch kind {
				case "container":
					entityName = container
				case "service":
					entityName = service
				default:
					entityName = host
				}
			} else if container != "" {
				kind = "container"
				entityName = container
			} else if service != "" {
				kind = "service"
				entityName = service
			}

			if deny.DropMetric(labels, kind, entityName) {
				droppedLeakage += int64(len(series.Values))
				continue
			}

			entityID := resolver.FormatEntityID(kind, host, container, service)
			canonLabels, _ := config.CanonicalJSON(labels)
			sum := sha256.Sum256(canonLabels)
			seriesHash := hex.EncodeToString(sum[:])[:16]

			for _, pt := range series.Values {
				if len(pt) < 2 {
					continue
				}
				tsFloat, ok := toFloat(pt[0])
				if !ok {
					continue
				}
				valFloat, ok := toFloat(pt[1])
				if !ok || math.IsNaN(valFloat) || math.IsInf(valFloat, 0) {
					continue
				}
				rows = append(rows, MetricRow{
					TsMs:             int64(math.Round(tsFloat * 1000.0)),
					RunID:            exp.RunID,
					ExperimentKey:    exp.String(),
					EntityID:         entityID,
					EntityKind:       kind,
					NodeID:           labels["node_id"],
					Host:             host,
					Service:          service,
					Container:        container,
					MetricID:         metricID,
					Value:            valFloat,
					SourceSeriesHash: seriesHash,
					LabelsJSON:       string(canonLabels),
					SchemaVersion:    SchemaVersion,
				})
			}
		}
	}

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].TsMs != rows[j].TsMs {
			return rows[i].TsMs < rows[j].TsMs
		}
		if rows[i].EntityID != rows[j].EntityID {
			return rows[i].EntityID < rows[j].EntityID
		}
		if rows[i].MetricID != rows[j].MetricID {
			return rows[i].MetricID < rows[j].MetricID
		}
		return rows[i].SourceSeriesHash < rows[j].SourceSeriesHash
	})

	outPath := fmt.Sprintf("%s/part-%s.parquet", outDir, taskID)
	ref, err := parquetio.WriteFile(ctx, store, outPath, rows)
	if err != nil {
		return "", err
	}

	if err := storage.WriteManifest(ctx, store, outDir, &storage.Manifest{
		TaskID:           taskID,
		Stage:            task.StageNormalize,
		Subtype:          task.SubtypeMetrics,
		RunID:            exp.RunID,
		ExperimentKey:    exp.String(),
		Inputs:           sortedInputs,
		DefinitionHashes: defHashes,
		CodeVersion:      codeVersion,
		RowCounts: map[string]int64{
			"metrics":         int64(len(rows)),
			"dropped_leakage": droppedLeakage,
		},
		Outputs: []storage.ArtifactRef{ref},
	}); err != nil {
		return "", err
	}
	return outDir, nil
}

func extractDefIDFromPath(p string) string {
	for _, seg := range strings.Split(path.Clean(p), "/") {
		if strings.HasPrefix(seg, "def=") {
			rest := strings.TrimPrefix(seg, "def=")
			if idx := strings.IndexByte(rest, '@'); idx >= 0 {
				return rest[:idx]
			}
			return rest
		}
	}
	return "unknown"
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	default:
		return 0, false
	}
}
