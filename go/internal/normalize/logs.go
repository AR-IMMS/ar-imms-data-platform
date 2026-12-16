package normalize

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/loki"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// NormalizeLogs reads L0 Loki snapshots, filters LeakageDenylist, and writes L1 logs Parquet.
func NormalizeLogs(
	ctx context.Context,
	store storage.Store,
	bundle *config.Bundle,
	taskID string,
	exp storage.ExperimentKey,
	inputs []storage.ArtifactRef,
	defHashes map[string]string,
	codeVersion string,
) (string, error) {
	outDir := storage.NormalizedDir("logs", exp)
	if _, committed, err := storage.IsCommitted(ctx, store, outDir, taskID); err == nil && committed {
		return outDir, nil
	}

	deny, err := CompileDenylist(bundle)
	if err != nil {
		return "", err
	}
	resolver := NewEntityResolver(bundle)

	sortedInputs := append([]storage.ArtifactRef(nil), inputs...)
	sort.Slice(sortedInputs, func(i, j int) bool { return sortedInputs[i].Path < sortedInputs[j].Path })

	var rows []LogRow
	var droppedLeakage int64

	for _, in := range sortedInputs {
		gzBytes, err := store.Read(ctx, in.Path)
		if err != nil {
			return "", fmt.Errorf("read raw logs %s: %w", in.Path, err)
		}
		raw, err := source.DecompressGzip(gzBytes)
		if err != nil {
			return "", fmt.Errorf("gunzip %s: %w", in.Path, err)
		}
		var resp loki.QueryRangeResponse
		if err := json.Unmarshal(raw, &resp); err != nil {
			return "", fmt.Errorf("decode loki json %s: %w", in.Path, err)
		}

		for _, stream := range resp.Data.Result {
			host := resolver.ResolveHostAlias(resolver.FirstLabel(stream.Stream, "host"))
			service := resolver.ResolveServiceAlias(resolver.FirstLabel(stream.Stream, "service"))
			entityID := resolver.FormatEntityID("service", host, "", service)

			for _, pair := range stream.Values {
				if len(pair) < 2 {
					continue
				}
				tsNs, perr := strconv.ParseInt(pair[0], 10, 64)
				if perr != nil {
					continue
				}
				body := pair[1]
				if deny.DropLog(service, body) {
					droppedLeakage++
					continue
				}

				severity := ""
				traceID := ""
				spanID := ""
				attrs := make(map[string]any)
				for k, v := range stream.Stream {
					attrs[k] = v
				}
				var parsedBody map[string]any
				if json.Unmarshal([]byte(body), &parsedBody) == nil {
					if s, ok := parsedBody["level"].(string); ok {
						severity = s
					} else if s, ok := parsedBody["severity"].(string); ok {
						severity = s
					}
					if t, ok := parsedBody["trace_id"].(string); ok {
						traceID = t
					}
					if sp, ok := parsedBody["span_id"].(string); ok {
						spanID = sp
					}
					for k, v := range parsedBody {
						if k != "msg" && k != "message" {
							attrs[k] = v
						}
					}
				}
				canonAttrs, _ := config.CanonicalJSON(attrs)

				rows = append(rows, LogRow{
					TsMs:           tsNs / 1_000_000,
					RunID:          exp.RunID,
					ExperimentKey:  exp.String(),
					EntityID:       entityID,
					NodeID:         stream.Stream["node_id"],
					Service:        service,
					Host:           host,
					Severity:       severity,
					Body:           body,
					TraceID:        traceID,
					SpanID:         spanID,
					AttributesJSON: string(canonAttrs),
					SchemaVersion:  SchemaVersion,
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
		if rows[i].TraceID != rows[j].TraceID {
			return rows[i].TraceID < rows[j].TraceID
		}
		return rows[i].Body < rows[j].Body
	})

	outPath := fmt.Sprintf("%s/part-%s.parquet", outDir, taskID)
	ref, err := parquetio.WriteFile(ctx, store, outPath, rows)
	if err != nil {
		return "", err
	}
	if err := storage.WriteManifest(ctx, store, outDir, &storage.Manifest{
		TaskID:           taskID,
		Stage:            task.StageNormalize,
		Subtype:          task.SubtypeLogs,
		RunID:            exp.RunID,
		ExperimentKey:    exp.String(),
		Inputs:           sortedInputs,
		DefinitionHashes: defHashes,
		CodeVersion:      codeVersion,
		RowCounts: map[string]int64{
			"logs":            int64(len(rows)),
			"dropped_leakage": droppedLeakage,
		},
		Outputs: []storage.ArtifactRef{ref},
	}); err != nil {
		return "", err
	}
	return outDir, nil
}
