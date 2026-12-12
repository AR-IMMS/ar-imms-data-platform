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
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/tempo"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

type otlpTracePayload struct {
	Batches []struct {
		Resource struct {
			Attributes []otlpAttr `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Spans []otlpSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"batches"`
}

type otlpSpan struct {
	TraceID           string     `json:"traceId"`
	SpanID            string     `json:"spanId"`
	ParentSpanID      string     `json:"parentSpanId"`
	Name              string     `json:"name"`
	Kind              string     `json:"kind"`
	StartTimeUnixNano any        `json:"startTimeUnixNano"`
	EndTimeUnixNano   any        `json:"endTimeUnixNano"`
	Attributes        []otlpAttr `json:"attributes"`
	Status            struct {
		Code string `json:"code"`
	} `json:"status"`
}

type otlpAttr struct {
	Key   string `json:"key"`
	Value struct {
		StringValue string `json:"stringValue,omitempty"`
		IntValue    any    `json:"intValue,omitempty"`
	} `json:"value"`
}

// NormalizeSpans reads L0 Tempo trace bundles, filters LeakageDenylist, writes L1 spans Parquet,
// and derives span-based service-to-service call edges into topology_edges when enabled.
func NormalizeSpans(
	ctx context.Context,
	store storage.Store,
	bundle *config.Bundle,
	taskID string,
	exp storage.ExperimentKey,
	inputs []storage.ArtifactRef,
	defHashes map[string]string,
	codeVersion string,
) (string, error) {
	outDir := storage.NormalizedDir("spans", exp)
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

	var rows []SpanRow
	var droppedLeakage int64
	callCounts := make(map[string]float64)

	for _, in := range sortedInputs {
		gzBytes, err := store.Read(ctx, in.Path)
		if err != nil {
			return "", fmt.Errorf("read raw traces %s: %w", in.Path, err)
		}
		raw, err := source.DecompressGzip(gzBytes)
		if err != nil {
			return "", fmt.Errorf("gunzip %s: %w", in.Path, err)
		}
		var tb tempo.TraceBundle
		if err := json.Unmarshal(raw, &tb); err != nil {
			return "", fmt.Errorf("decode tempo bundle %s: %w", in.Path, err)
		}

		for _, rawTrace := range tb.Traces {
			var payload otlpTracePayload
			if err := json.Unmarshal(rawTrace, &payload); err != nil {
				continue
			}

			// First pass: map spanID -> service to infer caller->callee edges across parent spans.
			spanService := make(map[string]string)
			for _, b := range payload.Batches {
				resAttrs := attrsToMap(b.Resource.Attributes)
				svc := resolver.ResolveServiceAlias(resolver.FirstLabel(resAttrs, "service"))
				for _, ss := range b.ScopeSpans {
					for _, sp := range ss.Spans {
						if sp.SpanID != "" && svc != "" {
							spanService[sp.SpanID] = svc
						}
					}
				}
			}

			for _, b := range payload.Batches {
				resAttrs := attrsToMap(b.Resource.Attributes)
				svc := resolver.ResolveServiceAlias(resolver.FirstLabel(resAttrs, "service"))
				host := resolver.ResolveHostAlias(resolver.FirstLabel(resAttrs, "host"))

				for _, ss := range b.ScopeSpans {
					for _, sp := range ss.Spans {
						spAttrs := attrsToMap(sp.Attributes)
						peerSvc := resolver.ResolveServiceAlias(spAttrs["peer.service"])
						if peerSvc == "" && sp.ParentSpanID != "" {
							// If this is a SERVER span and parent belongs to another service, note caller->callee edge separately.
						}
						if deny.DropSpan(svc, peerSvc, sp.Name) {
							droppedLeakage++
							continue
						}

						merged := make(map[string]string, len(resAttrs)+len(spAttrs))
						for k, v := range resAttrs {
							merged[k] = v
						}
						for k, v := range spAttrs {
							merged[k] = v
						}
						canonAttrs, _ := config.CanonicalJSON(merged)

						startNs := parseNs(sp.StartTimeUnixNano)
						endNs := parseNs(sp.EndTimeUnixNano)
						startMs := startNs / 1_000_000
						endMs := endNs / 1_000_000
						durMs := float64(endNs-startNs) / 1_000_000.0
						if durMs < 0 {
							durMs = 0
						}

						var httpStatus int32
						if hs, ok := spAttrs["http.status_code"]; ok {
							if v, err := strconv.Atoi(hs); err == nil {
								httpStatus = int32(v)
							}
						}

						entityID := resolver.FormatEntityID("service", host, "", svc)
						rows = append(rows, SpanRow{
							TraceID:        sp.TraceID,
							SpanID:         sp.SpanID,
							ParentSpanID:   sp.ParentSpanID,
							RunID:          exp.RunID,
							ExperimentKey:  exp.String(),
							Service:        svc,
							PeerService:    peerSvc,
							Name:           sp.Name,
							Kind:           sp.Kind,
							StartTsMs:      startMs,
							EndTsMs:        endMs,
							DurationMs:     durMs,
							StatusCode:     sp.Status.Code,
							HTTPStatus:     httpStatus,
							EntityID:       entityID,
							AttributesJSON: string(canonAttrs),
							SchemaVersion:  SchemaVersion,
						})

						if resolver.rules.Spec.DeriveCallsFromSpans && sp.ParentSpanID != "" {
							if parentSvc, ok := spanService[sp.ParentSpanID]; ok && parentSvc != "" && parentSvc != svc {
								if !deny.DropEntity("service", parentSvc) && !deny.DropEntity("service", svc) {
									srcID := resolver.FormatEntityID("service", "", "", parentSvc)
									dstID := resolver.FormatEntityID("service", "", "", svc)
									callCounts[srcID+"|"+dstID]++
								}
							}
						}
					}
				}
			}
		}
	}

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].StartTsMs != rows[j].StartTsMs {
			return rows[i].StartTsMs < rows[j].StartTsMs
		}
		if rows[i].TraceID != rows[j].TraceID {
			return rows[i].TraceID < rows[j].TraceID
		}
		return rows[i].SpanID < rows[j].SpanID
	})

	outPath := fmt.Sprintf("%s/part-%s.parquet", outDir, taskID)
	ref, err := parquetio.WriteFile(ctx, store, outPath, rows)
	if err != nil {
		return "", err
	}
	outputs := []storage.ArtifactRef{ref}
	rowCounts := map[string]int64{
		"spans":           int64(len(rows)),
		"dropped_leakage": droppedLeakage,
	}

	if len(callCounts) > 0 {
		var edges []TopologyEdgeRow
		for key, wt := range callCounts {
			var src, dst string
			for idx := 0; idx < len(key); idx++ {
				if key[idx] == '|' {
					src = key[:idx]
					dst = key[idx+1:]
					break
				}
			}
			edges = append(edges, TopologyEdgeRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				SrcEntityID:   src,
				DstEntityID:   dst,
				Kind:          "calls",
				Weight:        wt,
				Evidence:      "spans",
				SchemaVersion: SchemaVersion,
			})
		}
		sort.Slice(edges, func(i, j int) bool {
			if edges[i].SrcEntityID != edges[j].SrcEntityID {
				return edges[i].SrcEntityID < edges[j].SrcEntityID
			}
			return edges[i].DstEntityID < edges[j].DstEntityID
		})
		edgePath := fmt.Sprintf("%s/calls-%s.parquet", storage.NormalizedDir("topology_edges", exp), taskID)
		edgeRef, err := parquetio.WriteFile(ctx, store, edgePath, edges)
		if err != nil {
			return "", err
		}
		outputs = append(outputs, edgeRef)
		rowCounts["span_call_edges"] = int64(len(edges))
	}

	if err := storage.WriteManifest(ctx, store, outDir, &storage.Manifest{
		TaskID:           taskID,
		Stage:            task.StageNormalize,
		Subtype:          task.SubtypeSpans,
		RunID:            exp.RunID,
		ExperimentKey:    exp.String(),
		Inputs:           sortedInputs,
		DefinitionHashes: defHashes,
		CodeVersion:      codeVersion,
		RowCounts:        rowCounts,
		Outputs:          outputs,
	}); err != nil {
		return "", err
	}
	return outDir, nil
}

func attrsToMap(attrs []otlpAttr) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, a := range attrs {
		if a.Value.StringValue != "" {
			out[a.Key] = a.Value.StringValue
		} else if a.Value.IntValue != nil {
			out[a.Key] = fmt.Sprintf("%v", a.Value.IntValue)
		}
	}
	return out
}

func parseNs(v any) int64 {
	switch x := v.(type) {
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	case float64:
		return int64(x)
	case int64:
		return x
	case json.Number:
		n, _ := x.Int64()
		return n
	default:
		return 0
	}
}
