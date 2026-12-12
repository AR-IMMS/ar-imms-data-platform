package normalize

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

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
						spanID := normalizeHexID(sp.SpanID, 8)
						if spanID != "" && svc != "" {
							spanService[spanID] = svc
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
						traceID := normalizeHexID(sp.TraceID, 16)
						spanID := normalizeHexID(sp.SpanID, 8)
						parentSpanID := normalizeHexID(sp.ParentSpanID, 8)

						spAttrs := attrsToMap(sp.Attributes)
						peerSvc := resolver.ResolveServiceAlias(spAttrs["peer.service"])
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
						statusStr := spAttrs["http.status_code"]
						if statusStr == "" {
							statusStr = spAttrs["http.response.status_code"]
						}
						if statusStr != "" {
							if v, err := strconv.Atoi(statusStr); err == nil {
								httpStatus = int32(v)
							}
						}

						entityID := resolver.FormatEntityID("service", host, "", svc)
						rows = append(rows, SpanRow{
							TraceID:        traceID,
							SpanID:         spanID,
							ParentSpanID:   parentSpanID,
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

						if resolver.rules.Spec.DeriveCallsFromSpans && parentSpanID != "" {
							if parentSvc, ok := spanService[parentSpanID]; ok && parentSvc != "" && parentSvc != svc {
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

// normalizeHexID converts OTLP/Tempo base64 trace/span IDs into canonical lowercase hex
// while preserving inputs that are already valid hex strings of expectedBytes*2 chars.
func normalizeHexID(raw string, expectedBytes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if len(trimmed) == expectedBytes*2 {
		if _, err := hex.DecodeString(trimmed); err == nil {
			return strings.ToLower(trimmed)
		}
	}
	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		decoded, err = base64.RawStdEncoding.DecodeString(trimmed)
	}
	if err == nil && len(decoded) == expectedBytes {
		return hex.EncodeToString(decoded)
	}
	return trimmed
}
