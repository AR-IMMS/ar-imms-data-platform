package loki

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// QueryRangeResponse models Loki /loki/api/v1/query_range JSON output.
type QueryRangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string       `json:"resultType"`
		Result     []StreamItem `json:"result"`
	} `json:"data"`
}

type StreamItem struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"` // [ts_ns_string, log_line]
}

// Extractor queries Loki /loki/api/v1/query_range with forward pagination and boundary dedup.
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
	pageLimit := 5000
	if srcDef, ok := bundle.Sources["loki"]; ok && srcDef.Spec.PageLimit > 0 {
		pageLimit = srcDef.Spec.PageLimit
	}

	logIDs := make([]string, 0, len(bundle.LogStreams))
	for id := range bundle.LogStreams {
		logIDs = append(logIDs, id)
	}
	sort.Strings(logIDs)

	var res source.ExtractResult
	startNs := req.WindowStart.UTC().UnixNano()
	endNs := req.WindowEnd.UTC().UnixNano()

	for _, lid := range logIDs {
		def := bundle.LogStreams[lid]
		defKey := "LogStreamDefinition/" + lid
		short8 := bundle.Short8[defKey]
		l0Dir := storage.RawLogsDir(req.ExpKey, lid, short8)

		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		var outputs []storage.ArtifactRef
		curStart := startNs
		seenBoundary := make(map[string]bool)
		pageIdx := 0

		for curStart <= endNs {
			u := fmt.Sprintf("%s/loki/api/v1/query_range?query=%s&start=%d&end=%d&limit=%d&direction=forward",
				e.BaseURL, url.QueryEscape(def.Spec.Selector), curStart, endNs, pageLimit)
			raw, err := e.HTTP.GetBytes(ctx, u)
			if err != nil {
				return res, fmt.Errorf("loki %s page %d: %w", lid, pageIdx, err)
			}

			var parsed QueryRangeResponse
			if err := json.Unmarshal(raw, &parsed); err != nil {
				return res, fmt.Errorf("decode loki %s response: %w", lid, err)
			}

			totalCount := 0
			keptCount := 0
			var maxTs int64 = curStart
			nextBoundary := make(map[string]bool)

			for si := range parsed.Data.Result {
				stream := &parsed.Data.Result[si]
				filtered := stream.Values[:0]
				for _, pair := range stream.Values {
					if len(pair) < 2 {
						continue
					}
					totalCount++
					tsNs, perr := strconv.ParseInt(pair[0], 10, 64)
					if perr != nil {
						continue
					}
					dedupKey := pair[0] + "|" + pair[1]
					if seenBoundary[dedupKey] {
						continue
					}
					keptCount++
					filtered = append(filtered, pair)
					if tsNs > maxTs {
						maxTs = tsNs
						nextBoundary = map[string]bool{dedupKey: true}
					} else if tsNs == maxTs {
						nextBoundary[dedupKey] = true
					}
				}
				stream.Values = filtered
			}

			if keptCount > 0 || pageIdx == 0 {
				cleanJSON, err := json.Marshal(parsed)
				if err != nil {
					return res, err
				}
				gz, err := source.CompressGzip(cleanJSON)
				if err != nil {
					return res, err
				}
				outPath := fmt.Sprintf("%s/part-%04d-%d-%d.json.gz", l0Dir, pageIdx, curStart, maxTs)
				sha, err := store.WriteAtomic(ctx, outPath, gz)
				if err != nil {
					return res, err
				}
				outputs = append(outputs, storage.ArtifactRef{Path: outPath, SHA256: sha, SizeBytes: int64(len(gz))})
			}

			if totalCount < pageLimit || totalCount == 0 || (keptCount == 0 && maxTs <= curStart) {
				break
			}
			if maxTs <= curStart {
				curStart++
			} else {
				curStart = maxTs
			}
			seenBoundary = nextBoundary
			pageIdx++
		}

		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:           req.TaskID,
			Stage:            task.StageExtract,
			Subtype:          task.SubtypeLoki,
			RunID:            req.RunID,
			ExperimentKey:    req.ExpKey.String(),
			DefinitionHashes: map[string]string{defKey: bundle.Hashes[defKey]},
			CodeVersion:      req.CodeVersion,
			Outputs:          outputs,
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
