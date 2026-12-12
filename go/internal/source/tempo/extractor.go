package tempo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

type SearchResponse struct {
	Traces []struct {
		TraceID string `json:"traceID"`
	} `json:"traces"`
}

type TraceBundle struct {
	Traces []json.RawMessage `json:"traces"`
}

// Extractor queries Tempo /api/search + /api/traces/<id> with deterministic hash sampling.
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
	traceDefIDs := make([]string, 0, len(bundle.Traces))
	for id := range bundle.Traces {
		traceDefIDs = append(traceDefIDs, id)
	}
	sort.Strings(traceDefIDs)

	var res source.ExtractResult
	startSec := req.WindowStart.UTC().Unix()
	endSec := req.WindowEnd.UTC().Unix()

	for _, tid := range traceDefIDs {
		def := bundle.Traces[tid]
		defKey := "TraceQueryDefinition/" + tid
		short8 := bundle.Short8[defKey]
		l0Dir := storage.RawTracesDir(req.ExpKey, tid, short8)

		if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
			res.ManifestDirs = append(res.ManifestDirs, l0Dir)
			continue
		}

		idSet := make(map[string]bool)
		for _, svc := range def.Spec.Services {
			q := fmt.Sprintf(`{ resource.service.name = "%s" }`, svc)
			u := fmt.Sprintf("%s/api/search?q=%s&start=%d&end=%d&limit=1000",
				e.BaseURL, url.QueryEscape(q), startSec, endSec)
			raw, err := e.HTTP.GetBytes(ctx, u)
			if err != nil {
				return res, fmt.Errorf("tempo search %s (%s): %w", tid, svc, err)
			}
			var sr SearchResponse
			if err := json.Unmarshal(raw, &sr); err != nil {
				return res, fmt.Errorf("decode tempo search: %w", err)
			}
			for _, tr := range sr.Traces {
				if tr.TraceID != "" {
					idSet[tr.TraceID] = true
				}
			}
		}

		sampled := SampleTraceIDsDeterministic(idSet, def.Spec.Sampling.MaxTraces)
		var tb TraceBundle
		tb.Traces = make([]json.RawMessage, 0, len(sampled))
		for _, traceID := range sampled {
			u := fmt.Sprintf("%s/api/traces/%s", e.BaseURL, url.PathEscape(traceID))
			rawTrace, err := e.HTTP.GetBytes(ctx, u)
			if err != nil {
				return res, fmt.Errorf("tempo trace %s: %w", traceID, err)
			}
			tb.Traces = append(tb.Traces, json.RawMessage(rawTrace))
		}

		bundleBytes, err := json.Marshal(tb)
		if err != nil {
			return res, err
		}
		gz, err := source.CompressGzip(bundleBytes)
		if err != nil {
			return res, err
		}
		outPath := l0Dir + "/part-000.json.gz"
		sha, err := store.WriteAtomic(ctx, outPath, gz)
		if err != nil {
			return res, err
		}
		outputs := []storage.ArtifactRef{{Path: outPath, SHA256: sha, SizeBytes: int64(len(gz))}}

		if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
			TaskID:           req.TaskID,
			Stage:            task.StageExtract,
			Subtype:          task.SubtypeTempo,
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

// SampleTraceIDsDeterministic sorts trace IDs by sha256(traceID) ascending and caps at maxTraces.
func SampleTraceIDsDeterministic(idSet map[string]bool, maxTraces int) []string {
	type hashedID struct {
		id   string
		hash string
	}
	items := make([]hashedID, 0, len(idSet))
	for id := range idSet {
		sum := sha256.Sum256([]byte(id))
		items = append(items, hashedID{id: id, hash: hex.EncodeToString(sum[:])})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].hash != items[j].hash {
			return items[i].hash < items[j].hash
		}
		return items[i].id < items[j].id
	})
	if maxTraces > 0 && len(items) > maxTraces {
		items = items[:maxTraces]
	}
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.id
	}
	return out
}
