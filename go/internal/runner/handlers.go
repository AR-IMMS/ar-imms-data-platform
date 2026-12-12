package runner

import (
	"context"
	"fmt"
	"os"
	"path"
	"strings"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/normalize"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/chaos"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/loki"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/prometheus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/replay"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source/tempo"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// Dispatcher executes extract and normalize task envelopes identically for JetStream workers and run-local.
type Dispatcher struct {
	Store       storage.Store
	Bundle      *config.Bundle
	CodeVersion string

	// Optional overrides (used by tests or explicit CLI flags).
	PrometheusURL string
	LokiURL       string
	TempoURL      string

	ChaosExt  source.Extractor
	PromExt   source.Extractor
	LokiExt   source.Extractor
	TempoExt  source.Extractor
	ReplayMap map[string]source.Extractor
}

// NewDispatcher constructs a Dispatcher wired from bundle definitions and environment overrides.
func NewDispatcher(store storage.Store, bundle *config.Bundle, codeVersion string) *Dispatcher {
	if codeVersion == "" {
		codeVersion = "0.1.0-dev"
	}
	promURL := resolveEndpoint(bundle, "prometheus", "http://prometheus:9090")
	lokiURL := resolveEndpoint(bundle, "loki", "http://loki:3100")
	tempoURL := resolveEndpoint(bundle, "tempo", "http://tempo:3200")

	return &Dispatcher{
		Store:         store,
		Bundle:        bundle,
		CodeVersion:   codeVersion,
		PrometheusURL: promURL,
		LokiURL:       lokiURL,
		TempoURL:      tempoURL,
		ChaosExt:      chaos.NewExtractor(),
		PromExt:       prometheus.NewExtractor(promURL, bundle.Sources["prometheus"]),
		LokiExt:       loki.NewExtractor(lokiURL, bundle.Sources["loki"]),
		TempoExt:      tempo.NewExtractor(tempoURL, bundle.Sources["tempo"]),
		ReplayMap: map[string]source.Extractor{
			task.SubtypePrometheus: replay.NewExtractor(task.SubtypePrometheus),
			task.SubtypeLoki:       replay.NewExtractor(task.SubtypeLoki),
			task.SubtypeTempo:      replay.NewExtractor(task.SubtypeTempo),
		},
	}
}

func resolveEndpoint(b *config.Bundle, sourceID, fallback string) string {
	if b != nil {
		if src, ok := b.Sources[sourceID]; ok {
			if src.Spec.EndpointEnv != "" {
				if v := strings.TrimSpace(os.Getenv(src.Spec.EndpointEnv)); v != "" {
					return v
				}
			}
			if src.Spec.DefaultEndpoint != "" {
				return src.Spec.DefaultEndpoint
			}
		}
	}
	return fallback
}

// HandleTask dispatches a single extract or normalize Envelope.
func (d *Dispatcher) HandleTask(ctx context.Context, env task.Envelope) (bus.TaskOutcome, error) {
	exp, err := storage.ParseExperimentID(env.ExperimentKey)
	if err != nil {
		return bus.TaskOutcome{}, fmt.Errorf("%w: %v", bus.ErrPermanent, err)
	}

	switch env.Stage {
	case task.StageExtract:
		req, err := buildExtractRequest(env, exp, d.CodeVersion)
		if err != nil {
			return bus.TaskOutcome{}, fmt.Errorf("%w: %v", bus.ErrPermanent, err)
		}
		var ext source.Extractor
		srcMode, _ := env.Params["source_mode"].(string)
		if env.Subtype == task.SubtypeChaos {
			ext = d.ChaosExt
		} else if srcMode == "replay" {
			ext = d.ReplayMap[env.Subtype]
		} else {
			switch env.Subtype {
			case task.SubtypePrometheus:
				ext = d.PromExt
			case task.SubtypeLoki:
				ext = d.LokiExt
			case task.SubtypeTempo:
				ext = d.TempoExt
			}
		}
		if ext == nil {
			return bus.TaskOutcome{}, fmt.Errorf("%w: no extractor for %s.%s", bus.ErrPermanent, env.Stage, env.Subtype)
		}
		res, err := ext.Extract(ctx, d.Store, d.Bundle, req)
		if err != nil {
			return bus.TaskOutcome{}, err
		}
		return bus.TaskOutcome{ManifestDir: res.PrimaryDir}, nil

	case task.StageNormalize:
		inputs := env.Inputs
		if len(inputs) == 0 && env.Params != nil {
			if dir, ok := env.Params["l0_manifest"].(string); ok && dir != "" {
				m, merr := storage.ReadManifest(ctx, d.Store, dir)
				if merr != nil {
					return bus.TaskOutcome{}, merr
				}
				inputs = m.Outputs
			}
		}
		var outDir string
		switch env.Subtype {
		case task.SubtypeMetrics:
			outDir, err = normalize.NormalizeMetrics(ctx, d.Store, d.Bundle, env.TaskID, exp, inputs, env.DefinitionHashes, d.CodeVersion)
		case task.SubtypeLogs:
			outDir, err = normalize.NormalizeLogs(ctx, d.Store, d.Bundle, env.TaskID, exp, inputs, env.DefinitionHashes, d.CodeVersion)
		case task.SubtypeSpans:
			outDir, err = normalize.NormalizeSpans(ctx, d.Store, d.Bundle, env.TaskID, exp, inputs, env.DefinitionHashes, d.CodeVersion)
		case task.SubtypeChaos:
			outDir, err = normalize.NormalizeChaos(ctx, d.Store, d.Bundle, env.TaskID, exp, inputs, env.DefinitionHashes, d.CodeVersion)
		default:
			return bus.TaskOutcome{}, fmt.Errorf("%w: unknown normalize subtype %q", bus.ErrPermanent, env.Subtype)
		}
		if err != nil {
			return bus.TaskOutcome{}, err
		}
		return bus.TaskOutcome{ManifestDir: outDir}, nil

	default:
		return bus.TaskOutcome{}, fmt.Errorf("%w: stage %q is not handled by Go dispatcher", bus.ErrPermanent, env.Stage)
	}
}

func buildExtractRequest(env task.Envelope, exp storage.ExperimentKey, codeVer string) (source.ExtractRequest, error) {
	req := source.ExtractRequest{
		TaskID:      env.TaskID,
		RunID:       env.RunID,
		ExpKey:      exp,
		Step:        15 * time.Second,
		CodeVersion: codeVer,
	}
	if env.Params != nil {
		req.RunDir, _ = env.Params["run_dir"].(string)
		req.FixtureDir, _ = env.Params["fixture_dir"].(string)
		if s, ok := env.Params["window_start"].(string); ok && s != "" {
			t, err := time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return req, err
			}
			req.WindowStart = t
		}
		if s, ok := env.Params["window_end"].(string); ok && s != "" {
			t, err := time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return req, err
			}
			req.WindowEnd = t
		}
	}
	return req, nil
}

// collectAllL0ManifestInputs finds all outputs across committed L0 extract manifests for an experiment+subtype.
func collectAllL0ManifestInputs(ctx context.Context, store storage.Store, expKey, extractSub string) ([]storage.ArtifactRef, []string, error) {
	files, err := store.List(ctx, "raw")
	if err != nil {
		return nil, nil, err
	}
	var refs []storage.ArtifactRef
	var dirs []string
	for _, f := range files {
		if path.Base(f) != storage.ManifestFilename {
			continue
		}
		dir := path.Dir(f)
		m, err := storage.ReadManifest(ctx, store, dir)
		if err != nil || m.Stage != task.StageExtract || m.Subtype != extractSub {
			continue
		}
		if m.ExperimentKey == expKey || (extractSub == task.SubtypeChaos && strings.HasPrefix(expKey, m.RunID+"/")) {
			refs = append(refs, m.Outputs...)
			dirs = append(dirs, dir)
		}
	}
	return refs, dirs, nil
}
