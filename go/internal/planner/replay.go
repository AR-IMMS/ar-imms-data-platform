package planner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"sort"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// ReplayOptions controls offline/bus replay from a stored layer without re-extracting upstream sources.
type ReplayOptions struct {
	FromStage   string
	RunID       string
	CodeVersion string
}

// ReplayResult summarizes tasks scheduled by Replay.
type ReplayResult struct {
	Enqueued []task.Envelope
}

// Replay scans committed L0 (or L1) manifests on Store and enqueues downstream tasks starting at FromStage.
// Replay from "normalize" performs zero upstream network calls and picks up current LeakageDenylist / TopologyRules hashes.
func Replay(ctx context.Context, store storage.Store, bundle *config.Bundle, pub bus.TaskPublisher, opts ReplayOptions) (ReplayResult, error) {
	if opts.FromStage == "" {
		opts.FromStage = task.StageNormalize
	}
	if opts.CodeVersion == "" {
		opts.CodeVersion = "0.1.0-dev"
	}

	switch opts.FromStage {
	case task.StageNormalize:
		return replayFromRaw(ctx, store, bundle, pub, opts)
	case task.StageAlign, task.StageFeatures, task.StageLabels:
		return replayDownstreamStage(ctx, store, bundle, pub, opts)
	default:
		return ReplayResult{}, fmt.Errorf("unsupported replay --from-stage %q (supported: normalize, align, features, labels)", opts.FromStage)
	}
}

func replayFromRaw(ctx context.Context, store storage.Store, bundle *config.Bundle, pub bus.TaskPublisher, opts ReplayOptions) (ReplayResult, error) {
	files, err := store.List(ctx, "raw")
	if err != nil {
		return ReplayResult{}, fmt.Errorf("list raw store: %w", err)
	}

	var manifestDirs []string
	for _, f := range files {
		if path.Base(f) == storage.ManifestFilename {
			manifestDirs = append(manifestDirs, path.Dir(f))
		}
	}
	sort.Strings(manifestDirs)

	// Group L0 extract manifests by (ExperimentKey, normalizeSubtype) so one normalize task covers all metric/log definitions of an experiment.
	type groupKey struct {
		expKey  string
		runID   string
		normSub string
	}
	groupedInputs := make(map[groupKey][]storage.ArtifactRef)
	groupedDirs := make(map[groupKey][]string)

	for _, dir := range manifestDirs {
		m, err := storage.ReadManifest(ctx, store, dir)
		if err != nil {
			continue
		}
		if m.Stage != task.StageExtract {
			continue
		}
		if opts.RunID != "" && m.RunID != opts.RunID {
			continue
		}
		normSub := MapExtractToNormalizeSubtype(m.Subtype)
		if normSub == "" {
			continue
		}
		if m.Subtype == task.SubtypeChaos {
			expKeys := chaosExperimentKeysFromL0(ctx, store, m)
			for _, ek := range expKeys {
				gk := groupKey{expKey: ek, runID: m.RunID, normSub: normSub}
				groupedInputs[gk] = append(groupedInputs[gk], m.Outputs...)
				groupedDirs[gk] = append(groupedDirs[gk], dir)
			}
			continue
		}
		gk := groupKey{expKey: m.ExperimentKey, runID: m.RunID, normSub: normSub}
		groupedInputs[gk] = append(groupedInputs[gk], m.Outputs...)
		groupedDirs[gk] = append(groupedDirs[gk], dir)
	}

	if len(groupedInputs) == 0 {
		return ReplayResult{}, fmt.Errorf("no committed L0 extract manifests found (run_id=%q)", opts.RunID)
	}

	keys := make([]groupKey, 0, len(groupedInputs))
	for k := range groupedInputs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].runID != keys[j].runID {
			return keys[i].runID < keys[j].runID
		}
		if keys[i].expKey != keys[j].expKey {
			return keys[i].expKey < keys[j].expKey
		}
		return keys[i].normSub < keys[j].normSub
	})

	var res ReplayResult
	for _, gk := range keys {
		inputs := groupedInputs[gk]
		sort.Slice(inputs, func(i, j int) bool { return inputs[i].Path < inputs[j].Path })

		defHashes := DefinitionHashesForStage(bundle, task.StageNormalize, gk.normSub)
		params := map[string]any{
			"exp_key": gk.expKey,
		}
		tid, err := task.ComputeTaskID(task.StageNormalize, gk.normSub, inputs, defHashes, opts.CodeVersion, params)
		if err != nil {
			return res, err
		}
		env := task.Envelope{
			TaskID:           tid,
			Stage:            task.StageNormalize,
			Subtype:          gk.normSub,
			RunID:            gk.runID,
			ExperimentKey:    gk.expKey,
			Inputs:           inputs,
			DefinitionHashes: defHashes,
			CodeVersion:      opts.CodeVersion,
			Params:           params,
		}
		if err := pub.PublishTask(ctx, env); err != nil {
			return res, err
		}
		res.Enqueued = append(res.Enqueued, env)
	}
	return res, nil
}

func chaosExperimentKeysFromL0(ctx context.Context, store storage.Store, m *storage.Manifest) []string {
	var gtPath string
	for _, out := range m.Outputs {
		if path.Base(out.Path) == "ground-truth.jsonl" {
			gtPath = out.Path
			break
		}
	}
	if gtPath == "" {
		if m.ExperimentKey != "" {
			return []string{m.ExperimentKey}
		}
		return nil
	}
	raw, err := store.Read(ctx, gtPath)
	if err != nil {
		if m.ExperimentKey != "" {
			return []string{m.ExperimentKey}
		}
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var rec struct {
			ExperimentID string `json:"experiment_id"`
		}
		if json.Unmarshal(line, &rec) != nil || rec.ExperimentID == "" {
			continue
		}
		exp, err := storage.ParseExperimentID(rec.ExperimentID)
		if err != nil {
			continue
		}
		k := exp.String()
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	if len(out) == 0 && m.ExperimentKey != "" {
		return []string{m.ExperimentKey}
	}
	return out
}

func replayDownstreamStage(ctx context.Context, store storage.Store, bundle *config.Bundle, pub bus.TaskPublisher, opts ReplayOptions) (ReplayResult, error) {
	files, err := store.List(ctx, "normalized")
	if err != nil {
		return ReplayResult{}, fmt.Errorf("list normalized store: %w", err)
	}
	expInputs := make(map[string][]storage.ArtifactRef)
	expRuns := make(map[string]string)

	for _, f := range files {
		if path.Base(f) != storage.ManifestFilename {
			continue
		}
		m, err := storage.ReadManifest(ctx, store, path.Dir(f))
		if err != nil {
			continue
		}
		if opts.RunID != "" && m.RunID != opts.RunID {
			continue
		}
		if opts.FromStage == task.StageLabels && m.Subtype != task.SubtypeChaos {
			continue
		}
		if m.ExperimentKey == "" {
			continue
		}
		expInputs[m.ExperimentKey] = append(expInputs[m.ExperimentKey], m.Outputs...)
		expRuns[m.ExperimentKey] = m.RunID
	}

	if len(expInputs) == 0 {
		return ReplayResult{}, fmt.Errorf("no committed L1 manifests found for replay --from-stage %s", opts.FromStage)
	}

	var exps []string
	for k := range expInputs {
		exps = append(exps, k)
	}
	sort.Strings(exps)

	var res ReplayResult
	for _, expKey := range exps {
		inputs := expInputs[expKey]
		sort.Slice(inputs, func(i, j int) bool { return inputs[i].Path < inputs[j].Path })
		defHashes := DefinitionHashesForStage(bundle, opts.FromStage, "")
		params := map[string]any{"exp_key": expKey, "replayed": true}
		tid, err := task.ComputeTaskID(opts.FromStage, "", inputs, defHashes, opts.CodeVersion, params)
		if err != nil {
			return res, err
		}
		env := task.Envelope{
			TaskID:           tid,
			Stage:            opts.FromStage,
			RunID:            expRuns[expKey],
			ExperimentKey:    expKey,
			Inputs:           inputs,
			DefinitionHashes: defHashes,
			CodeVersion:      opts.CodeVersion,
			Params:           params,
		}
		if err := pub.PublishTask(ctx, env); err != nil {
			return res, err
		}
		res.Enqueued = append(res.Enqueued, env)
	}
	return res, nil
}
