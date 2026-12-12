package planner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats.go/jetstream"
)

// Planner orchestrates per-experiment DAG fan-out and KV CAS fan-in over JetStream.
type Planner struct {
	js          jetstream.JetStream
	kv          jetstream.KeyValue
	store       storage.Store
	bundle      *config.Bundle
	pub         bus.TaskPublisher
	codeVersion string
}

// NewPlanner builds a stateless DAG planner backed by JetStream KV and Store.
func NewPlanner(js jetstream.JetStream, store storage.Store, bundle *config.Bundle, pub bus.TaskPublisher, codeVersion string) (*Planner, error) {
	kv, err := js.KeyValue(ctxBackground(), bus.BucketTaskState)
	if err != nil {
		return nil, fmt.Errorf("open kv %s: %w", bus.BucketTaskState, err)
	}
	if codeVersion == "" {
		codeVersion = "0.1.0-dev"
	}
	return &Planner{
		js:          js,
		kv:          kv,
		store:       store,
		bundle:      bundle,
		pub:         pub,
		codeVersion: codeVersion,
	}, nil
}

func ctxBackground() context.Context { return context.Background() }

// Run starts consuming DP_RUNS and DP_EVENTS until ctx is canceled.
func (p *Planner) Run(ctx context.Context) error {
	runsCons, err := p.js.Consumer(ctx, bus.StreamRuns, "planner-runs")
	if err != nil {
		return fmt.Errorf("planner-runs consumer: %w", err)
	}
	evtsCons, err := p.js.Consumer(ctx, bus.StreamEvents, "planner-evts")
	if err != nil {
		return fmt.Errorf("planner-evts consumer: %w", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(2)
	go func() {
		defer wg.Done()
		errCh <- p.consumeLoop(ctx, runsCons, p.handleRunMessage)
	}()
	go func() {
		defer wg.Done()
		errCh <- p.consumeLoop(ctx, evtsCons, p.handleEventMessage)
	}()

	<-ctx.Done()
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil && !errors.Is(e, context.Canceled) {
			return e
		}
	}
	return ctx.Err()
}

func (p *Planner) consumeLoop(ctx context.Context, cons jetstream.Consumer, fn func(context.Context, jetstream.Msg) error) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		batch, err := cons.Fetch(10, jetstream.FetchMaxWait(300*time.Millisecond))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		for msg := range batch.Messages() {
			if err := fn(ctx, msg); err != nil {
				_ = msg.NakWithDelay(100 * time.Millisecond)
			} else {
				_ = msg.Ack()
			}
		}
	}
}

func (p *Planner) handleRunMessage(ctx context.Context, msg jetstream.Msg) error {
	var ev task.RunReadyEvent
	if err := json.Unmarshal(msg.Data(), &ev); err != nil {
		_ = msg.Term()
		return nil
	}

	_, err := updateExperimentState(ctx, p.kv, ev.ExperimentKey, func(st *ExperimentState) bool {
		if st.RunID != "" {
			return false
		}
		st.RunID = ev.RunID
		st.WindowStart = ev.WindowStart
		st.WindowEnd = ev.WindowEnd
		return true
	})
	if err != nil {
		return err
	}

	return p.EnqueueExtractForRun(ctx, ev)
}

// EnqueueExtractForRun publishes the 4 parallel extract tasks for an experiment.
func (p *Planner) EnqueueExtractForRun(ctx context.Context, ev task.RunReadyEvent) error {
	subtypes := []string{
		task.SubtypeChaos,
		task.SubtypePrometheus,
		task.SubtypeLoki,
		task.SubtypeTempo,
	}
	for _, sub := range subtypes {
		params := map[string]any{
			"run_dir":      ev.RunDir,
			"window_start": ev.WindowStart.UTC().Format(time.RFC3339Nano),
			"window_end":   ev.WindowEnd.UTC().Format(time.RFC3339Nano),
			"exp_key":      ev.ExperimentKey,
		}
		if ev.SourceMode != "" {
			params["source_mode"] = ev.SourceMode
		}
		if ev.FixtureDir != "" {
			params["fixture_dir"] = ev.FixtureDir
		}
		defHashes := DefinitionHashesForStage(p.bundle, task.StageExtract, sub)
		tid, err := task.ComputeTaskID(task.StageExtract, sub, nil, defHashes, p.codeVersion, params)
		if err != nil {
			return err
		}
		var notBefore *time.Time
		if !ev.SettleAfter.IsZero() {
			nb := ev.SettleAfter.UTC()
			notBefore = &nb
		}
		env := task.Envelope{
			TaskID:           tid,
			Stage:            task.StageExtract,
			Subtype:          sub,
			RunID:            ev.RunID,
			ExperimentKey:    ev.ExperimentKey,
			Inputs:           []storage.ArtifactRef{},
			DefinitionHashes: defHashes,
			CodeVersion:      p.codeVersion,
			Params:           params,
			NotBefore:        notBefore,
			CreatedAt:        time.Now().UTC(),
		}
		if err := p.pub.PublishTask(ctx, env); err != nil {
			return err
		}
	}
	return nil
}

func (p *Planner) handleEventMessage(ctx context.Context, msg jetstream.Msg) error {
	var evt task.EventEnvelope
	if err := json.Unmarshal(msg.Data(), &evt); err != nil {
		_ = msg.Term()
		return nil
	}
	if evt.Outcome != "completed" || evt.ExperimentKey == "" {
		return nil
	}

	switch evt.Stage {
	case task.StageExtract:
		normSub := MapExtractToNormalizeSubtype(evt.Subtype)
		if normSub == "" || evt.ManifestDir == "" {
			return nil
		}
		m, err := storage.ReadManifest(ctx, p.store, evt.ManifestDir)
		if err != nil {
			return err
		}
		defHashes := DefinitionHashesForStage(p.bundle, task.StageNormalize, normSub)
		params := map[string]any{
			"exp_key": evt.ExperimentKey,
		}
		tid, err := task.ComputeTaskID(task.StageNormalize, normSub, m.Outputs, defHashes, p.codeVersion, params)
		if err != nil {
			return err
		}
		return p.pub.PublishTask(ctx, task.Envelope{
			TaskID:           tid,
			Stage:            task.StageNormalize,
			Subtype:          normSub,
			RunID:            evt.RunID,
			ExperimentKey:    evt.ExperimentKey,
			Inputs:           m.Outputs,
			DefinitionHashes: defHashes,
			CodeVersion:      p.codeVersion,
			Params:           params,
		})

	case task.StageNormalize:
		var enqueueLabels, enqueueAlign bool
		var snap *ExperimentState

		st, err := updateExperimentState(ctx, p.kv, evt.ExperimentKey, func(st *ExperimentState) bool {
			key := task.StageNormalize + "." + evt.Subtype
			changed := false
			if st.RunID == "" && evt.RunID != "" {
				st.RunID = evt.RunID
				changed = true
			}
			if !st.Completed[key] {
				st.Completed[key] = true
				changed = true
			}
			if evt.ManifestDir != "" && st.ManifestDirs[key] != evt.ManifestDir {
				st.ManifestDirs[key] = evt.ManifestDir
				changed = true
			}
			if evt.Subtype == task.SubtypeChaos && !st.LabelsEnqueued {
				st.LabelsEnqueued = true
				enqueueLabels = true
				changed = true
			}
			if allNormalizeDone(st) && !st.AlignEnqueued {
				st.AlignEnqueued = true
				enqueueAlign = true
				changed = true
			}
			return changed
		})
		if err != nil {
			return err
		}
		snap = st

		if enqueueLabels {
			if err := p.enqueueDownstream(ctx, task.StageLabels, snap, []string{"normalize.chaos"}); err != nil {
				return err
			}
		}
		if enqueueAlign {
			if err := p.enqueueDownstream(ctx, task.StageAlign, snap, []string{
				"normalize.chaos", "normalize.metrics", "normalize.logs", "normalize.spans",
			}); err != nil {
				return err
			}
		}

	case task.StageAlign:
		var enqueueEnrich bool
		st, err := updateExperimentState(ctx, p.kv, evt.ExperimentKey, func(st *ExperimentState) bool {
			changed := false
			if !st.Completed[task.StageAlign] {
				st.Completed[task.StageAlign] = true
				changed = true
			}
			if evt.ManifestDir != "" && st.ManifestDirs[task.StageAlign] != evt.ManifestDir {
				st.ManifestDirs[task.StageAlign] = evt.ManifestDir
				changed = true
			}
			if !st.EnrichEnqueued {
				st.EnrichEnqueued = true
				enqueueEnrich = true
				changed = true
			}
			return changed
		})
		if err != nil {
			return err
		}
		if enqueueEnrich {
			if err := p.enqueueDownstream(ctx, task.StageEnrich, st, []string{
				task.StageAlign, "normalize.logs", "normalize.chaos",
			}); err != nil {
				return err
			}
		}

	case task.StageEnrich:
		var enqueueFeatures bool
		st, err := updateExperimentState(ctx, p.kv, evt.ExperimentKey, func(st *ExperimentState) bool {
			changed := false
			if !st.Completed[task.StageEnrich] {
				st.Completed[task.StageEnrich] = true
				changed = true
			}
			if evt.ManifestDir != "" && st.ManifestDirs[task.StageEnrich] != evt.ManifestDir {
				st.ManifestDirs[task.StageEnrich] = evt.ManifestDir
				changed = true
			}
			if !st.FeaturesEnqueued {
				st.FeaturesEnqueued = true
				enqueueFeatures = true
				changed = true
			}
			return changed
		})
		if err != nil {
			return err
		}
		if enqueueFeatures {
			if err := p.enqueueDownstream(ctx, task.StageFeatures, st, []string{
				task.StageAlign, task.StageEnrich,
			}); err != nil {
				return err
			}
		}
	}

	return nil
}

func isGroundTruthTablePath(p string) bool {
	return strings.Contains(p, "table=ground_truth/") ||
		strings.Contains(p, "table=fault_windows/") ||
		strings.Contains(p, "table=gt_entities/") ||
		strings.Contains(p, "table=events/")
}

func (p *Planner) enqueueDownstream(ctx context.Context, stage string, st *ExperimentState, depKeys []string) error {
	var inputs []storage.ArtifactRef
	for _, k := range depKeys {
		dir := st.ManifestDirs[k]
		if dir == "" {
			continue
		}
		if m, err := storage.ReadManifest(ctx, p.store, dir); err == nil {
			for _, ref := range m.Outputs {
				// Anti-leakage boundary: align, enrich, and features never receive GT/event tables.
				if stage != task.StageLabels && isGroundTruthTablePath(ref.Path) {
					continue
				}
				inputs = append(inputs, ref)
			}
		}
	}
	defHashes := DefinitionHashesForStage(p.bundle, stage, "")
	params := map[string]any{"exp_key": st.ExperimentKey}
	if !st.WindowStart.IsZero() && !st.WindowEnd.IsZero() {
		params["window_start"] = st.WindowStart.UTC().Format(time.RFC3339Nano)
		params["window_end"] = st.WindowEnd.UTC().Format(time.RFC3339Nano)
	}
	tid, err := task.ComputeTaskID(stage, "", inputs, defHashes, p.codeVersion, params)
	if err != nil {
		return err
	}
	return p.pub.PublishTask(ctx, task.Envelope{
		TaskID:           tid,
		Stage:            stage,
		RunID:            st.RunID,
		ExperimentKey:    st.ExperimentKey,
		Inputs:           inputs,
		DefinitionHashes: defHashes,
		CodeVersion:      p.codeVersion,
		Params:           params,
	})
}

func allNormalizeDone(st *ExperimentState) bool {
	return st.Completed["normalize.chaos"] &&
		st.Completed["normalize.metrics"] &&
		st.Completed["normalize.logs"] &&
		st.Completed["normalize.spans"]
}

// MapExtractToNormalizeSubtype maps an extraction subtype to its normalization subtype.
func MapExtractToNormalizeSubtype(extractSub string) string {
	switch extractSub {
	case task.SubtypeChaos:
		return task.SubtypeChaos
	case task.SubtypePrometheus:
		return task.SubtypeMetrics
	case task.SubtypeLoki:
		return task.SubtypeLogs
	case task.SubtypeTempo:
		return task.SubtypeSpans
	default:
		return ""
	}
}

// DefinitionHashesForStage returns the subset of definition hashes relevant to a task stage.
func DefinitionHashesForStage(b *config.Bundle, stage, subtype string) map[string]string {
	out := map[string]string{"bundle": b.BundleHash}
	if b == nil {
		return out
	}
	for k, v := range b.Hashes {
		switch stage {
		case task.StageNormalize:
			if prefixMatch(k, "LeakageDenylist/", "TopologyRules/") {
				out[k] = v
			}
		case task.StageExtract:
			if prefixMatch(k, "SourceDefinition/", "MetricDefinition/", "LogStreamDefinition/", "TraceQueryDefinition/") {
				out[k] = v
			}
		case task.StageLabels:
			if prefixMatch(k, "LabelSet/", "TopologyRules/") {
				out[k] = v
			}
		case task.StageAlign, task.StageFeatures:
			if prefixMatch(k, "FeatureSet/", "TopologyRules/", "MetricDefinition/", "LogStreamDefinition/") {
				out[k] = v
			}
		default:
			out[k] = v
		}
	}
	_ = subtype
	return out
}

func prefixMatch(k string, prefixes ...string) bool {
	for _, p := range prefixes {
		if len(k) >= len(p) && k[:len(p)] == p {
			return true
		}
	}
	return false
}
