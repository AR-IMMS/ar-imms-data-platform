package runner

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/planner"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/watch"
)

// LocalSummary reports the results of RunLocal or ReplayLocal.
type LocalSummary struct {
	Experiments int
	TasksRun    int
	Manifests   []string
}

type localQueuePublisher struct {
	tasks []task.Envelope
}

func (q *localQueuePublisher) PublishTask(_ context.Context, env task.Envelope) error {
	q.tasks = append(q.tasks, env)
	return nil
}

func (q *localQueuePublisher) PublishEvent(_ context.Context, _ task.EventEnvelope) error {
	return nil
}

// RunLocal executes the full Go L0 extract -> L1 normalize pipeline in-process (zero NATS required)
// using the exact same Dispatcher handlers and planner task/ID logic.
func RunLocal(ctx context.Context, disp *Dispatcher, fixtureDir string) (LocalSummary, error) {
	chaosRunDir := filepath.Join(fixtureDir, "chaos")
	parentRuns := filepath.Dir(chaosRunDir)
	w := watch.NewWatcher(parentRuns, 0, 36500)
	scan, err := w.Scan(ctx)
	if err != nil {
		return LocalSummary{}, fmt.Errorf("scan fixture %s: %w", fixtureDir, err)
	}

	var summary LocalSummary
	for _, ev := range scan.Ready {
		if filepath.Clean(ev.RunDir) != filepath.Clean(chaosRunDir) {
			continue
		}
		summary.Experiments++
		ev.SourceMode = "replay"
		ev.FixtureDir = fixtureDir
		ev.SettleAfter = time.Time{}

		subtypes := []string{
			task.SubtypeChaos,
			task.SubtypePrometheus,
			task.SubtypeLoki,
			task.SubtypeTempo,
		}
		for _, sub := range subtypes {
			params := map[string]any{
				"run_dir":      ev.RunDir,
				"fixture_dir":  fixtureDir,
				"source_mode":  "replay",
				"window_start": ev.WindowStart.UTC().Format(time.RFC3339Nano),
				"window_end":   ev.WindowEnd.UTC().Format(time.RFC3339Nano),
				"exp_key":      ev.ExperimentKey,
			}
			extHashes := planner.DefinitionHashesForStage(disp.Bundle, task.StageExtract, sub)
			tid, err := task.ComputeTaskID(task.StageExtract, sub, nil, extHashes, disp.CodeVersion, params)
			if err != nil {
				return summary, err
			}
			out, err := disp.HandleTask(ctx, task.Envelope{
				TaskID:           tid,
				Stage:            task.StageExtract,
				Subtype:          sub,
				RunID:            ev.RunID,
				ExperimentKey:    ev.ExperimentKey,
				DefinitionHashes: extHashes,
				CodeVersion:      disp.CodeVersion,
				Params:           params,
			})
			if err != nil {
				return summary, fmt.Errorf("extract %s (%s): %w", sub, ev.ExperimentKey, err)
			}
			summary.TasksRun++
			if out.ManifestDir != "" {
				summary.Manifests = append(summary.Manifests, out.ManifestDir)
			}

			normSub := planner.MapExtractToNormalizeSubtype(sub)
			inputs, _, err := collectAllL0ManifestInputs(ctx, disp.Store, ev.ExperimentKey, sub)
			if err != nil {
				return summary, err
			}
			normHashes := planner.DefinitionHashesForStage(disp.Bundle, task.StageNormalize, normSub)
			normParams := map[string]any{"exp_key": ev.ExperimentKey}
			normTID, err := task.ComputeTaskID(task.StageNormalize, normSub, inputs, normHashes, disp.CodeVersion, normParams)
			if err != nil {
				return summary, err
			}
			normOut, err := disp.HandleTask(ctx, task.Envelope{
				TaskID:           normTID,
				Stage:            task.StageNormalize,
				Subtype:          normSub,
				RunID:            ev.RunID,
				ExperimentKey:    ev.ExperimentKey,
				Inputs:           inputs,
				DefinitionHashes: normHashes,
				CodeVersion:      disp.CodeVersion,
				Params:           normParams,
			})
			if err != nil {
				return summary, fmt.Errorf("normalize %s (%s): %w", normSub, ev.ExperimentKey, err)
			}
			summary.TasksRun++
			if normOut.ManifestDir != "" {
				summary.Manifests = append(summary.Manifests, normOut.ManifestDir)
			}
		}
	}
	return summary, nil
}

// ReplayLocal re-runs normalization directly from committed L0 manifests on Store without touching extractors.
func ReplayLocal(ctx context.Context, disp *Dispatcher, bundle *config.Bundle, opts planner.ReplayOptions) (LocalSummary, error) {
	q := &localQueuePublisher{}
	res, err := planner.Replay(ctx, disp.Store, bundle, q, opts)
	if err != nil {
		return LocalSummary{}, err
	}
	var summary LocalSummary
	seenExp := make(map[string]bool)
	for _, env := range res.Enqueued {
		seenExp[env.ExperimentKey] = true
		out, err := disp.HandleTask(ctx, env)
		if err != nil {
			return summary, fmt.Errorf("replay %s.%s (%s): %w", env.Stage, env.Subtype, env.ExperimentKey, err)
		}
		summary.TasksRun++
		if out.ManifestDir != "" {
			summary.Manifests = append(summary.Manifests, out.ManifestDir)
		}
	}
	summary.Experiments = len(seenExp)
	return summary, nil
}
