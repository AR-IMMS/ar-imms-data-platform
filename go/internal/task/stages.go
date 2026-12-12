package task

import (
	"fmt"
	"strings"
)

const (
	StageExtract   = "extract"
	StageNormalize = "normalize"
	StageAlign     = "align"
	StageEnrich    = "enrich"
	StageFeatures  = "features"
	StageLabels    = "labels"
	StageDataset   = "dataset"
	StageEvaluate  = "evaluate"
)

const (
	SubtypeChaos      = "chaos"
	SubtypePrometheus = "prometheus"
	SubtypeLoki       = "loki"
	SubtypeTempo      = "tempo"

	SubtypeMetrics = "metrics"
	SubtypeLogs    = "logs"
	SubtypeSpans   = "spans"
)

// SubjectFor returns the NATS JetStream subject for a task stage and optional subtype.
func SubjectFor(stage, subtype string) string {
	if subtype != "" {
		return fmt.Sprintf("dp.task.%s.%s", stage, subtype)
	}
	return fmt.Sprintf("dp.task.%s", stage)
}

// EventSubject returns the DP_EVENTS audit subject for a stage outcome.
func EventSubject(stage, subtype, outcome, runID string) string {
	s := stage
	if subtype != "" {
		s = stage + "." + subtype
	}
	safeRun := strings.NewReplacer(".", "_", " ", "_", "/", "_").Replace(runID)
	return fmt.Sprintf("dp.evt.%s.%s.%s", s, outcome, safeRun)
}

// RunReadySubject returns the DP_RUNS subject for an experiment ready signal.
func RunReadySubject(runID, expSanitized string) string {
	safeRun := strings.NewReplacer(".", "_", " ", "_", "/", "_").Replace(runID)
	safeExp := strings.NewReplacer(".", "_", " ", "_", "/", "_").Replace(expSanitized)
	return fmt.Sprintf("dp.runs.ready.%s.%s", safeRun, safeExp)
}

// DLQSubject returns the DP_DLQ subject for a failed task stage.
func DLQSubject(stage, subtype string) string {
	if subtype != "" {
		return fmt.Sprintf("dp.dlq.%s.%s", stage, subtype)
	}
	return fmt.Sprintf("dp.dlq.%s", stage)
}
