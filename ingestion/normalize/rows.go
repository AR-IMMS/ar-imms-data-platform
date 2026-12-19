package normalize

const SchemaVersion = "1.0"

// MetricRow matches schemas/tables/metrics.json.
type MetricRow struct {
	TsMs             int64   `parquet:"ts_ms"`
	RunID            string  `parquet:"run_id"`
	ExperimentKey    string  `parquet:"experiment_key"`
	EntityID         string  `parquet:"entity_id"`
	EntityKind       string  `parquet:"entity_kind"`
	Host             string  `parquet:"host"`
	Service          string  `parquet:"service"`
	Container        string  `parquet:"container"`
	MetricID         string  `parquet:"metric_id"`
	Value            float64 `parquet:"value"`
	SourceSeriesHash string  `parquet:"source_series_hash"`
	LabelsJSON       string  `parquet:"labels_json"`
	SchemaVersion    string  `parquet:"schema_version"`
}

// LogRow matches schemas/tables/logs.json.
type LogRow struct {
	TsMs           int64  `parquet:"ts_ms"`
	RunID          string `parquet:"run_id"`
	ExperimentKey  string `parquet:"experiment_key"`
	EntityID       string `parquet:"entity_id"`
	Service        string `parquet:"service"`
	Host           string `parquet:"host"`
	Severity       string `parquet:"severity"`
	Body           string `parquet:"body"`
	TraceID        string `parquet:"trace_id"`
	SpanID         string `parquet:"span_id"`
	AttributesJSON string `parquet:"attributes_json"`
	SchemaVersion  string `parquet:"schema_version"`
}

// SpanRow matches schemas/tables/spans.json.
type SpanRow struct {
	TraceID        string  `parquet:"trace_id"`
	SpanID         string  `parquet:"span_id"`
	ParentSpanID   string  `parquet:"parent_span_id"`
	RunID          string  `parquet:"run_id"`
	ExperimentKey  string  `parquet:"experiment_key"`
	Service        string  `parquet:"service"`
	PeerService    string  `parquet:"peer_service"`
	Name           string  `parquet:"name"`
	Kind           string  `parquet:"kind"`
	StartTsMs      int64   `parquet:"start_ts_ms"`
	EndTsMs        int64   `parquet:"end_ts_ms"`
	DurationMs     float64 `parquet:"duration_ms"`
	StatusCode     string  `parquet:"status_code"`
	HTTPStatus     int32   `parquet:"http_status"`
	EntityID       string  `parquet:"entity_id"`
	AttributesJSON string  `parquet:"attributes_json"`
	SchemaVersion  string  `parquet:"schema_version"`
}

// EventRow matches schemas/tables/events.json.
type EventRow struct {
	TsMs          int64  `parquet:"ts_ms"`
	RunID         string `parquet:"run_id"`
	ExperimentKey string `parquet:"experiment_key"`
	ScenarioID    string `parquet:"scenario_id"`
	Variant       string `parquet:"variant"`
	Event         string `parquet:"event"`
	FaultID       string `parquet:"fault_id"`
	FaultType     string `parquet:"fault_type"`
	Detail        string `parquet:"detail"`
	SchemaVersion string `parquet:"schema_version"`
}
