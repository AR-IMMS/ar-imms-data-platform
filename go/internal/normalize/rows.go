package normalize

import (
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
)

const SchemaVersion = "1.0"

// MetricRow matches schemas/tables/metrics.json.
type MetricRow struct {
	TsMs             int64   `parquet:"ts_ms"`
	RunID            string  `parquet:"run_id"`
	ExperimentKey    string  `parquet:"experiment_key"`
	EntityID         string  `parquet:"entity_id"`
	EntityKind       string  `parquet:"entity_kind"`
	NodeID           string  `parquet:"node_id"`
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
	NodeID         string `parquet:"node_id"`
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

// GroundTruthRow matches schemas/tables/ground_truth.json.
type GroundTruthRow struct {
	RunID                 string `parquet:"run_id"`
	ExperimentKey         string `parquet:"experiment_key"`
	ScenarioID            string `parquet:"scenario_id"`
	Variant               string `parquet:"variant"`
	RepeatIndex           int32  `parquet:"repeat_index"`
	Mode                  string `parquet:"mode"`
	Seed                  int64  `parquet:"seed"`
	FaultType             string `parquet:"fault_type"`
	Status                string `parquet:"status"`
	RequestedAtMs         int64  `parquet:"requested_at_ms"`
	InjectedAtMs          int64  `parquet:"injected_at_ms"`
	EffectVerifiedAtMs    int64  `parquet:"effect_verified_at_ms"`
	RevertedAtMs          int64  `parquet:"reverted_at_ms"`
	BaselineStartMs       int64  `parquet:"baseline_start_ms"`
	BaselineEndMs         int64  `parquet:"baseline_end_ms"`
	FaultStartMs          int64  `parquet:"fault_start_ms"`
	FaultEndMs            int64  `parquet:"fault_end_ms"`
	RecoveryStartMs       int64  `parquet:"recovery_start_ms"`
	RecoveryEndMs         int64  `parquet:"recovery_end_ms"`
	RootCauseEntityID     string `parquet:"root_cause_entity_id"`
	AffectedEntityIDsJSON string `parquet:"affected_entity_ids_json"`
	ExpectedSymptomsJSON  string `parquet:"expected_symptoms_json"`
	RemediableByJSON      string `parquet:"remediable_by_json"`
	TargetHostsJSON       string `parquet:"target_hosts_json"`
	SchemaVersion         string `parquet:"schema_version"`
}

// FaultWindowRow matches schemas/tables/fault_windows.json.
type FaultWindowRow struct {
	RunID              string `parquet:"run_id"`
	ExperimentKey      string `parquet:"experiment_key"`
	FaultID            string `parquet:"fault_id"`
	FaultType          string `parquet:"fault_type"`
	TargetHostsJSON    string `parquet:"target_hosts_json"`
	RequestedAtMs      int64  `parquet:"requested_at_ms"`
	InjectedAtMs       int64  `parquet:"injected_at_ms"`
	EffectVerifiedAtMs int64  `parquet:"effect_verified_at_ms"`
	RevertedAtMs       int64  `parquet:"reverted_at_ms"`
	Status             string `parquet:"status"`
	SchemaVersion      string `parquet:"schema_version"`
}

// GTEntityRow matches schemas/tables/gt_entities.json.
type GTEntityRow struct {
	RunID         string `parquet:"run_id"`
	ExperimentKey string `parquet:"experiment_key"`
	Role          string `parquet:"role"`
	EntityID      string `parquet:"entity_id"`
	Kind          string `parquet:"kind"`
	Service       string `parquet:"service"`
	Host          string `parquet:"host"`
	Name          string `parquet:"name"`
	ContainerID   string `parquet:"container_id"`
	SchemaVersion string `parquet:"schema_version"`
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

// TopologyEntityRow matches schemas/tables/topology_entities.json.
type TopologyEntityRow struct {
	RunID         string `parquet:"run_id"`
	ExperimentKey string `parquet:"experiment_key"`
	EntityID      string `parquet:"entity_id"`
	Kind          string `parquet:"kind"`
	Host          string `parquet:"host"`
	Service       string `parquet:"service"`
	Container     string `parquet:"container"`
	OS            string `parquet:"os"`
	TagsJSON      string `parquet:"tags_json"`
	Source        string `parquet:"source"`
	SchemaVersion string `parquet:"schema_version"`
}

// TopologyEdgeRow matches schemas/tables/topology_edges.json.
type TopologyEdgeRow struct {
	RunID         string  `parquet:"run_id"`
	ExperimentKey string  `parquet:"experiment_key"`
	SrcEntityID   string  `parquet:"src_entity_id"`
	DstEntityID   string  `parquet:"dst_entity_id"`
	Kind          string  `parquet:"kind"`
	Weight        float64 `parquet:"weight"`
	Evidence      string  `parquet:"evidence"`
	SchemaVersion string  `parquet:"schema_version"`
}

// EntityResolver maps raw labels and inventory refs to canonical entity IDs using TopologyRules.
type EntityResolver struct {
	rules config.TopologyRules
}

func NewEntityResolver(bundle *config.Bundle) EntityResolver {
	var r config.TopologyRules
	if bundle != nil {
		if def, ok := bundle.Topology["default"]; ok {
			r = def
		} else {
			for _, v := range bundle.Topology {
				r = v
				break
			}
		}
	}
	return EntityResolver{rules: r}
}

func (er EntityResolver) ResolveHostAlias(h string) string {
	if h == "" {
		return ""
	}
	if er.rules.Spec.Aliases.Hosts != nil {
		if mapped, ok := er.rules.Spec.Aliases.Hosts[h]; ok && mapped != "" {
			return mapped
		}
	}
	return h
}

// ResolveContainerAlias maps compose/runtime container names to logical topology container names.
func (er EntityResolver) ResolveContainerAlias(c string) string {
	if c == "" {
		return ""
	}
	if er.rules.Spec.Aliases.Containers != nil {
		if mapped, ok := er.rules.Spec.Aliases.Containers[c]; ok && mapped != "" {
			return mapped
		}
	}
	return c
}

// WithHostAliases returns a copy of EntityResolver with extra host aliases merged in.
func (er EntityResolver) WithHostAliases(extra map[string]string) EntityResolver {
	if len(extra) == 0 {
		return er
	}
	merged := make(map[string]string, len(er.rules.Spec.Aliases.Hosts)+len(extra))
	for k, v := range er.rules.Spec.Aliases.Hosts {
		merged[k] = v
	}
	for k, v := range extra {
		if v != "" {
			merged[k] = v
		}
	}
	er.rules.Spec.Aliases.Hosts = merged
	return er
}

func (er EntityResolver) ResolveServiceAlias(s string) string {
	if s == "" {
		return ""
	}
	if er.rules.Spec.Aliases.Services != nil {
		if mapped, ok := er.rules.Spec.Aliases.Services[s]; ok && mapped != "" {
			return mapped
		}
	}
	return s
}

func (er EntityResolver) FirstLabel(labels map[string]string, role string) string {
	for _, k := range er.rules.Spec.LabelKeys[role] {
		if v := strings.TrimSpace(labels[k]); v != "" {
			return v
		}
	}
	return ""
}

func (er EntityResolver) FormatEntityID(kind, host, container, service string) string {
	host = er.ResolveHostAlias(host)
	container = er.ResolveContainerAlias(container)
	service = er.ResolveServiceAlias(service)
	if tmpl, ok := er.rules.Spec.EntityIDTemplates[kind]; ok && tmpl != "" {
		out := strings.NewReplacer("{host}", host, "{container}", container, "{service}", service).Replace(tmpl)
		return out
	}
	switch kind {
	case "host":
		return "host:" + host
	case "container":
		return "container:" + host + ":" + container
	case "service":
		return "service:" + service
	default:
		return kind + ":" + host + ":" + container + ":" + service
	}
}
