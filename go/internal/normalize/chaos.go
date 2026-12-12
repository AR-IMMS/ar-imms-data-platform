package normalize

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/parquetio"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/watch"
	"gopkg.in/yaml.v3"
)

type lifecycleEvent struct {
	At           time.Time `json:"at"`
	RunID        string    `json:"run_id"`
	ExperimentID string    `json:"experiment_id"`
	ScenarioID   string    `json:"scenario_id"`
	Variant      string    `json:"variant"`
	Event        string    `json:"event"`
	FaultID      string    `json:"fault_id"`
	FaultType    string    `json:"fault_type"`
	Detail       string    `json:"detail"`
}

type chaosInventory struct {
	Hosts []struct {
		Name      string         `yaml:"name"`
		Labels    map[string]any `yaml:"labels"`
		Telemetry struct {
			PrometheusHostLabel string `yaml:"prometheus_host_label"`
		} `yaml:"telemetry"`
	} `yaml:"hosts"`
	Containers []struct {
		Name   string         `yaml:"name"`
		Host   string         `yaml:"host"`
		Labels map[string]any `yaml:"labels"`
	} `yaml:"containers"`
	Services []struct {
		Name   string         `yaml:"name"`
		Host   string         `yaml:"host"`
		Labels map[string]any `yaml:"labels"`
	} `yaml:"services"`
}

// NormalizeChaos normalizes L0 chaos files into ground_truth, fault_windows, gt_entities, events,
// and inventory-derived topology_entities / topology_edges (with LeakageDenylist applied to topology).
func NormalizeChaos(
	ctx context.Context,
	store storage.Store,
	bundle *config.Bundle,
	taskID string,
	exp storage.ExperimentKey,
	inputs []storage.ArtifactRef,
	defHashes map[string]string,
	codeVersion string,
) (string, error) {
	outDir := storage.NormalizedDir("chaos", exp)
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

	var gtBytes, evBytes, invBytes []byte
	for _, in := range sortedInputs {
		base := path.Base(in.Path)
		b, err := store.Read(ctx, in.Path)
		if err != nil {
			return "", fmt.Errorf("read raw chaos %s: %w", in.Path, err)
		}
		switch base {
		case "ground-truth.jsonl":
			gtBytes = b
		case "events.jsonl":
			evBytes = b
		case "inventory.yaml":
			invBytes = b
		}
	}

	var inv chaosInventory
	var hasInv bool
	if len(invBytes) > 0 {
		if err := yaml.Unmarshal(invBytes, &inv); err == nil {
			hasInv = true
			invHosts := make(map[string]string, len(inv.Hosts))
			for _, h := range inv.Hosts {
				if h.Name != "" && h.Telemetry.PrometheusHostLabel != "" {
					invHosts[h.Name] = h.Telemetry.PrometheusHostLabel
				}
			}
			resolver = resolver.WithHostAliases(invHosts)
		}
	}

	var gtRows []GroundTruthRow
	var fwRows []FaultWindowRow
	var gteRows []GTEntityRow

	sc := bufio.NewScanner(bytes.NewReader(gtBytes))
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var rec watch.GroundTruthRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		parsedExp, err := storage.ParseExperimentID(rec.ExperimentID)
		if err != nil || parsedExp.String() != exp.String() {
			continue
		}

		rootID := ""
		if rec.RootCauseEntity != nil {
			rootID = entityRefToID(resolver, *rec.RootCauseEntity)
			gteRows = append(gteRows, GTEntityRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				Role:          "root_cause",
				EntityID:      rootID,
				Kind:          rec.RootCauseEntity.Kind,
				Service:       resolver.ResolveServiceAlias(rec.RootCauseEntity.Service),
				Host:          resolver.ResolveHostAlias(rec.RootCauseEntity.Host),
				Name:          rec.RootCauseEntity.Name,
				ContainerID:   rec.RootCauseEntity.ContainerID,
				SchemaVersion: SchemaVersion,
			})
		}

		affIDs := make([]string, 0, len(rec.AffectedEntities))
		for _, ae := range rec.AffectedEntities {
			id := entityRefToID(resolver, ae)
			affIDs = append(affIDs, id)
			gteRows = append(gteRows, GTEntityRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				Role:          "affected",
				EntityID:      id,
				Kind:          ae.Kind,
				Service:       resolver.ResolveServiceAlias(ae.Service),
				Host:          resolver.ResolveHostAlias(ae.Host),
				Name:          ae.Name,
				ContainerID:   ae.ContainerID,
				SchemaVersion: SchemaVersion,
			})
		}

		var bStart, bEnd, fStart, fEnd, rStart, rEnd int64
		if rec.Phases.Baseline != nil {
			bStart = rec.Phases.Baseline.Start.UTC().UnixMilli()
			bEnd = rec.Phases.Baseline.End.UTC().UnixMilli()
		}
		if rec.Phases.Fault != nil {
			fStart = rec.Phases.Fault.Start.UTC().UnixMilli()
			fEnd = rec.Phases.Fault.End.UTC().UnixMilli()
		}
		if rec.Phases.Recovery != nil {
			rStart = rec.Phases.Recovery.Start.UTC().UnixMilli()
			rEnd = rec.Phases.Recovery.End.UTC().UnixMilli()
		}

		resolvedHosts := make([]string, len(rec.TargetHosts))
		for i, h := range rec.TargetHosts {
			resolvedHosts[i] = resolver.ResolveHostAlias(h)
		}

		gtRows = append(gtRows, GroundTruthRow{
			RunID:                 exp.RunID,
			ExperimentKey:         exp.String(),
			ScenarioID:            rec.ScenarioID,
			Variant:               rec.Variant,
			RepeatIndex:           int32(rec.RepeatIndex),
			Mode:                  rec.Mode,
			Seed:                  rec.Seed,
			FaultType:             rec.FaultType,
			Status:                rec.Status,
			RequestedAtMs:         ptrMs(rec.RequestedAt),
			InjectedAtMs:          ptrMs(rec.InjectedAt),
			EffectVerifiedAtMs:    ptrMs(rec.EffectVerifiedAt),
			RevertedAtMs:          ptrMs(rec.RevertedAt),
			BaselineStartMs:       bStart,
			BaselineEndMs:         bEnd,
			FaultStartMs:          fStart,
			FaultEndMs:            fEnd,
			RecoveryStartMs:       rStart,
			RecoveryEndMs:         rEnd,
			RootCauseEntityID:     rootID,
			AffectedEntityIDsJSON: mustJSON(affIDs),
			ExpectedSymptomsJSON:  mustJSON(rec.ExpectedSymptoms),
			RemediableByJSON:      mustJSON(rec.RemediableBy),
			TargetHostsJSON:       mustJSON(resolvedHosts),
			SchemaVersion:         SchemaVersion,
		})

		for _, f := range rec.Faults {
			fHosts := make([]string, len(f.TargetHosts))
			for i, h := range f.TargetHosts {
				fHosts[i] = resolver.ResolveHostAlias(h)
			}
			fwRows = append(fwRows, FaultWindowRow{
				RunID:              exp.RunID,
				ExperimentKey:      exp.String(),
				FaultID:            f.FaultID,
				FaultType:          f.FaultType,
				TargetHostsJSON:    mustJSON(fHosts),
				RequestedAtMs:      ptrMs(f.RequestedAt),
				InjectedAtMs:       ptrMs(f.InjectedAt),
				EffectVerifiedAtMs: ptrMs(f.EffectVerifiedAt),
				RevertedAtMs:       ptrMs(f.RevertedAt),
				Status:             f.Status,
				SchemaVersion:      SchemaVersion,
			})
		}
	}

	var evRows []EventRow
	evScanner := bufio.NewScanner(bytes.NewReader(evBytes))
	for evScanner.Scan() {
		line := bytes.TrimSpace(evScanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var ev lifecycleEvent
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		if ev.ExperimentID != exp.String() {
			continue
		}
		evRows = append(evRows, EventRow{
			TsMs:          ev.At.UTC().UnixMilli(),
			RunID:         exp.RunID,
			ExperimentKey: exp.String(),
			ScenarioID:    ev.ScenarioID,
			Variant:       ev.Variant,
			Event:         ev.Event,
			FaultID:       ev.FaultID,
			FaultType:     ev.FaultType,
			Detail:        ev.Detail,
			SchemaVersion: SchemaVersion,
		})
	}

	var topoEntities []TopologyEntityRow
	var topoEdges []TopologyEdgeRow
	if hasInv {
		for _, h := range inv.Hosts {
			hostName := h.Telemetry.PrometheusHostLabel
			if hostName == "" {
				hostName = resolver.ResolveHostAlias(h.Name)
			}
			if deny.DropEntity("host", hostName) {
				continue
			}
			osStr, _ := h.Labels["os"].(string)
			tags := extractStringSlice(h.Labels["tags"])
			topoEntities = append(topoEntities, TopologyEntityRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				EntityID:      resolver.FormatEntityID("host", hostName, "", ""),
				Kind:          "host",
				Host:          hostName,
				OS:            osStr,
				TagsJSON:      mustJSON(tags),
				Source:        "inventory",
				SchemaVersion: SchemaVersion,
			})
		}
		for _, c := range inv.Containers {
			hostName := resolver.ResolveHostAlias(c.Host)
			if deny.DropEntity("container", c.Name) {
				continue
			}
			cid := resolver.FormatEntityID("container", hostName, c.Name, "")
			hid := resolver.FormatEntityID("host", hostName, "", "")
			tags := extractStringSlice(c.Labels["tags"])
			topoEntities = append(topoEntities, TopologyEntityRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				EntityID:      cid,
				Kind:          "container",
				Host:          hostName,
				Container:     c.Name,
				TagsJSON:      mustJSON(tags),
				Source:        "inventory",
				SchemaVersion: SchemaVersion,
			})
			topoEdges = append(topoEdges, TopologyEdgeRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				SrcEntityID:   cid,
				DstEntityID:   hid,
				Kind:          "runs_on",
				Weight:        1.0,
				Evidence:      "inventory",
				SchemaVersion: SchemaVersion,
			})
		}
		for _, s := range inv.Services {
			hostName := resolver.ResolveHostAlias(s.Host)
			if deny.DropEntity("service", s.Name) {
				continue
			}
			sid := resolver.FormatEntityID("service", hostName, "", s.Name)
			hid := resolver.FormatEntityID("host", hostName, "", "")
			topoEntities = append(topoEntities, TopologyEntityRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				EntityID:      sid,
				Kind:          "service",
				Host:          hostName,
				Service:       s.Name,
				TagsJSON:      "[]",
				Source:        "inventory",
				SchemaVersion: SchemaVersion,
			})
			topoEdges = append(topoEdges, TopologyEdgeRow{
				RunID:         exp.RunID,
				ExperimentKey: exp.String(),
				SrcEntityID:   sid,
				DstEntityID:   hid,
				Kind:          "runs_on",
				Weight:        1.0,
				Evidence:      "inventory",
				SchemaVersion: SchemaVersion,
			})
		}
	}

	sortChaosRows(gtRows, fwRows, gteRows, evRows, topoEntities, topoEdges)

	var outputs []storage.ArtifactRef
	appendRef := func(ref storage.ArtifactRef, err error) error {
		if err != nil {
			return err
		}
		outputs = append(outputs, ref)
		return nil
	}

	gtPath := storage.NormalizedDir("ground_truth", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, gtPath, gtRows)); err != nil {
		return "", err
	}
	fwPath := storage.NormalizedDir("fault_windows", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, fwPath, fwRows)); err != nil {
		return "", err
	}
	gtePath := storage.NormalizedDir("gt_entities", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, gtePath, gteRows)); err != nil {
		return "", err
	}
	evPath := storage.NormalizedDir("events", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, evPath, evRows)); err != nil {
		return "", err
	}
	tePath := storage.NormalizedDir("topology_entities", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, tePath, topoEntities)); err != nil {
		return "", err
	}
	tedPath := storage.NormalizedDir("topology_edges", exp) + "/part-" + taskID + ".parquet"
	if err := appendRef(parquetio.WriteFile(ctx, store, tedPath, topoEdges)); err != nil {
		return "", err
	}

	if err := storage.WriteManifest(ctx, store, outDir, &storage.Manifest{
		TaskID:           taskID,
		Stage:            task.StageNormalize,
		Subtype:          task.SubtypeChaos,
		RunID:            exp.RunID,
		ExperimentKey:    exp.String(),
		Inputs:           sortedInputs,
		DefinitionHashes: defHashes,
		CodeVersion:      codeVersion,
		RowCounts: map[string]int64{
			"ground_truth":      int64(len(gtRows)),
			"fault_windows":     int64(len(fwRows)),
			"gt_entities":       int64(len(gteRows)),
			"events":            int64(len(evRows)),
			"topology_entities": int64(len(topoEntities)),
			"topology_edges":    int64(len(topoEdges)),
		},
		Outputs: outputs,
	}); err != nil {
		return "", err
	}
	return outDir, nil
}

func entityRefToID(resolver EntityResolver, ref watch.EntityRef) string {
	name := ref.Name
	if name == "" {
		name = ref.Service
	}
	switch ref.Kind {
	case "host":
		return resolver.FormatEntityID("host", ref.Host, "", "")
	case "container":
		return resolver.FormatEntityID("container", ref.Host, name, ref.Service)
	default:
		svc := ref.Service
		if svc == "" {
			svc = name
		}
		return resolver.FormatEntityID(ref.Kind, ref.Host, name, svc)
	}
}

func ptrMs(t *time.Time) int64 {
	if t == nil || t.IsZero() {
		return 0
	}
	return t.UTC().UnixMilli()
}

func mustJSON(v any) string {
	if v == nil {
		return "[]"
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func extractStringSlice(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return []string{}
	}
	out := make([]string, 0, len(raw))
	for _, x := range raw {
		if s, ok := x.(string); ok {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func sortChaosRows(
	gt []GroundTruthRow,
	fw []FaultWindowRow,
	gte []GTEntityRow,
	ev []EventRow,
	te []TopologyEntityRow,
	ted []TopologyEdgeRow,
) {
	sort.Slice(gt, func(i, j int) bool { return gt[i].ExperimentKey < gt[j].ExperimentKey })
	sort.Slice(fw, func(i, j int) bool { return fw[i].FaultID < fw[j].FaultID })
	sort.Slice(gte, func(i, j int) bool {
		if gte[i].Role != gte[j].Role {
			return gte[i].Role < gte[j].Role
		}
		return gte[i].EntityID < gte[j].EntityID
	})
	sort.Slice(ev, func(i, j int) bool {
		if ev[i].TsMs != ev[j].TsMs {
			return ev[i].TsMs < ev[j].TsMs
		}
		return ev[i].Event < ev[j].Event
	})
	sort.Slice(te, func(i, j int) bool { return te[i].EntityID < te[j].EntityID })
	sort.Slice(ted, func(i, j int) bool {
		if ted[i].SrcEntityID != ted[j].SrcEntityID {
			return ted[i].SrcEntityID < ted[j].SrcEntityID
		}
		if ted[i].DstEntityID != ted[j].DstEntityID {
			return ted[i].DstEntityID < ted[j].DstEntityID
		}
		return ted[i].Kind < ted[j].Kind
	})
}
