package normalize

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
)

type compiledLabelMatcher struct {
	key    string
	op     string // =, !=, =~, !~
	exact  string
	regex  *regexp.Regexp
}

// Denylist evaluates config.LeakageDenylist rules during L0 -> L1 normalization.
type Denylist struct {
	metricMatchers []compiledLabelMatcher
	logServices    map[string]bool
	logBodyRegex   []*regexp.Regexp
	spanServices   map[string]bool
	spanNameRegex  []*regexp.Regexp
	excludeKinds   map[string]bool
	excludeNames   map[string]bool
}

var matcherExprRe = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)(=~|=|!~|!=)"(.*)"$`)

// CompileDenylist compiles all LeakageDenylist documents from bundle into a single evaluator.
func CompileDenylist(bundle *config.Bundle) (*Denylist, error) {
	d := &Denylist{
		logServices:  make(map[string]bool),
		spanServices: make(map[string]bool),
		excludeKinds: make(map[string]bool),
		excludeNames: make(map[string]bool),
	}
	if bundle == nil {
		return d, nil
	}
	for _, dl := range bundle.Denylists {
		for _, expr := range dl.Spec.Metrics.LabelMatchers {
			m := matcherExprRe.FindStringSubmatch(strings.TrimSpace(expr))
			if m == nil {
				return nil, fmt.Errorf("invalid metric label_matcher %q", expr)
			}
			cm := compiledLabelMatcher{key: m[1], op: m[2], exact: m[3]}
			if m[2] == "=~" || m[2] == "!~" {
				re, err := regexp.Compile("^(?:" + m[3] + ")$")
				if err != nil {
					return nil, fmt.Errorf("compile metric matcher %q: %w", expr, err)
				}
				cm.regex = re
			}
			d.metricMatchers = append(d.metricMatchers, cm)
		}
		for _, svc := range dl.Spec.Logs.Services {
			d.logServices[svc] = true
		}
		for _, pat := range dl.Spec.Logs.BodyRegex {
			re, err := regexp.Compile(pat)
			if err != nil {
				return nil, err
			}
			d.logBodyRegex = append(d.logBodyRegex, re)
		}
		for _, svc := range dl.Spec.Spans.Services {
			d.spanServices[svc] = true
		}
		for _, pat := range dl.Spec.Spans.NameRegex {
			re, err := regexp.Compile(pat)
			if err != nil {
				return nil, err
			}
			d.spanNameRegex = append(d.spanNameRegex, re)
		}
		for _, k := range dl.Spec.Entities.ExcludeKinds {
			d.excludeKinds[k] = true
		}
		for _, n := range dl.Spec.Entities.ExcludeNames {
			d.excludeNames[n] = true
		}
	}
	return d, nil
}

// DropMetric reports whether a Prometheus series should be filtered out from L1 metrics.
func (d *Denylist) DropMetric(labels map[string]string, entityKind, entityName string) bool {
	if d == nil {
		return false
	}
	if d.DropEntity(entityKind, entityName) {
		return true
	}
	for _, m := range d.metricMatchers {
		val, exists := labels[m.key]
		switch m.op {
		case "=":
			if exists && val == m.exact {
				return true
			}
		case "!=":
			if !exists || val != m.exact {
				return true
			}
		case "=~":
			if exists && m.regex.MatchString(val) {
				return true
			}
		case "!~":
			if !exists || !m.regex.MatchString(val) {
				return true
			}
		}
	}
	return false
}

// DropLog reports whether a log line should be filtered out from L1 logs.
func (d *Denylist) DropLog(service, body string) bool {
	if d == nil {
		return false
	}
	if d.logServices[service] || d.excludeNames[service] {
		return true
	}
	for _, re := range d.logBodyRegex {
		if re.MatchString(body) {
			return true
		}
	}
	return false
}

// DropSpan reports whether a span should be filtered out from L1 spans.
func (d *Denylist) DropSpan(service, peerService, name string) bool {
	if d == nil {
		return false
	}
	if d.spanServices[service] || d.excludeNames[service] || d.excludeNames[peerService] {
		return true
	}
	for _, re := range d.spanNameRegex {
		if re.MatchString(name) {
			return true
		}
	}
	return false
}

// DropEntity reports whether an entity kind or name is excluded by the denylist.
func (d *Denylist) DropEntity(kind, name string) bool {
	if d == nil {
		return false
	}
	return d.excludeKinds[kind] || d.excludeNames[name]
}
