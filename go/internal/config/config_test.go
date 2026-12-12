package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadRepoDefinitions(t *testing.T) {
	defsDir := filepath.Join("..", "..", "..", "definitions")
	schemasDir := filepath.Join("..", "..", "..", "schemas", "definitions")

	b, err := LoadBundle(defsDir, schemasDir)
	if err != nil {
		t.Fatalf("LoadBundle failed: %v", err)
	}

	if len(b.Sources) < 5 {
		t.Fatalf("expected >= 5 sources, got %d", len(b.Sources))
	}
	if len(b.Metrics) < 15 {
		t.Fatalf("expected >= 15 metrics, got %d", len(b.Metrics))
	}
	if len(b.LogStreams) == 0 || len(b.Traces) == 0 || len(b.Denylists) == 0 || len(b.Features) == 0 || len(b.Labels) == 0 {
		t.Fatalf("missing expected definition kinds in bundle")
	}
	if b.BundleHash == "" {
		t.Fatalf("expected non-empty BundleHash")
	}

	// Reloading must yield the exact same BundleHash.
	b2, err := LoadBundle(defsDir, schemasDir)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	if b.BundleHash != b2.BundleHash {
		t.Fatalf("BundleHash not deterministic: %s != %s", b.BundleHash, b2.BundleHash)
	}
}

func TestCanonicalJSONKeyOrderAndNoHTMLEscape(t *testing.T) {
	m1 := map[string]any{
		"z": "a<b&c>d",
		"a": map[string]any{"k2": 2, "k1": 1},
	}
	m2 := map[string]any{
		"a": map[string]any{"k1": 1, "k2": 2},
		"z": "a<b&c>d",
	}

	c1, err := CanonicalJSON(m1)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := CanonicalJSON(m2)
	if err != nil {
		t.Fatal(err)
	}
	if string(c1) != string(c2) {
		t.Fatalf("canonical json differed: %s vs %s", c1, c2)
	}
	if !strings.Contains(string(c1), "a<b&c>d") {
		t.Fatalf("expected unescaped HTML characters, got %s", c1)
	}

	h1, _, _ := HashCanonical(m1)
	h2, _, _ := HashCanonical(m2)
	if h1 != h2 {
		t.Fatalf("hashes differed: %s != %s", h1, h2)
	}
}

func TestValidationRejectsBrokenDefinition(t *testing.T) {
	schemasDir := filepath.Join("..", "..", "..", "schemas", "definitions")
	tmpDefs := t.TempDir()

	// FeatureSet with causal: false must be rejected by both schema and semantic check.
	badYAML := `apiVersion: dp.ar-imms/v1
kind: FeatureSet
metadata:
  id: bad
  version: 1
spec:
  step: 15s
  causal: false
  inputs: {}
  transforms:
    - op: value
`
	if err := os.WriteFile(filepath.Join(tmpDefs, "bad.yaml"), []byte(badYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadBundle(tmpDefs, schemasDir); err == nil {
		t.Fatalf("expected validation error for causal: false")
	}
}
