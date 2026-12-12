package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// CanonicalJSON serializes v to compact UTF-8 JSON with sorted keys and HTML escaping disabled.
// This matches Python's json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=False).
func CanonicalJSON(v any) ([]byte, error) {
	// Round-trip through an untyped JSON tree when needed so struct fields also sort alphabetically.
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal intermediate json: %w", err)
	}
	var generic any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&generic); err != nil {
		return nil, fmt.Errorf("decode generic json: %w", err)
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(generic); err != nil {
		return nil, fmt.Errorf("encode canonical json: %w", err)
	}
	out := bytes.TrimSuffix(buf.Bytes(), []byte{'\n'})
	return out, nil
}

// HashCanonical returns the lowercase SHA-256 hex digest and its 8-char prefix of v's canonical JSON.
func HashCanonical(v any) (fullHex string, short8 string, err error) {
	b, err := CanonicalJSON(v)
	if err != nil {
		return "", "", err
	}
	sum := sha256.Sum256(b)
	fullHex = hex.EncodeToString(sum[:])
	return fullHex, fullHex[:8], nil
}
