# ADR-0003: CGO-Free Go Plane with `parquet-go` and Python DuckDB Analytics

- **Status:** Accepted
- **Date:** 2026-12-12

## Context
This platform targets single-host Windows workstations as well as Linux hosts/containers. DuckDB's Go driver requires CGO (MinGW/GCC on Windows), complicating builds and cross-compilation.

## Decision
Keep the Go binary (`cmd/dp`) strictly `CGO_ENABLED=0` by using `github.com/parquet-go/parquet-go` for L1 Parquet writing, and run DuckDB SQL analytics inside the Python worker plane (`arimms_dp`).

## Consequences
- `go build` and `go test -race` work out of the box on Windows and Linux with zero C toolchain dependencies.
- Clear responsibility split: Go handles concurrent extraction, JetStream control, atomic storage, and deterministic L1 Parquet writes; Python handles DuckDB time alignment, Drain3 enrichment, features, labels, and ML evaluation.
