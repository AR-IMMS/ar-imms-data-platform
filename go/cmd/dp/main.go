package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "validate":
		err = runValidate(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "dp - AR-IMMS Data Platform CLI")
	fmt.Fprintln(os.Stderr, "Subcommands: validate")
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	defsDir := fs.String("definitions", "definitions", "path to definitions directory")
	schemasDir := fs.String("schemas", "schemas/definitions", "path to definition JSON schemas directory")
	asJSON := fs.Bool("json", false, "output bundle hashes as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	bundle, err := config.LoadBundle(*defsDir, *schemasDir)
	if err != nil {
		return err
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"bundle_hash": bundle.BundleHash,
			"hashes":      bundle.Hashes,
			"counts": map[string]int{
				"sources":     len(bundle.Sources),
				"metrics":     len(bundle.Metrics),
				"log_streams": len(bundle.LogStreams),
				"traces":      len(bundle.Traces),
				"topology":    len(bundle.Topology),
				"denylists":   len(bundle.Denylists),
				"features":    len(bundle.Features),
				"labels":      len(bundle.Labels),
				"eval_suites": len(bundle.EvalSuites),
			},
		})
	}

	fmt.Printf("definitions valid: bundle_hash=%s sources=%d metrics=%d logs=%d traces=%d\n",
		bundle.BundleHash[:12], len(bundle.Sources), len(bundle.Metrics), len(bundle.LogStreams), len(bundle.Traces))
	return nil
}
