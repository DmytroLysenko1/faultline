//go:build !race

package main

import (
	"bytes"
	"testing"

	"github.com/DmytroLysenko1/faultline/internal/domain/telemetry/telemetrytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/topologytest"
	"github.com/DmytroLysenko1/faultline/internal/domain/topology/traffic"
	faultlinev1 "github.com/DmytroLysenko1/faultline/internal/gen/proto/faultline/v1"
	"github.com/DmytroLysenko1/faultline/internal/interfaces/connectapi/graphmap"
)

const worstTimeout = "2m"

type countingWriter struct {
	written int
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.written += len(p)
	return len(p), nil
}

func largestGraph(t *testing.T) *faultlinev1.Graph {
	t.Helper()
	largest, err := graphmap.Graph(topologytest.WorstSnapshot(
		telemetrytest.WorstService, traffic.MaxServedNodes, traffic.MaxServedEdges))
	if err != nil {
		t.Fatalf("Graph: %v", err)
	}
	nodes, edges := len(largest.GetNodes()), len(largest.GetEdges())
	if nodes != traffic.MaxServedNodes || edges != traffic.MaxServedEdges {
		t.Fatalf("graph of %d nodes and %d edges, want %d and %d", nodes, edges, traffic.MaxServedNodes, traffic.MaxServedEdges)
	}
	return largest
}

func TestLargestAllowedGraphPassesTheClientLimit(t *testing.T) {
	server := serveGraph(t, fixed(largestGraph(t)))
	for _, format := range []string{formatJSON, formatDOT} {
		t.Run(format, func(t *testing.T) {
			var stdout countingWriter
			var stderr bytes.Buffer
			code := realMain(process{
				Args:   []string{commandGraph, commandExport, "-o", format, "--server", server, "--timeout", worstTimeout},
				Lookup: environment(nil),
				Stdout: &stdout,
				Stderr: &stderr,
			})
			t.Logf("-o %s wrote %.1f MiB", format, float64(stdout.written)/(1<<20))
			if code != exitOK || stdout.written != renderedSize(t, format) {
				t.Errorf("faultctl -o %s = %d after %d bytes, want 0; stderr: %s",
					format, code, stdout.written, stderr.String())
			}
		})
	}
}

func renderedSize(t *testing.T, format string) int {
	t.Helper()
	var local countingWriter
	if err := renderers()[format](&local, largestGraph(t)); err != nil {
		t.Fatalf("render locally: %v", err)
	}
	return local.written
}
