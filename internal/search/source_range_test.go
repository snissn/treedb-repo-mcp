package search

import (
	"strings"
	"testing"
)

func TestContiguousFileContextRejectsStitchedGap(t *testing.T) {
	chunks := []FileChunkView{
		{StartLine: 1, EndLine: 1, Body: "one\nunverified"},
		{StartLine: 3, EndLine: 3, Body: "three"},
	}
	req := FileContextRequest{StartLine: 1, EndLine: 3}
	legacy := buildFileContextItem("source.go", 3, req, chunks)
	if legacy.Error != "" || legacy.StartLine != 1 || legacy.EndLine != 3 ||
		strings.Count(legacy.Content, "\n") != 2 {
		t.Fatalf("fixture must look like a complete range after legacy stitching: %+v", legacy)
	}
	req.RequireContiguous = true
	bounded := buildFileContextItem("source.go", 3, req, chunks)
	if !strings.Contains(bounded.Error, "contiguously") || bounded.StartLine != 0 ||
		bounded.EndLine != 0 || bounded.Content != "" {
		t.Fatalf("gap must be an error without source coverage: %+v", bounded)
	}
}
