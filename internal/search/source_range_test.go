package search

import (
	"strings"
	"testing"
)

func TestExactSourceDoesNotCertifyStitchedGap(t *testing.T) {
	chunks := []FileChunkView{
		{StartLine: 1, EndLine: 1, Body: "one\nunverified"},
		{StartLine: 3, EndLine: 3, Body: "three"},
	}
	req := FileContextRequest{StartLine: 1, EndLine: 3}
	legacy := buildFileContextItem("source.go", 3, req, chunks)
	if legacy.Error != "" || strings.Count(legacy.Content, "\n") != 2 {
		t.Fatalf("fixture must look like a complete range after legacy stitching: %+v", legacy)
	}

	// If the source blob is missing, never substitute the stitched range.
	req.ExactSource = true
	files := []FileContextItem{{Path: "source.go", Status: "indexed", sourceNeedsBlob: true}}
	fillExactSourceRanges(t.Context(), t.TempDir(), strings.Repeat("a", 40), []FileContextRequest{req}, files)
	if got := files[0]; got.Error == "" || got.StartLine != 0 || got.EndLine != 0 || got.Content != "" {
		t.Fatalf("unavailable source must be an error without coverage: %+v", got)
	}
}
