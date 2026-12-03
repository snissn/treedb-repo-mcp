package ingest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections/chunking"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest/extract"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
)

func TestProtectedBlocksPDFMathCodeAndOversizedTables(t *testing.T) {
	// 1. Display math \[...\] and $$...$$ and small pipe/HTML tables stay intact when <= chunkSize.
	doc := strings.Repeat("Introductory prose explaining the model setup. ", 6) + "\n\n" +
		"\\[\nE = mc^2 + \\sum_{i=1}^{n} \\alpha_i x_i\n\\]\n\n" +
		strings.Repeat("Middle explanation between equations and tables. ", 5) + "\n\n" +
		"$$\n\\int_0^\\infty e^{-x^2}\\,dx = \\frac{\\sqrt{\\pi}}{2}\n$$\n\n" +
		"| Metric | Value |\n| --- | ---: |\n| MRR@10 | 0.84 |\n| R@5 | 0.96 |\n\n" +
		"Trailing summary paragraph."

	cfg := chunking.Config{
		Strategy:              chunking.StrategyRecursive,
		SizeUnit:              chunking.SizeUnitRunes,
		Size:                  320,
		Overlap:               40,
		Separators:            chunking.MarkdownSeparators(),
		SeparatorPlacement:    chunking.SeparatorPlacementStart,
		SnapOverlapToBoundary: true,
	}
	chunks, err := splitFormattedChunks("paper.pdf", doc, "pdf", cfg)
	if err != nil {
		t.Fatalf("splitFormattedChunks pdf: %v", err)
	}
	if len(chunks) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(chunks))
	}
	foundBracketMath := false
	foundDollarMath := false
	foundPipeTable := false
	for _, ch := range chunks {
		if strings.Contains(ch.Text, `\[`) && strings.Contains(ch.Text, `\]`) {
			foundBracketMath = true
		}
		if strings.Contains(ch.Text, `$$`) && strings.Count(ch.Text, `$$`) == 2 {
			foundDollarMath = true
		}
		if strings.Contains(ch.Text, "| Metric | Value |") && strings.Contains(ch.Text, "| R@5 | 0.96 |") {
			foundPipeTable = true
		}
	}
	if !foundBracketMath || !foundDollarMath || !foundPipeTable {
		t.Fatalf("protected blocks were split: bracketMath=%v dollarMath=%v pipeTable=%v", foundBracketMath, foundDollarMath, foundPipeTable)
	}

	// 2. Oversized Markdown pipe table repeats header + separator row in every split chunk.
	var mdTbl strings.Builder
	mdTbl.WriteString("Before table.\n\n| Model | Latency | Score |\n| --- | --- | --- |\n")
	for i := 1; i <= 16; i++ {
		fmt.Fprintf(&mdTbl, "| model-%02d | %dms | 0.%02d |\n", i, i*10, 70+i)
	}
	mdTbl.WriteString("\nAfter table.")
	mdChunks, err := splitFormattedChunks("md_tbl.pdf", mdTbl.String(), "pdf", chunking.Config{
		Strategy:              chunking.StrategyRecursive,
		SizeUnit:              chunking.SizeUnitRunes,
		Size:                  260,
		Overlap:               30,
		Separators:            chunking.MarkdownSeparators(),
		SeparatorPlacement:    chunking.SeparatorPlacementStart,
		SnapOverlapToBoundary: true,
	})
	if err != nil {
		t.Fatalf("splitFormattedChunks oversized md table: %v", err)
	}
	tblChunks := 0
	for _, ch := range mdChunks {
		if strings.Contains(ch.Text, "| model-") {
			tblChunks++
			if !strings.Contains(ch.Text, "| Model | Latency | Score |\n| --- | --- | --- |") {
				t.Fatalf("split markdown table chunk missing repeated header:\n%s", ch.Text)
			}
		}
	}
	if tblChunks < 2 {
		t.Fatalf("expected oversized markdown table split into >=2 chunks, got %d", tblChunks)
	}

	// 3. Oversized HTML <table> repeats <thead> in every split chunk.
	var htmlTbl strings.Builder
	htmlTbl.WriteString("Intro.\n\n<table>\n<thead><tr><th>System</th><th>Throughput</th></tr></thead>\n<tbody>\n")
	for i := 1; i <= 14; i++ {
		fmt.Fprintf(&htmlTbl, "<tr><td>engine-%02d</td><td>%d ops/s</td></tr>\n", i, i*1000)
	}
	htmlTbl.WriteString("</tbody>\n</table>\n\nOutro.")
	htmlChunks, err := splitFormattedChunks("html_tbl.pdf", htmlTbl.String(), "pdf", chunking.Config{
		Strategy:              chunking.StrategyRecursive,
		SizeUnit:              chunking.SizeUnitRunes,
		Size:                  320,
		Overlap:               30,
		Separators:            chunking.MarkdownSeparators(),
		SeparatorPlacement:    chunking.SeparatorPlacementStart,
		SnapOverlapToBoundary: true,
	})
	if err != nil {
		t.Fatalf("splitFormattedChunks oversized html table: %v", err)
	}
	htmlTblChunks := 0
	for _, ch := range htmlChunks {
		if strings.Contains(ch.Text, "engine-") {
			htmlTblChunks++
			if !strings.Contains(ch.Text, "<thead><tr><th>System</th><th>Throughput</th></tr></thead>") {
				t.Fatalf("split html table chunk missing repeated thead:\n%s", ch.Text)
			}
			if !strings.Contains(ch.Text, "</table>") {
				t.Fatalf("split html table chunk missing closing </table>:\n%s", ch.Text)
			}
		}
	}
	if htmlTblChunks < 2 {
		t.Fatalf("expected oversized html table split into >=2 chunks, got %d", htmlTblChunks)
	}
}

func TestChunkExtractedPDFSmallToBigBreadcrumbsEmbedAndReferences(t *testing.T) {
	doc := &extract.ExtractedDoc{
		Title:            "TreeDB Storage Engine Paper",
		Author:           "Jane Doe",
		PageCount:        4,
		ExtractorVersion: "mock-v1",
		Outline: []extract.OutlineNode{
			{Title: "Introduction", Level: 1, Page: 1},
			{Title: "Benchmarks", Level: 1, Page: 2},
			{Title: "Latency Breakdown", Level: 2, Page: 3},
			{Title: "References", Level: 1, Page: 4},
		},
		Pages: []extract.ExtractedPage{
			{
				PageNum:   1,
				PageLabel: "i",
				Text: "# Introduction\n\nTreeDB combines copy-on-write B+trees with persistent value logs.\n\n" +
					"## Architecture Overview\n\nOuter leaves live in compressed value-log frames.",
			},
			{
				PageNum:   2,
				PageLabel: "2",
				Text: "# Benchmarks\n\n<table><thead><tr><th>Engine</th><th>QPS &amp; P99</th></tr></thead>" +
					"<tbody><tr><td><b>TreeDB</b></td><td>125000 / 1.2ms</td></tr>" +
					"<tr><td>Baseline</td><td>42000 / 8.5ms</td></tr></tbody></table>",
			},
			{
				PageNum:   3,
				PageLabel: "3",
				OCRUsed:   true,
				Text:      "### Latency Breakdown\n\n" + strings.Repeat("Detailed tail latency observation across workloads. ", 45),
			},
			{
				PageNum:   4,
				PageLabel: "4",
				Text:      "## 7. References\n\n[1] Bayer and McCreight, Organization of Large Ordered Indexes, 1972.\n[2] O'Neil et al., The LSM-Tree, 1996.",
			},
		},
	}

	cfg := config.Config{
		PDFChunkSizeRunes:    1500,
		PDFChunkOverlapRunes: 220,
	}
	res, err := ChunkExtractedPDF("papers/treedb.pdf", "papers/treedb.pdf", doc, cfg)
	if err != nil {
		t.Fatalf("ChunkExtractedPDF: %v", err)
	}
	if res == nil || len(res.Chunks) < 5 {
		t.Fatalf("expected >=5 chunks (hard heading splits + multi-chunk page 3), got %d", len(res.Chunks))
	}

	// Verify hard-breaking on # / ## headings: Introduction and Architecture Overview must be separate chunks even though both are tiny!
	var introChunk, archChunk, tableChunk, refChunk *PDFChunk
	page3Chunks := 0
	for i := range res.Chunks {
		ch := &res.Chunks[i]
		if strings.Contains(ch.Chunk.Text, "copy-on-write B+trees") {
			introChunk = ch
		}
		if strings.Contains(ch.Chunk.Text, "Outer leaves live") {
			archChunk = ch
		}
		if strings.Contains(ch.Chunk.Text, "<table>") {
			tableChunk = ch
		}
		if ch.StartPage == 3 {
			page3Chunks++
		}
		if strings.Contains(ch.Chunk.Text, "Bayer and McCreight") {
			refChunk = ch
		}
	}
	if introChunk == nil || archChunk == nil {
		t.Fatalf("missing intro or arch chunks")
	}
	if introChunk.Chunk.ID == archChunk.Chunk.ID {
		t.Fatalf("expected hard-break between # Introduction and ## Architecture Overview")
	}
	if introChunk.StartPage != 1 || introChunk.EndPage != 1 || introChunk.PageLabel != "i" {
		t.Fatalf("intro page provenance mismatch: start=%d end=%d label=%q", introChunk.StartPage, introChunk.EndPage, introChunk.PageLabel)
	}
	if archChunk.Heading != "Introduction > Architecture Overview" {
		t.Fatalf("arch breadcrumb = %q, want %q", archChunk.Heading, "Introduction > Architecture Overview")
	}

	// Verify HTML table is preserved cleanly in Body, flattened in EmbedText, with contextual header.
	if tableChunk == nil {
		t.Fatalf("missing table chunk")
	}
	if !strings.Contains(tableChunk.Chunk.Text, "<table>") {
		t.Fatalf("stored body must preserve HTML table, got: %s", tableChunk.Chunk.Text)
	}
	embedStr := string(tableChunk.EmbedText)
	if strings.Contains(embedStr, "<table>") || strings.Contains(embedStr, "<td>") {
		t.Fatalf("EmbedText must flatten HTML table tags, got: %s", embedStr)
	}
	for _, want := range []string{
		"TreeDB Storage Engine Paper | Jane Doe | Benchmarks | Pages p2",
		"Engine | QPS & P99",
		"TreeDB | 125000 / 1.2ms",
	} {
		if !strings.Contains(embedStr, want) {
			t.Fatalf("EmbedText missing %q\ngot:\n%s", want, embedStr)
		}
	}

	// Verify small-to-big sizing splits page 3 (>2200 runes) into >=2 chunks under 1500/220.
	if page3Chunks < 2 {
		t.Fatalf("expected page 3 (>2200 runes) split into >=2 chunks under 1500/220, got %d", page3Chunks)
	}

	// Verify References tagging.
	if refChunk == nil || !refChunk.IsReferences {
		t.Fatalf("expected references chunk tagged IsReferences=true, got %+v", refChunk)
	}
	if introChunk.IsReferences || tableChunk.IsReferences {
		t.Fatalf("non-reference chunks must have IsReferences=false")
	}

	// Verify DocOutlineRecord + PageChunkMap coverage and JSON round-trip via DecodeDocOutlineRecord.
	if len(res.Outline.Pages) != 4 {
		t.Fatalf("outline pages = %d, want 4", len(res.Outline.Pages))
	}
	for i, pm := range res.Outline.Pages {
		if pm.PageNum != i+1 || len(pm.ChunkIDs) == 0 {
			t.Fatalf("page %d PageChunkMap invalid: %+v", i+1, pm)
		}
	}
	if !res.Outline.Pages[2].OCRUsed {
		t.Fatalf("expected page 3 OCRUsed=true in PageChunkMap")
	}
	encoded, err := jsoncodec.Marshal(res.Outline)
	if err != nil {
		t.Fatalf("Marshal DocOutlineRecord: %v", err)
	}
	var decoded DocOutlineRecord
	if err := DecodeDocOutlineRecord(encoded, &decoded); err != nil {
		t.Fatalf("DecodeDocOutlineRecord: %v", err)
	}
	if decoded.DocTitle != "TreeDB Storage Engine Paper" || len(decoded.Outline) != 4 || len(decoded.Pages) != 4 || len(decoded.Pages[2].ChunkIDs) < 2 {
		t.Fatalf("DocOutlineRecord decode mismatch: %+v", decoded)
	}
}

func TestOversizedHTMLTableCaptionFooterUnicodeAndUnclosedGuard(t *testing.T) {
	// 1. Oversized HTML table with <caption>, <tfoot>, and Unicode runes whose
	// strings.ToLower changes byte length ('İ' U+0130 expands, 'K' U+212A shrinks).
	var tbl strings.Builder
	tbl.WriteString("Lead text with \u0130stanbul and 300\u212A.\n\n")
	tbl.WriteString("<TABLE>\n<caption>Table 1: \u0130stanbul Thermal Readings (300\u212A)</caption>\n")
	tbl.WriteString("<THEAD><tr><th>Sensor</th><th>Temp (\u212A)</th></tr></THEAD>\n<TBODY>\n")
	for i := 1; i <= 12; i++ {
		fmt.Fprintf(&tbl, "<TR><TD>\u0130-sensor-%02d</TD><TD>%d\u212A</TD></TR>\n", i, 290+i)
	}
	tbl.WriteString("</TBODY>\n<TFOOT><tr><td>Summary</td><td>Nominal</td></tr></TFOOT>\n</TABLE>\n\nAfter table.")

	chunks, err := splitFormattedChunks("unicode_tbl.pdf", tbl.String(), "pdf", chunking.Config{
		Strategy:              chunking.StrategyRecursive,
		SizeUnit:              chunking.SizeUnitRunes,
		Size:                  340,
		Overlap:               30,
		Separators:            chunking.MarkdownSeparators(),
		SeparatorPlacement:    chunking.SeparatorPlacementStart,
		SnapOverlapToBoundary: true,
	})
	if err != nil {
		t.Fatalf("splitFormattedChunks unicode html table: %v", err)
	}
	tblChunks := 0
	foundFooter := false
	for _, ch := range chunks {
		if strings.Contains(ch.Text, "\u0130-sensor-") {
			tblChunks++
			if !strings.Contains(ch.Text, "<caption>Table 1: \u0130stanbul Thermal Readings (300\u212A)</caption>") {
				t.Fatalf("split HTML table chunk missing preserved <caption>:\n%s", ch.Text)
			}
			if !strings.Contains(ch.Text, "<THEAD><tr><th>Sensor</th><th>Temp (\u212A)</th></tr></THEAD>") {
				t.Fatalf("split HTML table chunk missing repeated <THEAD>:\n%s", ch.Text)
			}
			if strings.Contains(ch.Text, "<TFOOT><tr><td>Summary</td><td>Nominal</td></tr></TFOOT>") {
				foundFooter = true
			}
		}
	}
	if tblChunks < 2 {
		t.Fatalf("expected >=2 split HTML table chunks, got %d", tblChunks)
	}
	if !foundFooter {
		t.Fatalf("expected preserved <TFOOT> in split HTML table chunks")
	}

	// FlattenHTMLTablesForEmbed must handle U+0130 'İ' and U+212A 'K' without byte-offset drift.
	flat := FlattenHTMLTablesForEmbed(tbl.String())
	if strings.Contains(strings.ToLower(flat), "<table") || strings.Contains(strings.ToLower(flat), "<td") {
		t.Fatalf("FlattenHTMLTablesForEmbed left raw table markup:\n%s", flat)
	}
	for _, want := range []string{
		"Lead text with \u0130stanbul and 300\u212A.",
		"Table 1: \u0130stanbul Thermal Readings (300\u212A)",
		"Sensor | Temp (\u212A)",
		"\u0130-sensor-01 | 291\u212A",
		"\u0130-sensor-12 | 302\u212A",
		"Summary | Nominal",
		"After table.",
	} {
		if !strings.Contains(flat, want) {
			t.Fatalf("FlattenHTMLTablesForEmbed missing %q\ngot:\n%s", want, flat)
		}
	}

	// 2. Markdown (.md) parity: HTML tables and pipe tables are NOT protected/split for lang="markdown".
	if blks := findProtectedBlocks(tbl.String(), "markdown"); len(blks) != 0 {
		t.Fatalf("expected 0 protected blocks for HTML table in markdown, got %+v", blks)
	}
	pipeDoc := "| A | B |\n| --- | --- |\n| 1 | 2 |\n"
	if blks := findProtectedBlocks(pipeDoc, "markdown"); len(blks) != 0 {
		t.Fatalf("expected 0 protected blocks for pipe table in markdown, got %+v", blks)
	}
	if blks := findProtectedBlocks(pipeDoc, "pdf"); len(blks) != 1 {
		t.Fatalf("expected 1 protected block for pipe table in pdf, got %+v", blks)
	}

	// 3. Unclosed <table> must NOT swallow subsequent headings or content to EOF.
	unclosed := "# First Section\n\n<table>\n<tr><td>orphan cell</td></tr>\n\n# Second Section\n\nImportant trailing text."
	if blks := findProtectedBlocks(unclosed, "pdf"); len(blks) != 0 {
		t.Fatalf("unclosed <table> must not create a protected block, got %+v", blks)
	}
	secs := splitPDFSectionsByHeading(unclosed)
	if len(secs) != 2 {
		t.Fatalf("unclosed <table> must not suppress heading splits, got %d sections", len(secs))
	}
}

func TestChunkExtractedPDFSkipsEmptyIntermediatePage(t *testing.T) {
	doc := &extract.ExtractedDoc{
		Title:            "Sparse Pages Doc",
		PageCount:        3,
		ExtractorVersion: "mock-v1",
		Pages: []extract.ExtractedPage{
			{PageNum: 1, PageLabel: "1", Text: "# Chapter One\n\n" + strings.Repeat("alpha content on page one. ", 10)},
			{PageNum: 2, PageLabel: "2", Text: ""},
			{PageNum: 3, PageLabel: "3", Text: "# Chapter Two\n\n" + strings.Repeat("omega content on page three. ", 10)},
		},
	}
	res, err := ChunkExtractedPDF("sparse.pdf", "sparse.pdf", doc, config.Config{
		PDFChunkSizeRunes:    400,
		PDFChunkOverlapRunes: 50,
	})
	if err != nil {
		t.Fatalf("ChunkExtractedPDF sparse: %v", err)
	}
	if len(res.Chunks) != 2 {
		t.Fatalf("expected 2 chunks (page 1 and page 3), got %d", len(res.Chunks))
	}
	if res.Chunks[0].StartPage != 1 || res.Chunks[0].EndPage != 1 {
		t.Fatalf("chunk 0 pages = [%d,%d], want [1,1]", res.Chunks[0].StartPage, res.Chunks[0].EndPage)
	}
	if res.Chunks[1].StartPage != 3 || res.Chunks[1].EndPage != 3 {
		t.Fatalf("chunk 1 pages = [%d,%d], want [3,3]", res.Chunks[1].StartPage, res.Chunks[1].EndPage)
	}
	if len(res.Outline.Pages) != 3 {
		t.Fatalf("expected 3 PageChunkMap entries, got %d", len(res.Outline.Pages))
	}
	if len(res.Outline.Pages[1].ChunkIDs) != 0 {
		t.Fatalf("empty page 2 must have 0 ChunkIDs, got %v", res.Outline.Pages[1].ChunkIDs)
	}
	if len(res.Outline.Pages[0].ChunkIDs) != 1 || len(res.Outline.Pages[2].ChunkIDs) != 1 {
		t.Fatalf("unexpected non-empty page chunk maps: p1=%v p3=%v", res.Outline.Pages[0].ChunkIDs, res.Outline.Pages[2].ChunkIDs)
	}
}
