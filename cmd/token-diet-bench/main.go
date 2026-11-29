package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

type TaskSpec struct {
	ID           string `json:"id"`
	Category     string `json:"category"` // symbol, code, phrase, overlay
	Description  string `json:"description"`
	Query        string `json:"query"`
	GrepPattern  string `json:"grep_pattern"`
	ExpectedPath string `json:"expected_path"`
	Ref          string `json:"ref,omitempty"`
	FetchContext bool   `json:"fetch_context,omitempty"`
}

type ArmResult struct {
	Bytes         int     `json:"bytes"`
	EstTokens     int     `json:"est_tokens"`
	LatencyMS     float64 `json:"latency_ms"`
	ToolCalls     int     `json:"tool_calls"`
	MatchedFiles  int     `json:"matched_files"`
	HitAt1        bool    `json:"hit_at_1"`
	HitAt5        bool    `json:"hit_at_5"`
	TopHitPath    string  `json:"top_hit_path,omitempty"`
	VerifiedSHA   string  `json:"verified_commit,omitempty"`
	OverlayFiles  int     `json:"overlay_files,omitempty"`
	DriftVerified bool    `json:"drift_verified"`
}

type TaskResult struct {
	Task                   TaskSpec  `json:"task"`
	ResolvedRef            string    `json:"resolved_ref"`
	BaselineGrepTopN       ArmResult `json:"baseline_grep_top_n"`
	BaselineGrepTop1       ArmResult `json:"baseline_grep_top_1"`
	TreatmentTreeDB        ArmResult `json:"treatment_treedb"`
	TokenReductionVsTopNX  float64   `json:"token_reduction_vs_top_n_x"`
	TokenReductionVsTop1X  float64   `json:"token_reduction_vs_top_1_x"`
	TokenSavingsPctVsTopN  float64   `json:"token_savings_pct_vs_top_n"`
	TokenSavingsPctVsTop1  float64   `json:"token_savings_pct_vs_top_1"`
}

type AggregateSummary struct {
	Tasks                    int     `json:"tasks"`
	BaselineTopNTotalBytes   int     `json:"baseline_top_n_total_bytes"`
	BaselineTopNTotalTokens  int     `json:"baseline_top_n_total_tokens"`
	BaselineTop1TotalBytes   int     `json:"baseline_top_1_total_bytes"`
	BaselineTop1TotalTokens  int     `json:"baseline_top_1_total_tokens"`
	TreatmentTotalBytes      int     `json:"treatment_total_bytes"`
	TreatmentTotalTokens     int     `json:"treatment_total_tokens"`
	OverallReductionVsTopNX  float64 `json:"overall_reduction_vs_top_n_x"`
	OverallReductionVsTop1X  float64 `json:"overall_reduction_vs_top_1_x"`
	OverallSavingsPctVsTopN  float64 `json:"overall_savings_pct_vs_top_n"`
	OverallSavingsPctVsTop1  float64 `json:"overall_savings_pct_vs_top_1"`
	BaselineHitAt1Count      int     `json:"baseline_hit_at_1_count"`
	BaselineHitAt5Count      int     `json:"baseline_hit_at_5_count"`
	TreatmentHitAt1Count     int     `json:"treatment_hit_at_1_count"`
	TreatmentHitAt5Count     int     `json:"treatment_hit_at_5_count"`
	BaselineP50MS            float64 `json:"baseline_p50_ms"`
	BaselineP95MS            float64 `json:"baseline_p95_ms"`
	BaselineTop1P50MS        float64 `json:"baseline_top_1_p50_ms"`
	BaselineTop1P95MS        float64 `json:"baseline_top_1_p95_ms"`
	TreatmentP50MS           float64 `json:"treatment_p50_ms"`
	TreatmentP95MS           float64 `json:"treatment_p95_ms"`
	DriftVerifiedCount       int     `json:"drift_verified_count"`
}

type BenchmarkReport struct {
	GeneratedAtUTC   string           `json:"generated_at_utc"`
	RepoCommit       string           `json:"repo_commit"`
	BaselineTopN     int              `json:"baseline_read_top_files"`
	ContextWindow    int              `json:"context_window_lines"`
	SyncDurationMS   float64          `json:"sync_duration_ms"`
	IndexedFiles     int              `json:"indexed_files"`
	IndexedChunks    int              `json:"indexed_chunks"`
	IndexedSymbols   int              `json:"indexed_symbols"`
	Summary          AggregateSummary `json:"summary"`
	Results          []TaskResult     `json:"results"`
}

func estimateTokens(byteCount int) int {
	if byteCount <= 0 {
		return 0
	}
	return int(math.Ceil(float64(byteCount) / 4.0))
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := int(math.Ceil((p/100.0)*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return round2(cp[idx])
}

func resolveGitRef(ctx context.Context, repoDir, ref string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", "-C", repoDir, "rev-parse", "--verify", ref+"^{commit}")
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("resolve git ref %q: %w", ref, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func runBaselineGrep(
	ctx context.Context,
	repoDir string,
	refSHA string,
	task TaskSpec,
	readTopFiles int,
) (topN ArmResult, top1 ArmResult, err error) {
	started := time.Now()
	args := []string{"-C", repoDir, "grep", "-n", "-I"}
	switch task.Category {
	case "phrase":
		args = append(args, "-F")
	case "code":
		args = append(args, "-E")
	}
	args = append(args, "--", task.GrepPattern, refSHA)

	cmd := exec.CommandContext(ctx, "git", args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	runErr := cmd.Run()
	if runErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) || exitErr.ExitCode() != 1 {
			return ArmResult{}, ArmResult{}, fmt.Errorf("git grep failed for %s: %w", task.ID, runErr)
		}
	}

	grepBytes := stdout.Len()
	prefix := refSHA + ":"
	seen := make(map[string]struct{})
	var orderedFiles []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		if line == "" {
			continue
		}
		rest := strings.TrimPrefix(line, prefix)
		colon := strings.IndexByte(rest, ':')
		if colon <= 0 {
			continue
		}
		p := filepath.ToSlash(rest[:colon])
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		orderedFiles = append(orderedFiles, p)
	}

	readFileBytes := func(relPath string) int {
		c := exec.CommandContext(ctx, "git", "-C", repoDir, "show", refSHA+":"+relPath)
		b, e := c.Output()
		if e != nil {
			return 0
		}
		return len(b)
	}

	var top1Bytes, topNBytes int
	top1Calls := 1
	topNCalls := 1
	top1ElapsedMS := round2(float64(time.Since(started).Microseconds()) / 1000.0)
	limit := readTopFiles
	if limit < 1 {
		limit = 1
	}
	for i := 0; i < len(orderedFiles) && i < limit; i++ {
		sz := readFileBytes(orderedFiles[i])
		topNBytes += sz
		topNCalls++
		if i == 0 {
			top1Bytes += sz
			top1Calls++
			top1ElapsedMS = round2(float64(time.Since(started).Microseconds()) / 1000.0)
		}
	}

	elapsedMS := round2(float64(time.Since(started).Microseconds()) / 1000.0)
	hit1 := len(orderedFiles) > 0 && orderedFiles[0] == task.ExpectedPath
	hit5 := false
	for i := 0; i < len(orderedFiles) && i < 5; i++ {
		if orderedFiles[i] == task.ExpectedPath {
			hit5 = true
			break
		}
	}
	topPath := ""
	if len(orderedFiles) > 0 {
		topPath = orderedFiles[0]
	}

	totalTopN := grepBytes + topNBytes
	totalTop1 := grepBytes + top1Bytes

	topN = ArmResult{
		Bytes:         totalTopN,
		EstTokens:     estimateTokens(totalTopN),
		LatencyMS:     elapsedMS,
		ToolCalls:     topNCalls,
		MatchedFiles:  len(orderedFiles),
		HitAt1:        hit1,
		HitAt5:        hit5,
		TopHitPath:    topPath,
		VerifiedSHA:   refSHA,
		DriftVerified: true,
	}
	top1 = ArmResult{
		Bytes:         totalTop1,
		EstTokens:     estimateTokens(totalTop1),
		LatencyMS:     top1ElapsedMS,
		ToolCalls:     top1Calls,
		MatchedFiles:  len(orderedFiles),
		HitAt1:        hit1,
		HitAt5:        hit5,
		TopHitPath:    topPath,
		VerifiedSHA:   refSHA,
		DriftVerified: true,
	}
	return topN, top1, nil
}

func runTreatmentTreeDB(
	ctx context.Context,
	eng *search.Engine,
	refSHA string,
	task TaskSpec,
	ctxWindowLines int,
) (ArmResult, error) {
	started := time.Now()
	toolCalls := 1
	totalBytes := 0
	var paths []string
	var topStartLine int
	var snap *search.SnapshotInfo

	switch task.Category {
	case "symbol", "overlay":
		symRes, err := eng.SearchSymbols(ctx, search.SymbolOptions{
			Name:     task.Query,
			Ref:      refSHA,
			DefsOnly: true,
			TopK:     5,
		})
		if err != nil {
			return ArmResult{}, fmt.Errorf("SearchSymbols(%s): %w", task.ID, err)
		}
		// If symbol lookup found no hits (e.g. var/const rather than func/type), fall back to commit-pinned passage search.
		if len(symRes.Hits) == 0 {
			codeRes, cErr := eng.SearchCode(ctx, search.CodeOptions{
				Query:           task.Query,
				Ref:             refSHA,
				ResponseMode:    "passage",
				MaxPassageRunes: 600,
				TopK:            5,
			})
			if cErr != nil {
				return ArmResult{}, fmt.Errorf("SearchCode fallback(%s): %w", task.ID, cErr)
			}
			raw, _ := json.Marshal(codeRes)
			totalBytes += len(raw)
			snap = codeRes.Snapshot
			for i, h := range codeRes.Hits {
				paths = append(paths, h.Path)
				if i == 0 {
					topStartLine = h.StartLine
				}
			}
		} else {
			raw, _ := json.Marshal(symRes)
			totalBytes += len(raw)
			snap = symRes.Snapshot
			for i, h := range symRes.Hits {
				paths = append(paths, h.Path)
				if i == 0 {
					topStartLine = h.StartLine
				}
			}
		}
	case "code":
		res, err := eng.SearchCode(ctx, search.CodeOptions{
			Query:           task.Query,
			Ref:             refSHA,
			ResponseMode:    "passage",
			MaxPassageRunes: 600,
			TopK:            5,
		})
		if err != nil {
			return ArmResult{}, fmt.Errorf("SearchCode(%s): %w", task.ID, err)
		}
		raw, _ := json.Marshal(res)
		totalBytes += len(raw)
		snap = res.Snapshot
		for i, h := range res.Hits {
			paths = append(paths, h.Path)
			if i == 0 {
				topStartLine = h.StartLine
			}
		}
	case "phrase":
		res, err := eng.PhraseSearch(ctx, search.PhraseOptions{
			Phrase:     task.Query,
			Ref:        refSHA,
			Collection: "repo",
			TopK:       5,
		})
		if err != nil {
			return ArmResult{}, fmt.Errorf("PhraseSearch(%s): %w", task.ID, err)
		}
		raw, _ := json.Marshal(res)
		totalBytes += len(raw)
		snap = res.Snapshot
		for i, h := range res.Hits {
			paths = append(paths, h.Path)
			if i == 0 {
				topStartLine = h.StartLine
			}
		}
	default:
		return ArmResult{}, fmt.Errorf("unsupported task category %q", task.Category)
	}

	// For symbol/overlay tasks, also perform a targeted commit-pinned GetFileContextAtRef
	// so Treatment delivers full inspectable source context just like Baseline's read_file.
	if task.FetchContext && len(paths) > 0 {
		startLine := topStartLine - 5
		if startLine < 1 {
			startLine = 1
		}
		endLine := startLine + ctxWindowLines
		fc, err := eng.GetFileContextAtRef(ctx, paths[0], refSHA, 0, startLine, endLine)
		if err != nil {
			return ArmResult{}, fmt.Errorf("GetFileContextAtRef(%s, %s): %w", task.ID, paths[0], err)
		}
		rawFC, _ := json.Marshal(fc)
		totalBytes += len(rawFC)
		toolCalls++
		if fc.Snapshot != nil {
			snap = fc.Snapshot
		}
	}

	elapsedMS := round2(float64(time.Since(started).Microseconds()) / 1000.0)
	hit1 := len(paths) > 0 && paths[0] == task.ExpectedPath
	hit5 := false
	for i := 0; i < len(paths) && i < 5; i++ {
		if paths[i] == task.ExpectedPath {
			hit5 = true
			break
		}
	}
	topPath := ""
	if len(paths) > 0 {
		topPath = paths[0]
	}

	verifiedSHA := ""
	overlayFiles := 0
	driftVerified := false
	if snap != nil {
		verifiedSHA = snap.VerifiedCommit
		overlayFiles = snap.OverlayFiles
		driftVerified = (snap.VerifiedCommit == refSHA && snap.Drift != nil && !*snap.Drift)
	}

	return ArmResult{
		Bytes:         totalBytes,
		EstTokens:     estimateTokens(totalBytes),
		LatencyMS:     elapsedMS,
		ToolCalls:     toolCalls,
		MatchedFiles:  len(paths),
		HitAt1:        hit1,
		HitAt5:        hit5,
		TopHitPath:    topPath,
		VerifiedSHA:   verifiedSHA,
		OverlayFiles:  overlayFiles,
		DriftVerified: driftVerified,
	}, nil
}

func runBenchmark(
	ctx context.Context,
	repoDir string,
	tasks []TaskSpec,
	defaultRef string,
	readTopFiles int,
	ctxWindowLines int,
) (BenchmarkReport, error) {
	headSHA, err := resolveGitRef(ctx, repoDir, defaultRef)
	if err != nil {
		return BenchmarkReport{}, err
	}

	tmpDir, err := os.MkdirTemp("", "treedb-token-diet-*")
	if err != nil {
		return BenchmarkReport{}, err
	}
	defer os.RemoveAll(tmpDir)

	// Materialize a clean detached worktree at headSHA so the TreeDB base snapshot
	// always satisfies the clean-working-tree invariant even when invoked from a dirty branch.
	wtDir := filepath.Join(tmpDir, "worktree")
	addWT := exec.CommandContext(ctx, "git", "-C", repoDir, "worktree", "add", "--detach", wtDir, headSHA)
	if out, wtErr := addWT.CombinedOutput(); wtErr != nil {
		return BenchmarkReport{}, fmt.Errorf("git worktree add --detach: %w (%s)", wtErr, strings.TrimSpace(string(out)))
	}
	defer func() {
		_ = exec.Command("git", "-C", repoDir, "worktree", "remove", "--force", wtDir).Run()
		_ = exec.Command("git", "-C", repoDir, "worktree", "prune").Run()
	}()

	dataDir := filepath.Join(tmpDir, "data")
	cfg, err := config.DefaultConfig(wtDir)
	if err != nil {
		return BenchmarkReport{}, err
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true
	cfg.DisableWatch = true

	st, err := store.Open(cfg, false)
	if err != nil {
		return BenchmarkReport{}, err
	}
	defer st.Close()

	syncStart := time.Now()
	syncStats, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{})
	if err != nil {
		return BenchmarkReport{}, fmt.Errorf("ingest.SyncRepo: %w", err)
	}
	syncMS := round2(float64(time.Since(syncStart).Microseconds()) / 1000.0)

	eng := search.NewEngine(st)

	var results []TaskResult
	var baseLatencies, baseTop1Latencies, treatLatencies []float64
	var agg AggregateSummary
	agg.Tasks = len(tasks)

	for _, task := range tasks {
		targetRef := headSHA
		if strings.TrimSpace(task.Ref) != "" {
			resolved, rErr := resolveGitRef(ctx, repoDir, task.Ref)
			if rErr != nil {
				return BenchmarkReport{}, fmt.Errorf("task %s ref %q: %w", task.ID, task.Ref, rErr)
			}
			targetRef = resolved
		}

		baseTopN, baseTop1, err := runBaselineGrep(ctx, repoDir, targetRef, task, readTopFiles)
		if err != nil {
			return BenchmarkReport{}, err
		}
		treat, err := runTreatmentTreeDB(ctx, eng, targetRef, task, ctxWindowLines)
		if err != nil {
			return BenchmarkReport{}, err
		}

		redTopN := 0.0
		savTopN := 0.0
		if treat.EstTokens > 0 && baseTopN.EstTokens > 0 {
			redTopN = round2(float64(baseTopN.EstTokens) / float64(treat.EstTokens))
			savTopN = round2(100.0 * (1.0 - float64(treat.EstTokens)/float64(baseTopN.EstTokens)))
		}
		redTop1 := 0.0
		savTop1 := 0.0
		if treat.EstTokens > 0 && baseTop1.EstTokens > 0 {
			redTop1 = round2(float64(baseTop1.EstTokens) / float64(treat.EstTokens))
			savTop1 = round2(100.0 * (1.0 - float64(treat.EstTokens)/float64(baseTop1.EstTokens)))
		}

		results = append(results, TaskResult{
			Task:                  task,
			ResolvedRef:           targetRef,
			BaselineGrepTopN:      baseTopN,
			BaselineGrepTop1:      baseTop1,
			TreatmentTreeDB:       treat,
			TokenReductionVsTopNX: redTopN,
			TokenReductionVsTop1X: redTop1,
			TokenSavingsPctVsTopN: savTopN,
			TokenSavingsPctVsTop1: savTop1,
		})

		agg.BaselineTopNTotalBytes += baseTopN.Bytes
		agg.BaselineTopNTotalTokens += baseTopN.EstTokens
		agg.BaselineTop1TotalBytes += baseTop1.Bytes
		agg.BaselineTop1TotalTokens += baseTop1.EstTokens
		agg.TreatmentTotalBytes += treat.Bytes
		agg.TreatmentTotalTokens += treat.EstTokens
		if baseTopN.HitAt1 {
			agg.BaselineHitAt1Count++
		}
		if baseTopN.HitAt5 {
			agg.BaselineHitAt5Count++
		}
		if treat.HitAt1 {
			agg.TreatmentHitAt1Count++
		}
		if treat.HitAt5 {
			agg.TreatmentHitAt5Count++
		}
		if treat.DriftVerified {
			agg.DriftVerifiedCount++
		}
		baseLatencies = append(baseLatencies, baseTopN.LatencyMS)
		baseTop1Latencies = append(baseTop1Latencies, baseTop1.LatencyMS)
		treatLatencies = append(treatLatencies, treat.LatencyMS)
	}

	if agg.TreatmentTotalTokens > 0 {
		agg.OverallReductionVsTopNX = round2(float64(agg.BaselineTopNTotalTokens) / float64(agg.TreatmentTotalTokens))
		agg.OverallSavingsPctVsTopN = round2(100.0 * (1.0 - float64(agg.TreatmentTotalTokens)/float64(agg.BaselineTopNTotalTokens)))
		agg.OverallReductionVsTop1X = round2(float64(agg.BaselineTop1TotalTokens) / float64(agg.TreatmentTotalTokens))
		agg.OverallSavingsPctVsTop1 = round2(100.0 * (1.0 - float64(agg.TreatmentTotalTokens)/float64(agg.BaselineTop1TotalTokens)))
	}
	agg.BaselineP50MS = percentile(baseLatencies, 50)
	agg.BaselineP95MS = percentile(baseLatencies, 95)
	agg.BaselineTop1P50MS = percentile(baseTop1Latencies, 50)
	agg.BaselineTop1P95MS = percentile(baseTop1Latencies, 95)
	agg.TreatmentP50MS = percentile(treatLatencies, 50)
	agg.TreatmentP95MS = percentile(treatLatencies, 95)

	return BenchmarkReport{
		GeneratedAtUTC: time.Now().UTC().Format(time.RFC3339),
		RepoCommit:     headSHA,
		BaselineTopN:   readTopFiles,
		ContextWindow:  ctxWindowLines,
		SyncDurationMS: syncMS,
		IndexedFiles:   syncStats.FilesIndexed,
		IndexedChunks:  syncStats.ChunksWritten,
		IndexedSymbols: syncStats.SymbolsWritten,
		Summary:        agg,
		Results:        results,
	}, nil
}

func renderMarkdown(rep BenchmarkReport) string {
	var b strings.Builder
	s := rep.Summary
	shortHead := rep.RepoCommit
	if len(shortHead) > 12 {
		shortHead = shortHead[:12]
	}

	fmt.Fprintf(&b, "# Agent Token-Diet A/B Benchmark (`git grep` + `read_file` vs. `treedb-repo-mcp`)\n\n")
	fmt.Fprintf(&b, "Controlled, deterministic retrieval benchmark measuring the **exact context-window payload** (UTF-8 bytes and estimated tokens at `ceil(bytes / 4)`), query latency, target localization (`hit@1` / `hit@5`), and commit-pinning verification (`drift == false`) across **%d real code-navigation, symbol-definition, exact-phrase, and historical commit-overlay tasks** on `snissn/treedb-repo-mcp` (`%s`).\n\n", s.Tasks, shortHead)

	fmt.Fprintf(&b, "## Headline Scorecard\n\n")
	fmt.Fprintf(&b, "| Metric | Baseline A: `git grep` + Top-%d `read_file` | Baseline B (Conservative): `git grep` + Top-1 `read_file` | Treatment: `treedb-repo-mcp` (Commit-Pinned) |\n", rep.BaselineTopN)
	fmt.Fprintf(&b, "| --- | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| **Total context payload (bytes)** | `%d` | `%d` | **`%d`** |\n", s.BaselineTopNTotalBytes, s.BaselineTop1TotalBytes, s.TreatmentTotalBytes)
	fmt.Fprintf(&b, "| **Total estimated tokens (`ceil(bytes/4)`)** | `%d` | `%d` | **`%d`** |\n", s.BaselineTopNTotalTokens, s.BaselineTop1TotalTokens, s.TreatmentTotalTokens)
	fmt.Fprintf(&b, "| **Token reduction (TreeDB vs. arm)** | **`%.2f×` (`-%.1f%%`)** | **`%.2f×` (`-%.1f%%`)** | `1.00×` |\n", s.OverallReductionVsTopNX, s.OverallSavingsPctVsTopN, s.OverallReductionVsTop1X, s.OverallSavingsPctVsTop1)
	fmt.Fprintf(&b, "| **Target localization (`hit@1` / `hit@5`)** | `%d/%d` / `%d/%d` | `%d/%d` / `%d/%d` | **`%d/%d` / `%d/%d`** |\n", s.BaselineHitAt1Count, s.Tasks, s.BaselineHitAt5Count, s.Tasks, s.BaselineHitAt1Count, s.Tasks, s.BaselineHitAt5Count, s.Tasks, s.TreatmentHitAt1Count, s.Tasks, s.TreatmentHitAt5Count, s.Tasks)
	fmt.Fprintf(&b, "| **Query latency (p50 / p95)** | `%.2f ms` / `%.2f ms` | `%.2f ms` / `%.2f ms` | **`%.2f ms` / `%.2f ms`** |\n", s.BaselineP50MS, s.BaselineP95MS, s.BaselineTop1P50MS, s.BaselineTop1P95MS, s.TreatmentP50MS, s.TreatmentP95MS)
	fmt.Fprintf(&b, "| **Commit-pinned `drift == false`** | `%d/%d` | `%d/%d` | **`%d/%d`** |\n\n", s.Tasks, s.Tasks, s.Tasks, s.Tasks, s.DriftVerifiedCount, s.Tasks)

	fmt.Fprintf(&b, "*One-time index build cost:* `%.1f ms` (`%d` files, `%d` chunks, `%d` AST symbols, pure lexical + AST, zero embeddings).\n\n", rep.SyncDurationMS, rep.IndexedFiles, rep.IndexedChunks, rep.IndexedSymbols)

	fmt.Fprintf(&b, "## Per-Task Breakdown\n\n")
	fmt.Fprintf(&b, "| Task | Category | Baseline Top-%d Tokens | Baseline Top-1 Tokens | TreeDB Tokens | Reduction (vs Top-%d / Top-1) | Baseline `hit@1` | TreeDB `hit@1` | TreeDB ms | Overlay Files |\n", rep.BaselineTopN, rep.BaselineTopN)
	fmt.Fprintf(&b, "| --- | --- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: |\n")
	for _, r := range rep.Results {
		bHit := "no"
		if r.BaselineGrepTopN.HitAt1 {
			bHit = "yes"
		}
		tHit := "no"
		if r.TreatmentTreeDB.HitAt1 {
			tHit = "yes"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%d` | `%d` | **`%d`** | `%.1f×` / `%.1f×` | %s | %s | `%.2f` | `%d` |\n",
			r.Task.ID,
			r.Task.Category,
			r.BaselineGrepTopN.EstTokens,
			r.BaselineGrepTop1.EstTokens,
			r.TreatmentTreeDB.EstTokens,
			r.TokenReductionVsTopNX,
			r.TokenReductionVsTop1X,
			bHit,
			tHit,
			r.TreatmentTreeDB.LatencyMS,
			r.TreatmentTreeDB.OverlayFiles,
		)
	}

	fmt.Fprintf(&b, "\n## Methodology & Transparency Notes\n\n")
	fmt.Fprintf(&b, "- **Deterministic tool-output measurement (not noisy LLM-loop guessing):** This benchmark measures the exact bytes returned by retrieval tools into an agent's context window for identical ground-truth tasks at the exact same pinned git commit. End-to-end LLM session token savings also depend on model planning behavior and follow-up turns.\n")
	fmt.Fprintf(&b, "- **Apples-to-apples context delivery:** For symbol and historical overlay tasks (`fetch_context: true`), the TreeDB arm counts **both** the `find_symbol` JSON response **and** a targeted commit-pinned `get_file_context` (`%d`-line window) call so both arms deliver inspectable source code.\n", rep.ContextWindow+1)
	fmt.Fprintf(&b, "- **Conservative baseline included:** Because some agents read only the first grep-matched file while others read 2–4 candidates, we report both Top-%d file reads and Top-1-only file reads.\n", rep.BaselineTopN)
	fmt.Fprintf(&b, "- **Token estimator:** `ceil(utf8_bytes / 4)` is used as a deterministic cross-model token estimator alongside exact raw UTF-8 byte counts in [`results.json`](results.json).\n\n")

	fmt.Fprintf(&b, "## Reproduce\n\n")
	fmt.Fprintf(&b, "```bash\n")
	fmt.Fprintf(&b, "go run ./cmd/token-diet-bench \\\n")
	fmt.Fprintf(&b, "  --repo . \\\n")
	fmt.Fprintf(&b, "  --tasks benchmarks/token-diet/tasks.json \\\n")
	fmt.Fprintf(&b, "  --out-json benchmarks/token-diet/results.json \\\n")
	fmt.Fprintf(&b, "  --out-md benchmarks/token-diet/README.md\n")
	fmt.Fprintf(&b, "```\n")
	return b.String()
}

func main() {
	repoDir := flag.String("repo", ".", "Path to local git repository")
	tasksPath := flag.String("tasks", "benchmarks/token-diet/tasks.json", "Path to task suite JSON")
	defaultRef := flag.String("ref", "HEAD", "Default git ref to pin tasks without an explicit ref")
	readTopFiles := flag.Int("read-top-files", 3, "Number of top grep-matched files read in full by Baseline A")
	ctxWindowLines := flag.Int("context-window-lines", 30, "Line window fetched by GetFileContextAtRef for fetch_context tasks")
	outJSON := flag.String("out-json", "", "Optional path to write machine-readable JSON report")
	outMD := flag.String("out-md", "", "Optional path to write Markdown scorecard")
	flag.Parse()

	rawTasks, err := os.ReadFile(*tasksPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read tasks %s: %v\n", *tasksPath, err)
		os.Exit(1)
	}
	var tasks []TaskSpec
	if err := json.Unmarshal(rawTasks, &tasks); err != nil {
		fmt.Fprintf(os.Stderr, "parse tasks %s: %v\n", *tasksPath, err)
		os.Exit(1)
	}
	if len(tasks) == 0 {
		fmt.Fprintln(os.Stderr, "task suite is empty")
		os.Exit(1)
	}

	absRepo, err := filepath.Abs(*repoDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "abs repo: %v\n", err)
		os.Exit(1)
	}

	ctx := context.Background()
	rep, err := runBenchmark(ctx, absRepo, tasks, *defaultRef, *readTopFiles, *ctxWindowLines)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	jsonBytes, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal report: %v\n", err)
		os.Exit(1)
	}
	jsonBytes = append(jsonBytes, '\n')

	if *outJSON != "" {
		if err := os.MkdirAll(filepath.Dir(*outJSON), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "mkdir json dir: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*outJSON, jsonBytes, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write json: %v\n", err)
			os.Exit(1)
		}
	}

	md := renderMarkdown(rep)
	if *outMD != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "mkdir md dir: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*outMD, []byte(md), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write md: %v\n", err)
			os.Exit(1)
		}
	}

	if *outJSON == "" && *outMD == "" {
		fmt.Print(md)
	} else {
		fmt.Printf("Token-diet benchmark complete (%d tasks): TreeDB=%d est. tokens vs Baseline Top-%d=%d (%.2fx) / Top-1=%d (%.2fx); hit@1=%d/%d; drift_verified=%d/%d\n",
			rep.Summary.Tasks,
			rep.Summary.TreatmentTotalTokens,
			rep.BaselineTopN,
			rep.Summary.BaselineTopNTotalTokens,
			rep.Summary.OverallReductionVsTopNX,
			rep.Summary.BaselineTop1TotalTokens,
			rep.Summary.OverallReductionVsTop1X,
			rep.Summary.TreatmentHitAt1Count,
			rep.Summary.Tasks,
			rep.Summary.DriftVerifiedCount,
			rep.Summary.Tasks,
		)
	}
}
