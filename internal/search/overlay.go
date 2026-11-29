package search

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/collections/chunking"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest/symbols"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

const (
	defaultMaxOverlayFiles = 500
	defaultOverlayCacheCap = 16
)

type overlayKey struct {
	repoDir     string
	baseSHA     string
	targetSHA   string
	chunkConfig string
}

type overlayChunk struct {
	ID           string
	Path         string
	Title        string
	Heading      string
	Ext          string
	Lang         string
	TopDir       string
	SubDir       string
	StartLine    int
	EndLine      int
	ChunkOrdinal int
	ChunkCount   int
	Body         string
	BodyTerms    map[string]int
	PathTerms    map[string]int
	TotalTerms   int
}

type overlayFile struct {
	Path       string
	Status     string // "indexed", "excluded", "deleted"
	SkipReason string
	Detail     string
	Ext        string
	Lang       string
	TopDir     string
	SubDir     string
	Chunks     []overlayChunk
	Symbols    []storedSymbolDoc
}

type commitOverlay struct {
	BaseSHA     string
	TargetSHA   string
	MaskedPaths map[string]struct{}
	Files       map[string]*overlayFile // keyed by slash-normalized repo-relative path
}

func (o *commitOverlay) isFastPath() bool {
	return o == nil || len(o.MaskedPaths) == 0
}

func (o *commitOverlay) stampSnapshot(snap *SnapshotInfo) *SnapshotInfo {
	if snap == nil {
		snap = &SnapshotInfo{}
	}
	if o == nil {
		return snap
	}
	drift := false
	snap.VerifiedCommit = o.TargetSHA
	snap.BaseCommit = o.BaseSHA
	snap.OverlayFiles = len(o.MaskedPaths)
	snap.Drift = &drift
	return snap
}

func (o *commitOverlay) enclosingSpan(path string, line int) (int, int, string, bool) {
	if o == nil || line <= 0 {
		return 0, 0, "", false
	}
	f, ok := o.Files[path]
	if !ok || f == nil || len(f.Symbols) == 0 {
		return 0, 0, "", false
	}
	bestIdx := -1
	bestSpan := int(1<<31 - 1)
	for i, s := range f.Symbols {
		if !s.IsDef || s.StartLine <= 0 || s.EndLine < s.StartLine {
			continue
		}
		if line < s.StartLine || line > s.EndLine {
			continue
		}
		span := s.EndLine - s.StartLine
		if bestIdx < 0 || span < bestSpan {
			bestIdx = i
			bestSpan = span
		}
	}
	if bestIdx < 0 {
		return 0, 0, "", false
	}
	s := f.Symbols[bestIdx]
	return s.StartLine, s.EndLine, s.Name, true
}

// commitOverlayCache is a bounded thread-safe LRU cache of immutable git-diff overlays.
type commitOverlayCache struct {
	mu      sync.Mutex
	maxCap  int
	ll      *list.List
	entries map[overlayKey]*list.Element
}

type overlayCacheItem struct {
	key overlayKey
	val *commitOverlay
}

func newCommitOverlayCache(maxCap int) *commitOverlayCache {
	if maxCap <= 0 {
		maxCap = defaultOverlayCacheCap
	}
	return &commitOverlayCache{
		maxCap:  maxCap,
		ll:      list.New(),
		entries: make(map[overlayKey]*list.Element, maxCap),
	}
}

func (c *commitOverlayCache) get(k overlayKey) (*commitOverlay, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[k]; ok {
		c.ll.MoveToFront(el)
		return el.Value.(*overlayCacheItem).val, true
	}
	return nil, false
}

func (c *commitOverlayCache) put(k overlayKey, val *commitOverlay) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[k]; ok {
		el.Value.(*overlayCacheItem).val = val
		c.ll.MoveToFront(el)
		return
	}
	el := c.ll.PushFront(&overlayCacheItem{key: k, val: val})
	c.entries[k] = el
	for c.ll.Len() > c.maxCap {
		tail := c.ll.Back()
		if tail == nil {
			break
		}
		c.ll.Remove(tail)
		delete(c.entries, tail.Value.(*overlayCacheItem).key)
	}
}

func validateCommitRefArg(ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", nil
	}
	if strings.HasPrefix(ref, "-") {
		return "", fmt.Errorf("invalid git ref %q: must not start with '-'", ref)
	}
	for _, r := range ref {
		if r < 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return "", fmt.Errorf("invalid git ref %q: must not contain whitespace or control characters", ref)
		}
	}
	return ref, nil
}

func gitRunStdout(ctx context.Context, repoDir string, stdin io.Reader, args ...string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, "git", append([]string{"-C", repoDir}, args...)...)
	if stdin != nil {
		cmd.Stdin = stdin
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("%w: %s", err, msg)
		}
		return nil, err
	}
	return stdout.Bytes(), nil
}

func gitResolveCommitSHA(ctx context.Context, repoDir, ref string) (string, error) {
	out, err := gitRunStdout(ctx, repoDir, nil, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return "", fmt.Errorf("resolve git ref %q: %w", ref, err)
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "", fmt.Errorf("resolve git ref %q: empty commit SHA", ref)
	}
	return sha, nil
}

// resolveCommitOverlay verifies ref against the repository and returns either
// nil (when ref is empty), a fast-path overlay (targetSHA == indexedHeadSHA),
// or a cached git-diff delta overlay between indexedHeadSHA and targetSHA.
// Fails closed on any missing base SHA, invalid ref, non-git repo, or oversized delta.
func (e *Engine) resolveCommitOverlay(ctx context.Context, ref string) (*commitOverlay, error) {
	ref, err := validateCommitRefArg(ref)
	if err != nil {
		return nil, err
	}
	if ref == "" {
		return nil, nil
	}
	if e == nil || e.store == nil {
		return nil, errors.New("commit-pinned search requires an open store")
	}
	cfg := e.store.Config()
	repoDir := strings.TrimSpace(cfg.RepoDir)
	if repoDir == "" {
		return nil, errors.New("commit-pinned ref requires a configured repository directory")
	}
	rec, ok, err := e.store.GetSyncState("repo")
	if err != nil {
		return nil, fmt.Errorf("read repo sync state: %w", err)
	}
	baseSHA := strings.TrimSpace(rec.HeadSHA)
	if !ok || baseSHA == "" {
		return nil, errors.New("commit-pinned ref failed closed: repository has no indexed git head_sha (run sync first)")
	}
	targetSHA, err := gitResolveCommitSHA(ctx, repoDir, ref)
	if err != nil {
		return nil, fmt.Errorf("commit-pinned ref failed closed: %w", err)
	}
	if targetSHA == baseSHA {
		return &commitOverlay{
			BaseSHA:   baseSHA,
			TargetSHA: targetSHA,
		}, nil
	}
	// Verify baseSHA still resolves as a commit object in git so diff cannot silently misbehave.
	if _, err := gitResolveCommitSHA(ctx, repoDir, baseSHA); err != nil {
		return nil, fmt.Errorf("commit-pinned ref failed closed: indexed base commit %s is unavailable in git (%w); run sync first", baseSHA, err)
	}

	key := overlayKey{
		repoDir:     repoDir,
		baseSHA:     baseSHA,
		targetSHA:   targetSHA,
		chunkConfig: cfg.ChunkConfigFingerprint(),
	}
	if e.overlays != nil {
		if cached, found := e.overlays.get(key); found {
			return cached, nil
		}
	}

	ov, err := e.buildCommitOverlay(ctx, cfg, repoDir, baseSHA, targetSHA)
	if err != nil {
		return nil, err
	}
	if e.overlays != nil {
		e.overlays.put(key, ov)
	}
	return ov, nil
}

func (e *Engine) buildCommitOverlay(ctx context.Context, cfg config.Config, repoDir, baseSHA, targetSHA string) (*commitOverlay, error) {
	diffOut, err := gitRunStdout(ctx, repoDir, nil, "diff", "--name-status", "-z", "-M", baseSHA, targetSHA)
	if err != nil {
		return nil, fmt.Errorf("commit-pinned ref failed closed: git diff %s..%s: %w", baseSHA, targetSHA, err)
	}
	masked, present, err := parseGitDiffNameStatusZ(diffOut)
	if err != nil {
		return nil, fmt.Errorf("commit-pinned ref failed closed: parse git diff: %w", err)
	}
	if len(masked) > defaultMaxOverlayFiles {
		return nil, fmt.Errorf("commit-pinned ref %q differs from indexed base %s by %d files (exceeds overlay limit %d); run sync first",
			targetSHA, baseSHA[:min(10, len(baseSHA))], len(masked), defaultMaxOverlayFiles)
	}

	ov := &commitOverlay{
		BaseSHA:     baseSHA,
		TargetSHA:   targetSHA,
		MaskedPaths: masked,
		Files:       make(map[string]*overlayFile, len(masked)),
	}
	// Pre-mark all masked paths as deleted; present paths will overwrite below.
	for p := range masked {
		ov.Files[p] = &overlayFile{
			Path:       p,
			Status:     "deleted",
			SkipReason: "not_found",
			Detail:     fmt.Sprintf("file does not exist at commit %s", targetSHA[:min(12, len(targetSHA))]),
		}
	}
	if len(present) == 0 {
		return ov, nil
	}

	blobs, err := gitBatchReadBlobs(ctx, repoDir, targetSHA, present)
	if err != nil {
		return nil, fmt.Errorf("commit-pinned ref failed closed: read blobs at %s: %w", targetSHA, err)
	}

	spec := e.store.TextAnalyzerFor(e.store.RepoChunks)
	for _, p := range present {
		blob, exists := blobs[p]
		if !exists {
			continue
		}
		ov.Files[p] = buildOverlayFile(cfg, spec, p, blob)
	}
	return ov, nil
}

func parseGitDiffNameStatusZ(raw []byte) (masked map[string]struct{}, present []string, err error) {
	masked = make(map[string]struct{})
	if len(raw) == 0 {
		return masked, nil, nil
	}
	tokens := bytes.Split(raw, []byte{0})
	// Drop trailing empty element after final NUL.
	if len(tokens) > 0 && len(tokens[len(tokens)-1]) == 0 {
		tokens = tokens[:len(tokens)-1]
	}
	presentSet := make(map[string]struct{})
	for i := 0; i < len(tokens); {
		status := string(tokens[i])
		i++
		if status == "" {
			continue
		}
		code := status[0]
		switch code {
		case 'R', 'C':
			if i+1 >= len(tokens) {
				return nil, nil, fmt.Errorf("truncated rename/copy diff entry for %q", status)
			}
			oldPath := filepath.ToSlash(string(tokens[i]))
			newPath := filepath.ToSlash(string(tokens[i+1]))
			i += 2
			if code == 'R' {
				masked[oldPath] = struct{}{}
			}
			masked[newPath] = struct{}{}
			presentSet[newPath] = struct{}{}
		case 'D':
			if i >= len(tokens) {
				return nil, nil, fmt.Errorf("truncated delete diff entry for %q", status)
			}
			p := filepath.ToSlash(string(tokens[i]))
			i++
			masked[p] = struct{}{}
		default: // A, M, T, U, etc.
			if i >= len(tokens) {
				return nil, nil, fmt.Errorf("truncated diff entry for %q", status)
			}
			p := filepath.ToSlash(string(tokens[i]))
			i++
			masked[p] = struct{}{}
			presentSet[p] = struct{}{}
		}
	}
	present = make([]string, 0, len(presentSet))
	for p := range presentSet {
		present = append(present, p)
	}
	sort.Strings(present)
	return masked, present, nil
}

func gitBatchReadBlobs(ctx context.Context, repoDir, commitSHA string, paths []string) (map[string][]byte, error) {
	var in bytes.Buffer
	for _, p := range paths {
		in.WriteString(commitSHA)
		in.WriteByte(':')
		in.WriteString(p)
		in.WriteByte('\n')
	}
	rawOut, err := gitRunStdout(ctx, repoDir, &in, "cat-file", "--batch")
	if err != nil {
		return nil, err
	}
	reader := bufio.NewReader(bytes.NewReader(rawOut))
	out := make(map[string][]byte, len(paths))
	for _, p := range paths {
		hdr, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("cat-file header for %q: %w", p, err)
		}
		hdr = strings.TrimSuffix(hdr, "\n")
		if strings.HasSuffix(hdr, " missing") {
			continue
		}
		fields := strings.Fields(hdr)
		if len(fields) < 3 {
			return nil, fmt.Errorf("unexpected cat-file header %q for %q", hdr, p)
		}
		objType := fields[1]
		size, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid cat-file size in %q for %q", hdr, p)
		}
		buf := make([]byte, size)
		if _, err := io.ReadFull(reader, buf); err != nil {
			return nil, fmt.Errorf("cat-file read body for %q: %w", p, err)
		}
		// Consume trailing LF after object payload.
		if b, err := reader.ReadByte(); err != nil || b != '\n' {
			if err != nil {
				return nil, fmt.Errorf("cat-file read trailing newline for %q: %w", p, err)
			}
			return nil, fmt.Errorf("cat-file expected LF after %q, got %q", p, b)
		}
		if objType == "blob" {
			out[p] = buf
		}
	}
	return out, nil
}

func buildOverlayFile(cfg config.Config, spec store.TextAnalyzerSpec, normPath string, raw []byte) *overlayFile {
	ext, lang, include, reason := cfg.ClassifyRepoFile(normPath)
	topDir, subDir := overlayTopAndSubDir(normPath)
	f := &overlayFile{
		Path:   normPath,
		Ext:    ext,
		Lang:   lang,
		TopDir: topDir,
		SubDir: subDir,
	}
	if !include {
		f.Status = "excluded"
		f.SkipReason = "excluded_extension"
		f.Detail = reason
		return f
	}
	if cfg.MaxFileBytes > 0 && int64(len(raw)) > cfg.MaxFileBytes {
		f.Status = "excluded"
		f.SkipReason = "too_large"
		f.Detail = fmt.Sprintf("file size %d exceeds max_file_bytes %d", len(raw), cfg.MaxFileBytes)
		return f
	}
	if len(raw) == 0 || bytes.IndexByte(raw[:min(len(raw), 8192)], 0) >= 0 {
		f.Status = "excluded"
		f.SkipReason = "empty_or_binary"
		f.Detail = "file is empty or contains NUL bytes"
		return f
	}

	text := sanitizeOverlayUTF8(string(raw))
	chunks := chunkOverlayText(cfg, lang, text)
	if len(chunks) == 0 {
		f.Status = "excluded"
		f.SkipReason = "empty_or_binary"
		return f
	}

	pathTerms := analyzeTermFreqs(spec, normPath)
	parentID := store.EncodeParentID(normPath)
	f.Status = "indexed"
	f.Chunks = make([]overlayChunk, 0, len(chunks))
	for i, ch := range chunks {
		bodyTerms := analyzeTermFreqs(spec, ch.text)
		total := 0
		for _, n := range bodyTerms {
			total += n
		}
		f.Chunks = append(f.Chunks, overlayChunk{
			ID:           chunking.ChildDocumentID(parentID, i),
			Path:         normPath,
			Title:        filepath.Base(normPath),
			Heading:      ch.heading,
			Ext:          ext,
			Lang:         lang,
			TopDir:       topDir,
			SubDir:       subDir,
			StartLine:    ch.startLine,
			EndLine:      ch.endLine,
			ChunkOrdinal: i,
			ChunkCount:   len(chunks),
			Body:         ch.text,
			BodyTerms:    bodyTerms,
			PathTerms:    pathTerms,
			TotalTerms:   total,
		})
	}

	extracted, _ := symbols.Extract(lang, normPath, raw)
	if len(extracted) > 0 {
		f.Symbols = make([]storedSymbolDoc, 0, len(extracted))
		for i, sym := range extracted {
			f.Symbols = append(f.Symbols, storedSymbolDoc{
				ID:            chunking.ChildDocumentID(parentID, i),
				Name:          sanitizeOverlayUTF8(sym.Name),
				NameLower:     strings.ToLower(sanitizeOverlayUTF8(sym.Name)),
				QualifiedName: sanitizeOverlayUTF8(sym.QualifiedName),
				Kind:          sym.Kind,
				Lang:          sym.Lang,
				Path:          normPath,
				TopDir:        topDir,
				StartLine:     sym.StartLine,
				EndLine:       sym.EndLine,
				Sig:           sanitizeOverlayUTF8(sym.Sig),
				IsDef:         sym.IsDef,
				IsExported:    sym.IsExported,
			})
		}
	}
	return f
}

type simpleOverlayChunk struct {
	text      string
	heading   string
	startLine int
	endLine   int
}

func chunkOverlayText(cfg config.Config, lang, text string) []simpleOverlayChunk {
	size := cfg.ChunkSizeRunes
	if size <= 0 {
		size = 3000
	}
	overlap := cfg.ChunkOverlapRunes
	if overlap < 0 || overlap >= size {
		overlap = size / 10
	}
	seps := chunking.MarkdownSeparators()
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "go", "python", "lean", "coq", "rust", "typescript", "ts", "javascript", "js",
		"c", "cpp", "java", "kotlin", "ruby", "php", "shell", "sql":
		seps = chunking.CodeSeparators()
	case "tex", "latex":
		seps = chunking.LaTeXSeparators()
	}
	rawChunks, err := chunking.SplitChunks("overlay", text, chunking.Config{
		Strategy:              chunking.StrategyRecursive,
		SizeUnit:              chunking.SizeUnitRunes,
		Size:                  size,
		Overlap:               overlap,
		Separators:            seps,
		SeparatorPlacement:    chunking.SeparatorPlacementStart,
		SnapOverlapToBoundary: true,
	})
	if err != nil || len(rawChunks) == 0 {
		lines := strings.Count(text, "\n") + 1
		return []simpleOverlayChunk{{text: text, startLine: 1, endLine: lines}}
	}

	// Precompute newline byte offsets to convert rune/byte spans to 1-based line numbers.
	runes := []rune(text)
	lineAtRune := make([]int, len(runes)+1)
	line := 1
	for i, r := range runes {
		lineAtRune[i] = line
		if r == '\n' {
			line++
		}
	}
	lineAtRune[len(runes)] = line

	out := make([]simpleOverlayChunk, 0, len(rawChunks))
	for _, rc := range rawChunks {
		sIdx := rc.StartOffset
		if sIdx < 0 {
			sIdx = 0
		}
		if sIdx > len(runes) {
			sIdx = len(runes)
		}
		eIdx := rc.EndOffset
		if eIdx < sIdx {
			eIdx = sIdx
		}
		if eIdx > len(runes) {
			eIdx = len(runes)
		}
		startLine := lineAtRune[sIdx]
		endIdx := eIdx
		if endIdx > sIdx && endIdx > 0 && runes[endIdx-1] == '\n' {
			endIdx--
		}
		endLine := lineAtRune[endIdx]
		if endLine < startLine {
			endLine = startLine
		}
		out = append(out, simpleOverlayChunk{
			text:      rc.Text,
			startLine: startLine,
			endLine:   endLine,
		})
	}
	return out
}

func overlayTopAndSubDir(normPath string) (string, string) {
	parts := strings.Split(normPath, "/")
	if len(parts) <= 1 {
		return "(root)", "(root)"
	}
	if len(parts) == 2 {
		return parts[0], parts[0]
	}
	return parts[0], parts[0] + "/" + parts[1]
}

func sanitizeOverlayUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "?")
}

func analyzeTermFreqs(spec store.TextAnalyzerSpec, text string) map[string]int {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	toks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, text)
	if err != nil || len(toks) == 0 {
		return nil
	}
	m := make(map[string]int, len(toks))
	for _, tok := range toks {
		if tok.Term != "" {
			m[tok.Term]++
		}
	}
	return m
}

func (e *Engine) searchOverlayCode(
	ov *commitOverlay,
	opts CodeOptions,
	df decodeFormat,
	spec store.TextAnalyzerSpec,
	maxPerFile int,
) []Hit {
	if ov == nil || len(ov.Files) == 0 {
		return nil
	}
	qMode := normalizeQueryMode(opts.QueryMode)
	var mustTerms, shouldTerms, notTerms []string
	if qMode == collections.TextSearchQueryModeBoolean {
		mustTerms, shouldTerms, notTerms = parseOverlayBooleanTerms(opts.Query, spec)
	}
	if len(mustTerms) == 0 && len(shouldTerms) == 0 {
		qToks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, opts.Query)
		if err != nil || len(qToks) == 0 {
			return nil
		}
		seen := make(map[string]struct{}, len(qToks))
		for _, t := range qToks {
			if t.Term == "" {
				continue
			}
			if _, dup := seen[t.Term]; dup {
				continue
			}
			seen[t.Term] = struct{}{}
			shouldTerms = append(shouldTerms, t.Term)
		}
	}
	uniqueTerms := make([]string, 0, len(mustTerms)+len(shouldTerms))
	seenAll := make(map[string]struct{}, len(mustTerms)+len(shouldTerms))
	for _, t := range append(append([]string(nil), mustTerms...), shouldTerms...) {
		if _, dup := seenAll[t]; dup {
			continue
		}
		seenAll[t] = struct{}{}
		uniqueTerms = append(uniqueTerms, t)
	}
	if len(uniqueTerms) == 0 {
		return nil
	}
	requireAll := effectiveOperator(opts.Operator, opts.Query, qMode, spec) == collections.TextSearchOperatorAND

	topDirFilter := normalizeTopDirFilter(opts.TopDir)
	subDirFilter := normalizeTopDirFilter(opts.SubDir)
	extFilter := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Ext), "."))
	langFilter := strings.ToLower(strings.TrimSpace(opts.Lang))
	exactPath := strings.TrimSpace(opts.Path)
	pathPrefix := strings.TrimSpace(opts.PathPrefix)
	if norm, ok := normalizeSafeRelPath(exactPath); ok && exactPath != "" {
		exactPath = norm
	}

	// Wire overlay AST span resolver for passage mode.
	ovDF := df
	ovDF.enclosing = ov.enclosingSpan

	var rawHits []Hit
	for _, f := range ov.Files {
		if f == nil || f.Status != "indexed" || len(f.Chunks) == 0 {
			continue
		}
		if topDirFilter != "" && f.TopDir != topDirFilter {
			continue
		}
		if subDirFilter != "" && f.SubDir != subDirFilter {
			continue
		}
		if extFilter != "" && strings.ToLower(f.Ext) != extFilter {
			continue
		}
		if langFilter != "" && strings.ToLower(f.Lang) != langFilter {
			continue
		}
		if exactPath != "" && f.Path != exactPath {
			continue
		}
		if pathPrefix != "" && !strings.HasPrefix(f.Path, pathPrefix) {
			continue
		}

		var fileHits []Hit
		for _, ch := range f.Chunks {
			excluded := false
			for _, nt := range notTerms {
				if ch.BodyTerms[nt] > 0 || ch.PathTerms[nt] > 0 {
					excluded = true
					break
				}
			}
			if excluded {
				continue
			}
			missingMust := false
			for _, mt := range mustTerms {
				if ch.BodyTerms[mt] == 0 && ch.PathTerms[mt] == 0 {
					missingMust = true
					break
				}
			}
			if missingMust {
				continue
			}
			matched := make([]string, 0, len(uniqueTerms))
			score := 0.0
			dl := float64(max(ch.TotalTerms, 1))
			const avgDL = 250.0
			const k1 = 1.2
			const b = 0.75
			for _, term := range uniqueTerms {
				tfBody := ch.BodyTerms[term]
				tfPath := ch.PathTerms[term]
				if tfBody == 0 && tfPath == 0 {
					continue
				}
				matched = append(matched, term)
				if tfBody > 0 {
					tf := float64(tfBody)
					score += 4.0 * (tf * (k1 + 1.0)) / (tf + k1*(1.0-b+b*(dl/avgDL)))
				}
				if tfPath > 0 {
					score += 3.0 * (1.0 + math.Log(float64(tfPath)))
				}
			}
			if len(matched) == 0 {
				continue
			}
			if requireAll && len(matched) < len(uniqueTerms) {
				continue
			}
			// Boost full query coverage so multi-term matches rank naturally alongside base BM25F.
			if len(uniqueTerms) > 1 && len(matched) == len(uniqueTerms) {
				score *= 1.35
			}
			// Boost exact identifier symbol definitions matching single-identifier queries.
			if len(uniqueTerms) == 1 {
				qTrim := strings.TrimSpace(opts.Query)
				for _, sym := range f.Symbols {
					if sym.IsDef && sym.StartLine >= ch.StartLine && sym.StartLine <= ch.EndLine &&
						(sym.Name == qTrim || strings.EqualFold(sym.Name, qTrim)) {
						score += 12.0
						break
					}
				}
			}

			ord := ch.ChunkOrdinal
			h := Hit{
				ID:           ch.ID,
				Source:       "repo",
				Score:        score,
				ScoreKind:    "overlay_bm25",
				Title:        ch.Title,
				Path:         ch.Path,
				Ext:          ch.Ext,
				Lang:         ch.Lang,
				Heading:      ch.Heading,
				StartLine:    ch.StartLine,
				EndLine:      ch.EndLine,
				ChunkOrdinal: &ord,
				ChunkCount:   ch.ChunkCount,
				MatchedTerms: matched,
			}
			applyHitBodyFormat(&h, ch.Body, ch.StartLine, ch.Path, opts.Query, spec, ovDF)
			fileHits = append(fileHits, h)
		}
		sort.SliceStable(fileHits, func(i, j int) bool {
			if fileHits[i].Score != fileHits[j].Score {
				return fileHits[i].Score > fileHits[j].Score
			}
			return fileHits[i].StartLine < fileHits[j].StartLine
		})
		if maxPerFile > 0 && len(fileHits) > maxPerFile {
			fileHits = fileHits[:maxPerFile]
		}
		rawHits = append(rawHits, fileHits...)
	}
	return rawHits
}

func (e *Engine) searchOverlayPhrase(
	ov *commitOverlay,
	opts PhraseOptions,
	spec store.TextAnalyzerSpec,
	maxPerParent int,
) []Hit {
	if ov == nil || len(ov.Files) == 0 {
		return nil
	}
	phrase := strings.TrimSpace(opts.Phrase)
	qToks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, phrase)
	if err != nil || len(qToks) == 0 {
		return nil
	}
	topDirFilter := normalizeTopDirFilter(opts.TopDir)
	extFilter := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Ext), "."))

	var out []Hit
	for _, f := range ov.Files {
		if f == nil || f.Status != "indexed" || len(f.Chunks) == 0 {
			continue
		}
		if topDirFilter != "" && f.TopDir != topDirFilter {
			continue
		}
		if extFilter != "" && strings.ToLower(f.Ext) != extFilter {
			continue
		}
		var fileHits []Hit
		for _, ch := range f.Chunks {
			var startB, endB int
			var matched bool
			matchField := "body"
			if opts.ExactLiteral {
				startB, endB, matched = findExactSingleLineLiteral(ch.Body, phrase)
				if !matched && !opts.BodyOnly {
					if sb, eb, ok := findExactSingleLineLiteral(ch.Path, phrase); ok {
						startB, endB, matched = sb, eb, true
						matchField = "path"
					}
				}
			} else {
				startB, endB, matched = findTokenizedPhraseSpan(ch.Body, qToks, opts.Slop, spec.Analyzer, spec.Options)
				if !matched && !opts.BodyOnly {
					if sb, eb, ok := findTokenizedPhraseSpan(ch.Path, qToks, opts.Slop, spec.Analyzer, spec.Options); ok {
						startB, endB, matched = sb, eb, true
						matchField = "path"
					}
				}
			}
			if !matched {
				continue
			}
			snip, matchedTerms := extractSnippet(ch.Body, phrase, spec.Analyzer, spec.Options)
			ord := ch.ChunkOrdinal
			h := Hit{
				ID:           ch.ID,
				Source:       "repo",
				Score:        10.0 + float64(len(qToks)),
				ScoreKind:    "overlay_phrase",
				Title:        ch.Title,
				Path:         ch.Path,
				Ext:          ch.Ext,
				Lang:         ch.Lang,
				Heading:      ch.Heading,
				StartLine:    ch.StartLine,
				EndLine:      ch.EndLine,
				ChunkOrdinal: &ord,
				ChunkCount:   ch.ChunkCount,
				MatchFields:  []string{matchField},
				MatchedTerms: matchedTerms,
				Snippet:      snip,
			}
			if matchField == "body" {
				ml, me, ex := lineSpanAndExcerpt(ch.Body, ch.StartLine, startB, endB)
				h.MatchLine = ml
				h.MatchEndLine = me
				h.MatchExcerpt = ex
			}
			fileHits = append(fileHits, h)
		}
		if maxPerParent > 0 && len(fileHits) > maxPerParent {
			fileHits = fileHits[:maxPerParent]
		}
		out = append(out, fileHits...)
	}
	return out
}

func lineSpanAndExcerpt(body string, chunkStartLine, startByte, endByte int) (int, int, string) {
	if startByte < 0 || startByte > len(body) {
		return chunkStartLine, chunkStartLine, ""
	}
	if endByte < startByte || endByte > len(body) {
		endByte = startByte
	}
	baseLine := chunkStartLine
	if baseLine <= 0 {
		baseLine = 1
	}
	startLine := baseLine + strings.Count(body[:startByte], "\n")
	endLine := baseLine + strings.Count(body[:endByte], "\n")
	lineStart := strings.LastIndexByte(body[:startByte], '\n') + 1
	lineEndRel := strings.IndexByte(body[endByte:], '\n')
	lineEnd := len(body)
	if lineEndRel >= 0 {
		lineEnd = endByte + lineEndRel
	}
	excerpt := strings.TrimSpace(body[lineStart:lineEnd])
	if len(excerpt) > 240 {
		excerpt = excerpt[:240]
	}
	return startLine, endLine, excerpt
}

func (e *Engine) searchOverlaySymbols(ov *commitOverlay, opts SymbolOptions) []SymbolHit {
	if ov == nil || len(ov.Files) == 0 {
		return nil
	}
	query := strings.TrimSpace(opts.Name)
	lowerQ := strings.ToLower(query)
	kindFilter := strings.ToLower(strings.TrimSpace(opts.Kind))
	langFilter := strings.ToLower(strings.TrimSpace(opts.Lang))
	topDirFilter := normalizeTopDirFilter(opts.TopDir)

	var out []SymbolHit
	for _, f := range ov.Files {
		if f == nil || f.Status != "indexed" || len(f.Symbols) == 0 {
			continue
		}
		for _, doc := range f.Symbols {
			if kindFilter != "" && strings.ToLower(doc.Kind) != kindFilter {
				continue
			}
			if langFilter != "" && strings.ToLower(doc.Lang) != langFilter {
				continue
			}
			if topDirFilter != "" && doc.TopDir != topDirFilter {
				continue
			}
			if opts.DefsOnly && !doc.IsDef {
				continue
			}
			var matchKind string
			var baseScore float64
			switch {
			case doc.QualifiedName == query && (strings.Contains(query, ".") || strings.Contains(query, "::")):
				matchKind, baseScore = "qualified", 105.0
			case doc.Name == query:
				matchKind, baseScore = "exact", 100.0
			case strings.EqualFold(doc.Name, query) || strings.EqualFold(doc.QualifiedName, query):
				matchKind, baseScore = "exact_ci", 80.0
			case strings.Contains(strings.ToLower(doc.Name), lowerQ) || strings.Contains(strings.ToLower(doc.QualifiedName), lowerQ):
				matchKind, baseScore = "lexical", 40.0
			default:
				continue
			}
			sc := scoreSymbolCandidate(doc, baseScore)
			out = append(out, SymbolHit{
				Score:         sc,
				MatchKind:     matchKind,
				Name:          doc.Name,
				QualifiedName: doc.QualifiedName,
				Kind:          doc.Kind,
				Lang:          doc.Lang,
				Path:          doc.Path,
				TopDir:        doc.TopDir,
				StartLine:     doc.StartLine,
				EndLine:       doc.EndLine,
				Sig:           doc.Sig,
				IsDef:         doc.IsDef,
				IsExported:    doc.IsExported,
			})
		}
	}
	return out
}

func parseOverlayBooleanTerms(raw string, spec store.TextAnalyzerSpec) (must, should, not []string) {
	fields := strings.Fields(raw)
	nextNot := false
	nextAnd := false
	addAnalyzed := func(tok string, dst *[]string) {
		ts, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, tok)
		if err != nil {
			return
		}
		for _, t := range ts {
			if t.Term != "" {
				*dst = append(*dst, t.Term)
			}
		}
	}
	for _, f := range fields {
		upper := strings.ToUpper(f)
		switch upper {
		case "AND":
			if len(should) > 0 {
				must = append(must, should[len(should)-1])
				should = should[:len(should)-1]
			}
			nextAnd = true
			continue
		case "OR":
			nextAnd = false
			continue
		case "NOT":
			nextNot = true
			continue
		}
		if strings.HasPrefix(f, "-") && len(f) > 1 {
			addAnalyzed(f[1:], &not)
			continue
		}
		if nextNot {
			addAnalyzed(f, &not)
			nextNot = false
			continue
		}
		if nextAnd {
			addAnalyzed(f, &must)
			nextAnd = false
			continue
		}
		addAnalyzed(f, &should)
	}
	return must, should, not
}
