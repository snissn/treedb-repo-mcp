package search

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"

	"github.com/snissn/treedb-repo-mcp/internal/store"
)

const (
	ResponseModeCompact = "compact"
	ResponseModePassage = "passage"
	ResponseModeChunk   = "chunk"

	defaultMaxPassageRunes = 900
	minMaxPassageRunes     = 120
	maxMaxPassageRunes     = 4000
)

// EnclosingSpanFunc optionally maps a (path, 1-based line) location to an
// enclosing symbol span [startLine, endLine] and symbol name (e.g. from an
// AST symbol index). When nil or returning ok=false, extractFocusedPassage
// snaps cleanly to line and blank-line/block boundaries.
type EnclosingSpanFunc func(path string, line int) (startLine, endLine int, symbol string, ok bool)

type decodeFormat struct {
	mode            string
	maxPassageRunes int
	explain         bool
	enclosing       EnclosingSpanFunc
}

func defaultDecodeFormat() decodeFormat {
	return decodeFormat{
		mode:            ResponseModeCompact,
		maxPassageRunes: defaultMaxPassageRunes,
	}
}

func normalizeResponseMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ResponseModeCompact:
		return ResponseModeCompact, nil
	case ResponseModePassage:
		return ResponseModePassage, nil
	case ResponseModeChunk:
		return ResponseModeChunk, nil
	default:
		return "", fmt.Errorf("unsupported response_mode %q (want compact, passage, or chunk)", raw)
	}
}

func normalizeMaxPassageRunes(n int) int {
	if n <= 0 {
		return defaultMaxPassageRunes
	}
	if n < minMaxPassageRunes {
		return minMaxPassageRunes
	}
	if n > maxMaxPassageRunes {
		return maxMaxPassageRunes
	}
	return n
}

func makeDecodeFormat(modeRaw string, maxPassageRunes int, explain bool, enclosing EnclosingSpanFunc) (decodeFormat, error) {
	mode, err := normalizeResponseMode(modeRaw)
	if err != nil {
		return decodeFormat{}, err
	}
	return decodeFormat{
		mode:            mode,
		maxPassageRunes: normalizeMaxPassageRunes(maxPassageRunes),
		explain:         explain,
		enclosing:       enclosing,
	}, nil
}

// applyHitBodyFormat applies response_mode formatting during hit decoding.
// Metadata stripping for "passage" mode is deferred to projectResponseForMode
// so post-filters (e.g. updated_after/before on GitHub hits) still see full
// metadata before final serialization.
func applyHitBodyFormat(h *Hit, body string, chunkStartLine int, path, query string, spec store.TextAnalyzerSpec, df decodeFormat) {
	switch df.mode {
	case ResponseModePassage:
		passage, pStart, pEnd, sym := extractFocusedPassage(body, chunkStartLine, path, query, spec, df.maxPassageRunes, df.enclosing)
		h.Passage = passage
		h.PassageStartLine = pStart
		h.PassageEndLine = pEnd
		h.Symbol = sym
		h.Snippet = ""
		h.Body = ""
	case ResponseModeChunk:
		snip, terms := extractSnippet(body, query, spec.Analyzer, spec.Options)
		h.Snippet = snip
		if len(h.MatchedTerms) == 0 {
			h.MatchedTerms = terms
		}
		h.Body = body
	default:
		snip, terms := extractSnippet(body, query, spec.Analyzer, spec.Options)
		h.Snippet = snip
		if len(h.MatchedTerms) == 0 {
			h.MatchedTerms = terms
		}
	}
}

// projectResponseForMode enforces the final serialization contract for
// response_mode="passage" after all post-filters and parent collapses complete.
func projectResponseForMode(resp *Response, df decodeFormat) {
	if resp == nil || df.mode != ResponseModePassage {
		return
	}
	if !df.explain {
		resp.HybridStats = nil
		resp.TextStats = nil
	}
	for i := range resp.Hits {
		h := &resp.Hits[i]
		h.Snippet = ""
		h.Body = ""
		if !df.explain {
			h.MatchedTerms = nil
			h.TextMatches = nil
			h.MatchFields = nil
			h.MatchExcerpt = ""
			h.ChunkCount = 0
			h.UpdatedAt = ""
		}
	}
}

type lineSpan struct {
	start int // inclusive byte offset in body
	end   int // exclusive byte offset in body (excluding trailing '\n')
}

func splitLineSpans(body string) []lineSpan {
	if body == "" {
		return nil
	}
	count := strings.Count(body, "\n") + 1
	spans := make([]lineSpan, 0, count)
	pos := 0
	for pos <= len(body) {
		nl := strings.IndexByte(body[pos:], '\n')
		if nl < 0 {
			spans = append(spans, lineSpan{start: pos, end: len(body)})
			break
		}
		spans = append(spans, lineSpan{start: pos, end: pos + nl})
		pos += nl + 1
		if pos == len(body) {
			// Trailing newline does not start an extra content line.
			break
		}
	}
	return spans
}

func findBestMatchAnchor(body, query string, spec store.TextAnalyzerSpec) (int, int) {
	if body == "" || strings.TrimSpace(query) == "" {
		return 0, 0
	}
	qToks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, query)
	if err != nil || len(qToks) == 0 {
		return 0, 0
	}
	want := make(map[string]struct{}, len(qToks))
	for _, qt := range qToks {
		if qt.Term != "" {
			want[qt.Term] = struct{}{}
		}
	}
	if len(want) == 0 {
		return 0, 0
	}
	docToks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, body)
	if err != nil || len(docToks) == 0 {
		return 0, 0
	}
	type matchTok struct {
		term  string
		start int
		end   int
	}
	matches := make([]matchTok, 0, 16)
	for _, dt := range docToks {
		if _, ok := want[dt.Term]; ok {
			s := dt.StartOffset
			e := dt.EndOffset
			if s < 0 {
				s = 0
			}
			if e > len(body) {
				e = len(body)
			}
			if s <= e {
				matches = append(matches, matchTok{term: dt.Term, start: s, end: e})
			}
		}
	}
	if len(matches) == 0 {
		return 0, 0
	}
	if len(matches) == 1 || len(want) == 1 {
		return matches[0].start, matches[0].end
	}

	// Sliding byte-window density search (~600 bytes) preferring highest distinct
	// matched query terms, then total match count, breaking ties by earliest hit.
	const densityWindowBytes = 600
	bestDistinct := 0
	bestCount := 0
	bestStart := matches[0].start
	bestEnd := matches[0].end
	seen := make(map[string]int, len(want))
	left := 0
	for right := 0; right < len(matches); right++ {
		seen[matches[right].term]++
		for left < right && matches[right].end-matches[left].start > densityWindowBytes {
			t := matches[left].term
			seen[t]--
			if seen[t] == 0 {
				delete(seen, t)
			}
			left++
		}
		d := len(seen)
		c := right - left + 1
		if d > bestDistinct || (d == bestDistinct && c > bestCount) {
			bestDistinct = d
			bestCount = c
			bestStart = matches[left].start
			bestEnd = matches[right].end
		}
	}
	return bestStart, bestEnd
}

func lineIndexForOffset(spans []lineSpan, offset int) int {
	if len(spans) == 0 {
		return 0
	}
	if offset <= spans[0].start {
		return 0
	}
	lo, hi := 0, len(spans)-1
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if spans[mid].start <= offset {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

func isBlankLine(body string, sp lineSpan) bool {
	return strings.TrimSpace(body[sp.start:sp.end]) == ""
}

func sliceRunesAroundByte(s string, anchorByte, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	if anchorByte < 0 {
		anchorByte = 0
	}
	if anchorByte > len(s) {
		anchorByte = len(s)
	}
	// Find rune index of anchorByte.
	anchorRune := 0
	for i := range s {
		if i >= anchorByte {
			break
		}
		anchorRune++
	}
	totalRunes := utf8.RuneCountInString(s)
	startRune := anchorRune - maxRunes/3
	if startRune < 0 {
		startRune = 0
	}
	endRune := startRune + maxRunes
	if endRune > totalRunes {
		endRune = totalRunes
		startRune = max(0, endRune-maxRunes)
	}
	startByte := runeIndexToByteOffset(s, startRune)
	endByte := runeIndexToByteOffset(s, endRune)
	return s[startByte:endByte]
}

// extractFocusedPassage extracts a tight, boundary-snapped passage centered on
// the highest-density query match in body, bounded by maxRunes UTF-8 runes.
// When chunkStartLine > 0, startLine and endLine are exact 1-based line numbers
// corresponding to the returned passage lines; when chunkStartLine <= 0 (e.g.
// GitHub issues/PRs/comments), startLine and endLine are 0.
func extractFocusedPassage(
	body string,
	chunkStartLine int,
	path string,
	query string,
	spec store.TextAnalyzerSpec,
	maxRunes int,
	enclosing EnclosingSpanFunc,
) (passage string, startLine, endLine int, symbol string) {
	if body == "" {
		return "", 0, 0, ""
	}
	maxRunes = normalizeMaxPassageRunes(maxRunes)
	spans := splitLineSpans(body)
	if len(spans) == 0 {
		return "", 0, 0, ""
	}

	matchStart, _ := findBestMatchAnchor(body, query, spec)
	anchorIdx := lineIndexForOffset(spans, matchStart)

	// Optional enclosing symbol clamping (hook for AST symbol index #57).
	if enclosing != nil && path != "" && chunkStartLine > 0 {
		matchLine := chunkStartLine + anchorIdx
		if symStart, symEnd, symName, ok := enclosing(path, matchLine); ok && symStart > 0 && symEnd >= symStart {
			symbol = symName
			lo := max(0, symStart-chunkStartLine)
			hi := min(len(spans)-1, symEnd-chunkStartLine)
			if lo <= hi {
				cand := body[spans[lo].start:spans[hi].end]
				if utf8.RuneCountInString(cand) <= maxRunes {
					for lo < hi && isBlankLine(body, spans[lo]) {
						lo++
					}
					for hi > lo && isBlankLine(body, spans[hi]) {
						hi--
					}
					return body[spans[lo].start:spans[hi].end], chunkStartLine + lo, chunkStartLine + hi, symbol
				}
			}
		}
	}

	// Single-line overflow guard (e.g. minified JS/JSON): slice safely on rune boundaries.
	anchorLineStr := body[spans[anchorIdx].start:spans[anchorIdx].end]
	if utf8.RuneCountInString(anchorLineStr) > maxRunes {
		relAnchor := matchStart - spans[anchorIdx].start
		clipped := sliceRunesAroundByte(anchorLineStr, relAnchor, maxRunes)
		if chunkStartLine > 0 {
			return clipped, chunkStartLine + anchorIdx, chunkStartLine + anchorIdx, symbol
		}
		return clipped, 0, 0, symbol
	}

	// Expand line-by-line around anchorIdx, snapping cleanly at blank-line
	// paragraph/block boundaries once a reasonable local context is captured.
	lo, hi := anchorIdx, anchorIdx
	curRunes := utf8.RuneCountInString(anchorLineStr)
	stopUp, stopDown := false, false
	minSoftRunes := maxRunes / 3

	for !stopUp || !stopDown {
		progressed := false

		// Prefer expanding downward slightly more than upward (captures function bodies after signatures).
		if !stopDown && hi+1 < len(spans) {
			nextSp := spans[hi+1]
			nextBlank := isBlankLine(body, nextSp)
			addRunes := 1 + utf8.RuneCountInString(body[nextSp.start:nextSp.end])
			if nextBlank && curRunes >= minSoftRunes {
				stopDown = true
			} else if curRunes+addRunes <= maxRunes {
				hi++
				curRunes += addRunes
				progressed = true
			} else {
				stopDown = true
			}
		} else {
			stopDown = true
		}

		if !stopUp && lo > 0 {
			prevSp := spans[lo-1]
			prevBlank := isBlankLine(body, prevSp)
			addRunes := 1 + utf8.RuneCountInString(body[prevSp.start:prevSp.end])
			if prevBlank && curRunes >= minSoftRunes {
				stopUp = true
			} else if curRunes+addRunes <= maxRunes {
				lo--
				curRunes += addRunes
				progressed = true
			} else {
				stopUp = true
			}
		} else {
			stopUp = true
		}

		if !progressed {
			break
		}
	}

	// Trim leading/trailing blank lines while preserving exact line numbers.
	for lo < hi && isBlankLine(body, spans[lo]) {
		lo++
	}
	for hi > lo && isBlankLine(body, spans[hi]) {
		hi--
	}

	out := body[spans[lo].start:spans[hi].end]
	if chunkStartLine > 0 {
		return out, chunkStartLine + lo, chunkStartLine + hi, symbol
	}
	return out, 0, 0, symbol
}
