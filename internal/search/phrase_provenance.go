package search

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

type tokenSpan struct {
	text      string
	pos       int
	startByte int
	endByte   int
}

const phraseMaxTokenBytes = 256

var phraseStopWords = func() map[string]struct{} {
	m := make(map[string]struct{}, len(store.ConservativeStopWords))
	for _, w := range store.ConservativeStopWords {
		m[strings.ToLower(strings.TrimSpace(w))] = struct{}{}
	}
	return m
}()

// tokenizeWithSpans approximates TreeDB's TextAnalyzerSimple with camelCase /
// snake_case splitting, MaxTokenBytes=256 position-gap preservation, and the
// store's conservative stop-word list so verified phrase spans map directly
// back to exact byte offsets and 1-based file line numbers.
func tokenizeWithSpans(text string) []tokenSpan {
	if text == "" {
		return nil
	}
	var out []tokenSpan
	pos := 0
	i := 0
	n := len(text)
	for i < n {
		r, size := utf8.DecodeRuneInString(text[i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			i += size
			continue
		}
		runStart := i
		for i < n {
			r2, sz2 := utf8.DecodeRuneInString(text[i:])
			if !unicode.IsLetter(r2) && !unicode.IsDigit(r2) {
				break
			}
			i += sz2
		}
		run := text[runStart:i]
		if len(run) > phraseMaxTokenBytes {
			// Match TreeDB's oversized-token elision: preserve position gap.
			pos++
			continue
		}
		// Split camelCase / letter-digit boundaries within alphanumeric runs.
		subStart := 0
		var prevRune rune
		var prevSize int
		for off := 0; off < len(run); {
			cr, csz := utf8.DecodeRuneInString(run[off:])
			if off > subStart {
				nextLower := false
				if off+csz < len(run) {
					nr, _ := utf8.DecodeRuneInString(run[off+csz:])
					nextLower = unicode.IsLower(nr)
				}
				split := false
				if unicode.IsLower(prevRune) && unicode.IsUpper(cr) {
					split = true
				} else if unicode.IsUpper(prevRune) && unicode.IsUpper(cr) && nextLower {
					split = true
				} else if unicode.IsLetter(prevRune) != unicode.IsLetter(cr) {
					split = true
				}
				if split {
					tok := strings.ToLower(run[subStart:off])
					if _, stop := phraseStopWords[tok]; !stop {
						out = append(out, tokenSpan{
							text:      tok,
							pos:       pos,
							startByte: runStart + subStart,
							endByte:   runStart + off,
						})
					}
					pos++
					subStart = off
				}
			}
			prevRune = cr
			prevSize = csz
			off += csz
		}
		_ = prevSize
		if subStart < len(run) {
			tok := strings.ToLower(run[subStart:])
			if _, stop := phraseStopWords[tok]; !stop {
				out = append(out, tokenSpan{
					text:      tok,
					pos:       pos,
					startByte: runStart + subStart,
					endByte:   runStart + len(run),
				})
			}
			pos++
		}
	}
	return out
}

func findTokenizedPhraseSpan(text string, queryTokens []tokenSpan, slop int) (startByte, endByte int, ok bool) {
	if len(queryTokens) == 0 || text == "" {
		return 0, 0, false
	}
	if slop < 0 {
		slop = 0
	}
	docTokens := tokenizeWithSpans(text)
	if len(docTokens) < len(queryTokens) {
		return 0, 0, false
	}
	if len(queryTokens) == 1 {
		want := queryTokens[0].text
		for _, dt := range docTokens {
			if dt.text == want {
				return dt.startByte, dt.endByte, true
			}
		}
		return 0, 0, false
	}
	first := queryTokens[0].text
	for i := 0; i < len(docTokens); i++ {
		if docTokens[i].text != first {
			continue
		}
		prevPos := docTokens[i].pos
		idx := i
		matched := true
		for qi := 1; qi < len(queryTokens); qi++ {
			wantGap := queryTokens[qi].pos - queryTokens[qi-1].pos
			if wantGap < 1 {
				wantGap = 1
			}
			maxPos := prevPos + wantGap + slop
			foundNext := false
			for j := idx + 1; j < len(docTokens); j++ {
				if docTokens[j].pos > maxPos {
					break
				}
				if docTokens[j].pos > prevPos && docTokens[j].text == queryTokens[qi].text {
					idx = j
					prevPos = docTokens[j].pos
					foundNext = true
					break
				}
			}
			if !foundNext {
				matched = false
				break
			}
		}
		if matched {
			return docTokens[i].startByte, docTokens[idx].endByte, true
		}
	}
	return 0, 0, false
}

// findExactSingleLineLiteral performs a case-insensitive exact substring search
// restricted to a single source line (never matching across '\n').
func findExactSingleLineLiteral(text, phrase string) (startByte, endByte int, ok bool) {
	needle := strings.ToLower(strings.TrimSpace(phrase))
	if needle == "" || strings.ContainsAny(needle, "\r\n") || text == "" {
		return 0, 0, false
	}
	offset := 0
	for offset <= len(text) {
		nl := strings.IndexByte(text[offset:], '\n')
		var line string
		var nextOffset int
		if nl < 0 {
			line = text[offset:]
			nextOffset = len(text) + 1
		} else {
			line = text[offset : offset+nl]
			nextOffset = offset + nl + 1
		}
		lowerLine := strings.ToLower(line)
		if idx := strings.Index(lowerLine, needle); idx >= 0 {
			// Map byte offset from lowerLine back to line using rune counts
			// (handles any case-folding byte-length differences safely).
			prefixRunes := utf8.RuneCountInString(lowerLine[:idx])
			needleRunes := utf8.RuneCountInString(needle)
			origStart := runeIndexToByteOffset(line, prefixRunes)
			origEnd := runeIndexToByteOffset(line, prefixRunes+needleRunes)
			if origStart >= 0 && origEnd >= origStart && offset+origEnd <= len(text) {
				return offset + origStart, offset + origEnd, true
			}
		}
		offset = nextOffset
	}
	return 0, 0, false
}

func runeIndexToByteOffset(s string, targetRune int) int {
	if targetRune <= 0 {
		return 0
	}
	count := 0
	for idx := range s {
		if count == targetRune {
			return idx
		}
		count++
	}
	return len(s)
}

func buildCenteredSnippet(text string, startByte, endByte int, windowRunes int) string {
	if windowRunes <= 0 {
		windowRunes = 240
	}
	if startByte < 0 {
		startByte = 0
	}
	if endByte > len(text) {
		endByte = len(text)
	}
	if endByte < startByte {
		endByte = startByte
	}
	prefixRunes := []rune(text[:startByte])
	matchText := text[startByte:endByte]
	suffixRunes := []rune(text[endByte:])
	matchLen := utf8.RuneCountInString(matchText)
	half := (windowRunes - matchLen) / 2
	if half < 40 {
		half = 40
	}
	var sb strings.Builder
	if len(prefixRunes) > half {
		sb.WriteString("...")
		sb.WriteString(string(prefixRunes[len(prefixRunes)-half:]))
	} else {
		sb.WriteString(string(prefixRunes))
	}
	sb.WriteString("**")
	sb.WriteString(matchText)
	sb.WriteString("**")
	if len(suffixRunes) > half {
		sb.WriteString(string(suffixRunes[:half]))
		sb.WriteString("...")
	} else {
		sb.WriteString(string(suffixRunes))
	}
	return strings.TrimSpace(sb.String())
}

type phraseMatchInfo struct {
	matched      bool
	bodyMatched  bool
	matchFields  []string
	matchLine    int
	matchEndLine int
	matchExcerpt string
	snippet      string
}

func analyzePhraseMatch(fields []struct{ name, text string }, chunkStartLine int, phrase string, slop int, exactLiteral bool) phraseMatchInfo {
	var info phraseMatchInfo
	var qTokens []tokenSpan
	if !exactLiteral {
		qTokens = tokenizeWithSpans(phrase)
	}
	for _, f := range fields {
		if strings.TrimSpace(f.text) == "" {
			continue
		}
		var sb, eb int
		var ok bool
		if exactLiteral {
			sb, eb, ok = findExactSingleLineLiteral(f.text, phrase)
		} else {
			sb, eb, ok = findTokenizedPhraseSpan(f.text, qTokens, slop)
		}
		if !ok {
			continue
		}
		info.matched = true
		info.matchFields = append(info.matchFields, f.name)
		if f.name == "body" {
			info.bodyMatched = true
			info.matchExcerpt = f.text[sb:eb]
			info.snippet = buildCenteredSnippet(f.text, sb, eb, 240)
			if chunkStartLine > 0 {
				info.matchLine = chunkStartLine + strings.Count(f.text[:sb], "\n")
				info.matchEndLine = chunkStartLine + strings.Count(f.text[:eb], "\n")
			}
		} else if info.matchExcerpt == "" {
			info.matchExcerpt = f.text[sb:eb]
		}
	}
	return info
}

func contentBodyHash(body string) string {
	norm := strings.TrimSpace(strings.ReplaceAll(body, "\r\n", "\n"))
	sum := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(sum[:16])
}

// classifyUnindexedFile explains why a path returned zero chunks from repo_chunks.
func classifyUnindexedFile(cfg config.Config, rawPath string) (status, skipReason, detail string) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "excluded", "invalid_path", "path is empty"
	}
	norm := filepath.ToSlash(filepath.Clean(trimmed))
	if filepath.IsAbs(trimmed) || norm == "." || norm == ".." || strings.HasPrefix(norm, "../") {
		return "excluded", "invalid_path", "path must be relative within repository root"
	}
	if strings.TrimSpace(cfg.RepoDir) == "" {
		return "not_found", "not_found", "repository directory is not configured"
	}
	repoRoot, err := filepath.Abs(cfg.RepoDir)
	if err != nil {
		return "not_found", "not_found", "cannot resolve repository root"
	}
	absPath := filepath.Join(repoRoot, filepath.FromSlash(norm))
	relCheck, relErr := filepath.Rel(repoRoot, absPath)
	if relErr != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "excluded", "invalid_path", "path escapes repository root"
	}

	info, statErr := os.Lstat(absPath)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return "not_found", "not_found", "path does not exist in repository checkout"
		}
		return "excluded", "stat_error", statErr.Error()
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "excluded", "symlink_or_non_regular", "path is a symlink or non-regular file"
	}

	ext, _, include, classReason := cfg.ClassifyRepoFile(norm)
	if !include {
		reason := classReason
		switch classReason {
		case "excluded_default", "excluded_ext", "unsupported_ext":
			reason = "excluded_extension"
		}
		if ext != "" {
			return "excluded", reason, fmt.Sprintf("extension .%s is excluded (%s); read the file directly or via git show", ext, classReason)
		}
		return "excluded", reason, fmt.Sprintf("file is excluded by ingest policy (%s)", classReason)
	}

	if cfg.MaxFileBytes > 0 && info.Size() > cfg.MaxFileBytes {
		return "excluded", "too_large", fmt.Sprintf("file size %d exceeds max_file_bytes %d", info.Size(), cfg.MaxFileBytes)
	}
	if info.Size() == 0 {
		return "excluded", "empty_or_binary", "file is empty"
	}

	f, openErr := os.Open(absPath)
	if openErr != nil {
		return "excluded", "read_error", openErr.Error()
	}
	defer func() { _ = f.Close() }()
	buf := make([]byte, 4096)
	n, readErr := io.ReadFull(f, buf)
	if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
		return "excluded", "read_error", readErr.Error()
	}
	sample := buf[:n]
	if config.LooksBinary(sample) || len(strings.TrimSpace(string(sample))) == 0 {
		return "excluded", "empty_or_binary", "file appears binary or whitespace-only"
	}

	return "unindexed", "not_indexed_yet", "eligible file exists on disk but is not in the current index snapshot; run sync_now or read via git show"
}
