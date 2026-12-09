package okf

import (
	"fmt"
	"html"
	"net/url"
	"path"
	"regexp"
	"strings"
)

var (
	reURIScheme = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9+.-]*:`)
)

// BodyLink represents one extracted CommonMark link from a Markdown body.
type BodyLink struct {
	Target  string
	Line    int
	Excerpt string
}

// ResolveInBundleTarget resolves an OKF v0.3 §6 link target or §6.2 path field
// strictly within bundleRoot:
//   - External URIs (https:, bigquery:, etc.) or unfollowable §5.1 scope descriptors -> TargetExternal.
//   - Leading `/` resolves relative to bundleRoot.
//   - Relative targets resolve from path.Dir(sourceRelPath), with optional §12.1 v0.2
//     bundle-root fallback when allowV02RootFallback is true and existsInRepo returns false.
//   - Any attempt to escape bundleRoot (`..` above bundleRoot) fails closed with TargetEscaped.
func ResolveInBundleTarget(
	bundleRoot string,
	sourceRelPath string,
	rawTarget string,
	allowV02RootFallback bool,
	existsInRepo func(repoRelPath string) bool,
) ResolvedTarget {
	trimmed := strings.TrimSpace(rawTarget)
	if trimmed == "" {
		return ResolvedTarget{Kind: TargetEmpty, RawTarget: rawTarget}
	}
	// Strip angle brackets used in CommonMark destinations: <path/to/my file.md>.
	// Angle-bracketed destinations are explicitly parsed Markdown paths (may contain
	// spaces), whereas unbracketed frontmatter strings with spaces are §5.1 scope descriptors.
	wasAngleBracketed := false
	if strings.HasPrefix(trimmed, "<") && strings.HasSuffix(trimmed, ">") && len(trimmed) >= 2 {
		wasAngleBracketed = true
		trimmed = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	}
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return ResolvedTarget{Kind: TargetEmpty, RawTarget: rawTarget}
	}
	if reURIScheme.MatchString(trimmed) || strings.HasPrefix(trimmed, "//") {
		return ResolvedTarget{Kind: TargetExternal, RawTarget: rawTarget}
	}
	// Reject control chars/backslashes always; reject spaces only when not an angle-bracketed
	// CommonMark link destination (preserving §5.1 scope descriptors like "all queries in project X").
	if strings.ContainsAny(trimmed, "\t\r\n\x00\\") || (!wasAngleBracketed && strings.ContainsRune(trimmed, ' ')) {
		return ResolvedTarget{Kind: TargetExternal, RawTarget: rawTarget}
	}

	pathPart := trimmed
	fragment := ""
	if idx := strings.IndexByte(pathPart, '#'); idx >= 0 {
		fragment = pathPart[idx+1:]
		pathPart = pathPart[:idx]
	}
	if idx := strings.IndexByte(pathPart, '?'); idx >= 0 {
		pathPart = pathPart[:idx]
	}
	if pathPart == "" {
		return ResolvedTarget{Kind: TargetEmpty, RawTarget: rawTarget, Fragment: fragment}
	}

	isDir := strings.HasSuffix(pathPart, "/")
	unescaped, err := url.PathUnescape(pathPart)
	if err != nil || strings.ContainsAny(unescaped, "\x00\\") {
		return ResolvedTarget{Kind: TargetExternal, RawTarget: rawTarget}
	}

	normBundle := NormalizeRelPath(bundleRoot)
	normSource := NormalizeRelPath(sourceRelPath)

	resolveFromBase := func(baseDir, rel string) (bundleRel string, escaped bool) {
		joined := rel
		if baseDir != "" {
			joined = baseDir + "/" + rel
		}
		cleaned := path.Clean(joined)
		if cleaned == "." {
			return "", false
		}
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
			return "", true
		}
		return cleaned, false
	}

	var bundleRel string
	var escaped bool
	if strings.HasPrefix(unescaped, "/") {
		// Rule 2 (§6): leading `/` resolves from the bundle root.
		bundleRel, escaped = resolveFromBase("", strings.TrimPrefix(unescaped, "/"))
	} else {
		// Compute source directory relative to bundleRoot.
		srcBundleRel := normSource
		if normBundle != "" {
			prefix := normBundle + "/"
			if strings.HasPrefix(srcBundleRel, prefix) {
				srcBundleRel = strings.TrimPrefix(srcBundleRel, prefix)
			}
		}
		srcDir := parentDir(srcBundleRel)
		bundleRel, escaped = resolveFromBase(srcDir, unescaped)
		if !escaped && allowV02RootFallback && existsInRepo != nil && bundleRel != "" {
			candRepo := joinBundleRepoPath(normBundle, bundleRel)
			if !existsInRepo(candRepo) {
				if altRel, altEsc := resolveFromBase("", unescaped); !altEsc && altRel != "" {
					altRepo := joinBundleRepoPath(normBundle, altRel)
					if existsInRepo(altRepo) {
						bundleRel = altRel
					}
				}
			}
		}
	}

	if escaped {
		return ResolvedTarget{
			Kind:              TargetEscaped,
			RawTarget:         rawTarget,
			Fragment:          fragment,
			EscapedBundleRoot: true,
		}
	}
	if bundleRel == "" {
		if isDir {
			bundleRel = "index.md"
		} else {
			return ResolvedTarget{Kind: TargetEmpty, RawTarget: rawTarget, Fragment: fragment}
		}
	} else if isDir {
		bundleRel = path.Join(bundleRel, "index.md")
	}

	repoRel := joinBundleRepoPath(normBundle, bundleRel)
	return ResolvedTarget{
		Kind:          TargetInBundle,
		RawTarget:     rawTarget,
		RepoRelPath:   repoRel,
		BundleRelPath: bundleRel,
		Fragment:      fragment,
		IsDirectory:   isDir,
	}
}

func joinBundleRepoPath(normBundle, bundleRel string) string {
	if normBundle == "" {
		return NormalizeRelPath(bundleRel)
	}
	return NormalizeRelPath(normBundle + "/" + bundleRel)
}

// ExtractBodyLinks extracts CommonMark inline `[text](target)` and reference-style
// `[text][ref]` / `[ref]: target` links from a Markdown body, skipping fenced code
// blocks, inline code spans, image embeds `![alt](img)`, and `[[wikilinks]]` (§6.1).
func ExtractBodyLinks(body string, startLineOffset int) []BodyLink {
	lines := strings.Split(body, "\n")

	// Pass 1: collect reference link definitions `[label]: url` outside fenced & indented code blocks.
	refDefs := make(map[string]string)
	inFence := false
	var fenceChar byte
	fenceLen := 0
	inParagraph := false
	inList := false
	inIndentedCode := false
	for _, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		trimmed := strings.TrimSpace(line)
		if inFence {
			if isClosingFence(trimmed, fenceChar, fenceLen) {
				inFence = false
			}
			continue
		}
		if trimmed == "" {
			inParagraph = false
			continue
		}
		indentCols := leadingIndentCols(line)
		if indentCols >= 4 && !inParagraph && !inList {
			inIndentedCode = true
			continue
		}
		if inIndentedCode {
			if indentCols >= 4 {
				continue
			}
			inIndentedCode = false
		}
		if ch, n, ok := parseOpeningFence(trimmed); ok {
			inFence = true
			fenceChar = ch
			fenceLen = n
			inParagraph = false
			inList = false
			continue
		}
		if label, dest, ok := parseRefDefLine(line); ok {
			if _, exists := refDefs[label]; !exists {
				refDefs[label] = dest
			}
			inParagraph = false
			inList = false
			continue
		}
		if isListItemLine(trimmed) {
			inList = true
			inParagraph = true
		} else {
			if indentCols < 2 {
				inList = false
			}
			inParagraph = !isBlockBoundaryLine(trimmed)
		}
	}

	// Pass 2: scan inline and reference links outside fenced code, indented code blocks,
	// and inline code spans (preserving CommonMark code-span state across paragraph lines).
	var out []BodyLink
	inFence = false
	inParagraph = false
	inList = false
	inIndentedCode = false
	openCodeTicks := 0
	for idx, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		trimmed := strings.TrimSpace(line)
		if inFence {
			if isClosingFence(trimmed, fenceChar, fenceLen) {
				inFence = false
			}
			continue
		}
		if trimmed == "" {
			// Blank line terminates any CommonMark paragraph and code span.
			openCodeTicks = 0
			inParagraph = false
			continue
		}
		indentCols := leadingIndentCols(line)
		if openCodeTicks == 0 && indentCols >= 4 && !inParagraph && !inList {
			inIndentedCode = true
			continue
		}
		if inIndentedCode {
			if indentCols >= 4 {
				continue
			}
			inIndentedCode = false
		}
		if ch, n, ok := parseOpeningFence(trimmed); ok {
			inFence = true
			fenceChar = ch
			fenceLen = n
			openCodeTicks = 0
			inParagraph = false
			inList = false
			continue
		}
		if openCodeTicks == 0 {
			if _, _, ok := parseRefDefLine(line); ok {
				inParagraph = false
				inList = false
				continue
			}
		}
		lineNum := startLineOffset + idx + 1
		scanLineLinks(lines, idx, line, lineNum, refDefs, &openCodeTicks, &out)
		if isListItemLine(trimmed) {
			inList = true
			inParagraph = true
		} else {
			if indentCols < 2 {
				inList = false
			}
			inParagraph = !isBlockBoundaryLine(trimmed)
		}
	}
	return out
}

func leadingIndentCols(line string) int {
	cols := 0
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case ' ':
			cols++
		case '\t':
			cols += 4 - (cols % 4)
		default:
			return cols
		}
	}
	return cols
}

func isListItemLine(trimmed string) bool {
	if len(trimmed) >= 2 && (trimmed[0] == '-' || trimmed[0] == '*' || trimmed[0] == '+') && (trimmed[1] == ' ' || trimmed[1] == '\t') {
		return true
	}
	i := 0
	for i < len(trimmed) && i < 9 && trimmed[i] >= '0' && trimmed[i] <= '9' {
		i++
	}
	if i > 0 && i+1 < len(trimmed) && (trimmed[i] == '.' || trimmed[i] == ')') && (trimmed[i+1] == ' ' || trimmed[i+1] == '\t') {
		return true
	}
	return false
}

func isBlockBoundaryLine(trimmed string) bool {
	if _, _, ok := parseATXHeading(trimmed); ok {
		return true
	}
	return strings.HasPrefix(trimmed, ">")
}

// parseRefDefLine parses a CommonMark link reference definition line:
//
//	[label]: <dest with spaces> "optional title"
//	[label]: dest_no_spaces "optional title"
func parseRefDefLine(line string) (label, dest string, ok bool) {
	if leadingIndentCols(line) >= 4 {
		return "", "", false
	}
	s := strings.TrimLeft(line, " ")
	if !strings.HasPrefix(s, "[") {
		return "", "", false
	}
	closeIdx := findClosingBracket(s, 1)
	if closeIdx < 0 || closeIdx+1 >= len(s) || s[closeIdx+1] != ':' {
		return "", "", false
	}
	lbl := normalizeRefLabel(s[1:closeIdx])
	if lbl == "" {
		return "", "", false
	}
	rest := strings.TrimSpace(s[closeIdx+2:])
	if rest == "" {
		return "", "", false
	}
	if strings.HasPrefix(rest, "<") {
		endAngle := strings.IndexByte(rest[1:], '>')
		if endAngle < 0 {
			return "", "", false
		}
		inner := unescapeCommonMarkDest(strings.TrimSpace(rest[1 : 1+endAngle]))
		if inner == "" {
			return "", "", false
		}
		if strings.ContainsRune(inner, ' ') {
			return lbl, "<" + inner + ">", true
		}
		return lbl, inner, true
	}
	// Unbracketed destination ends at first whitespace.
	end := strings.IndexAny(rest, " \t")
	rawDest := rest
	if end >= 0 {
		rawDest = rest[:end]
	}
	rawDest = unescapeCommonMarkDest(strings.TrimSpace(rawDest))
	if rawDest == "" {
		return "", "", false
	}
	return lbl, rawDest, true
}

func normalizeRefLabel(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

// hasClosingBackticksInParagraph reports whether a matching run of exactly `ticks`
// backticks appears on a subsequent line before the next blank line or fence.
func hasClosingBackticksInParagraph(lines []string, nextIdx, ticks int) bool {
	for j := nextIdx; j < len(lines); j++ {
		l := strings.TrimRight(lines[j], "\r")
		tr := strings.TrimSpace(l)
		if tr == "" {
			return false
		}
		if _, _, ok := parseOpeningFence(tr); ok {
			return false
		}
		if findClosingBackticks(l, 0, ticks) >= 0 {
			return true
		}
	}
	return false
}

func scanLineLinks(lines []string, lineIdx int, line string, lineNum int, refDefs map[string]string, openCodeTicks *int, out *[]BodyLink) {
	n := len(line)
	i := 0
	if *openCodeTicks > 0 {
		closeIdx := findClosingBackticks(line, 0, *openCodeTicks)
		if closeIdx < 0 {
			return
		}
		i = closeIdx + *openCodeTicks
		*openCodeTicks = 0
	}
	for i < n {
		// Skip backslash escapes.
		if line[i] == '\\' && i+1 < n {
			i += 2
			continue
		}
		// Skip inline code spans (`...` or ``...``), including multi-line spans in a paragraph.
		if line[i] == '`' {
			ticks := 0
			for i+ticks < n && line[i+ticks] == '`' {
				ticks++
			}
			closeIdx := findClosingBackticks(line, i+ticks, ticks)
			if closeIdx >= 0 {
				i = closeIdx + ticks
				continue
			}
			if hasClosingBackticksInParagraph(lines, lineIdx+1, ticks) {
				*openCodeTicks = ticks
				return
			}
			i += ticks
			continue
		}
		// Skip image embeds ![alt](img) and wikilinks [[target]] (§6.1).
		if line[i] == '!' && i+1 < n && line[i+1] == '[' {
			i += 2
			continue
		}
		if line[i] == '[' && i+1 < n && line[i+1] == '[' {
			// Skip until closing ]] if present.
			if end := strings.Index(line[i+2:], "]]"); end >= 0 {
				i += 2 + end + 2
				continue
			}
			i += 2
			continue
		}
		if line[i] != '[' {
			i++
			continue
		}

		// Find matching closing `]` (respecting inline code inside link text).
		closeBracket := findClosingBracket(line, i+1)
		if closeBracket < 0 {
			i++
			continue
		}
		labelText := line[i+1 : closeBracket]
		// Skip Markdown footnote markers `[^label]`.
		if strings.HasPrefix(labelText, "^") {
			i = closeBracket + 1
			continue
		}

		after := closeBracket + 1
		if after < n && line[after] == '(' {
			// Inline link `[text](target "optional title")`.
			target, endParen, ok := parseInlineLinkDest(line, after+1)
			if ok {
				if target != "" {
					*out = append(*out, BodyLink{
						Target:  target,
						Line:    lineNum,
						Excerpt: trimExcerpt(line, 160),
					})
				}
				i = endParen + 1
				continue
			}
		} else if after < n && line[after] == '[' {
			// Full or collapsed reference link `[text][ref]` / `[text][]`.
			refEnd := findClosingBracket(line, after+1)
			if refEnd >= 0 {
				refKey := line[after+1 : refEnd]
				if strings.TrimSpace(refKey) == "" {
					refKey = labelText
				}
				if target, ok := refDefs[normalizeRefLabel(refKey)]; ok && target != "" {
					*out = append(*out, BodyLink{
						Target:  target,
						Line:    lineNum,
						Excerpt: trimExcerpt(line, 160),
					})
					i = refEnd + 1
					continue
				}
			}
		} else if len(refDefs) > 0 {
			// Shortcut reference link `[ref]`.
			if target, ok := refDefs[normalizeRefLabel(labelText)]; ok && target != "" {
				*out = append(*out, BodyLink{
					Target:  target,
					Line:    lineNum,
					Excerpt: trimExcerpt(line, 160),
				})
				i = closeBracket + 1
				continue
			}
		}
		i++
	}
}

func findClosingBackticks(s string, start, ticks int) int {
	n := len(s)
	for i := start; i < n; {
		if s[i] != '`' {
			i++
			continue
		}
		run := 0
		for i+run < n && s[i+run] == '`' {
			run++
		}
		if run == ticks {
			return i
		}
		i += run
	}
	return -1
}

func findClosingBracket(s string, start int) int {
	depth := 1
	for i := start; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			continue
		}
		if s[i] == '`' {
			ticks := 0
			for i+ticks < len(s) && s[i+ticks] == '`' {
				ticks++
			}
			if closeIdx := findClosingBackticks(s, i+ticks, ticks); closeIdx >= 0 {
				i = closeIdx + ticks - 1
				continue
			}
		}
		if s[i] == '[' {
			depth++
		} else if s[i] == ']' {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func parseInlineLinkDest(s string, start int) (target string, endParen int, ok bool) {
	i := start
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i >= len(s) {
		return "", 0, false
	}
	var dest string
	if s[i] == '<' {
		endAngle := strings.IndexByte(s[i+1:], '>')
		if endAngle < 0 {
			return "", 0, false
		}
		inner := unescapeCommonMarkDest(strings.TrimSpace(s[i+1 : i+1+endAngle]))
		if strings.ContainsRune(inner, ' ') {
			dest = "<" + inner + ">"
		} else {
			dest = inner
		}
		i = i + 1 + endAngle + 1
	} else {
		destStart := i
		parenDepth := 0
		for i < len(s) {
			c := s[i]
			if c == '\\' && i+1 < len(s) {
				i += 2
				continue
			}
			if c == ' ' || c == '\t' {
				break
			}
			if c == '(' {
				parenDepth++
			} else if c == ')' {
				if parenDepth == 0 {
					break
				}
				parenDepth--
			}
			i++
		}
		dest = unescapeCommonMarkDest(s[destStart:i])
	}
	// Skip optional title until closing ')'.
	for i < len(s) && s[i] != ')' {
		if s[i] == '\\' && i+1 < len(s) {
			i += 2
			continue
		}
		i++
	}
	if i >= len(s) || s[i] != ')' {
		return "", 0, false
	}
	return strings.TrimSpace(dest), i, true
}

func isCommonMarkASCIIPunct(c byte) bool {
	return (c >= '!' && c <= '/') || (c >= ':' && c <= '@') || (c >= '[' && c <= '`') || (c >= '{' && c <= '~')
}

// unescapeCommonMarkDest decodes CommonMark §2.4 backslash escapes of ASCII
// punctuation (e.g. `report\(final\).md` -> `report(final).md`) and §6.2 HTML
// character references (e.g. `sales&amp;costs.md` -> `sales&costs.md`) while
// leaving non-punctuation backslashes (such as literal Windows paths) intact and
// keeping backslash-escaped ampersands (`\&amp;`) literal.
func unescapeCommonMarkDest(s string) string {
	hasBackslash := strings.IndexByte(s, '\\') >= 0
	hasAmp := strings.IndexByte(s, '&') >= 0
	if !hasBackslash && !hasAmp {
		return s
	}
	if !hasBackslash {
		return html.UnescapeString(s)
	}
	var b strings.Builder
	b.Grow(len(s))
	segStart := 0
	flush := func(end int) {
		if end <= segStart {
			return
		}
		seg := s[segStart:end]
		if hasAmp && strings.IndexByte(seg, '&') >= 0 {
			b.WriteString(html.UnescapeString(seg))
		} else {
			b.WriteString(seg)
		}
	}
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) && isCommonMarkASCIIPunct(s[i+1]) {
			flush(i)
			b.WriteByte(s[i+1])
			i++
			segStart = i + 1
		}
	}
	flush(len(s))
	return b.String()
}

func trimExcerpt(line string, maxRunes int) string {
	s := strings.TrimSpace(line)
	if len(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return strings.TrimSpace(string(runes[:maxRunes]))
}

// BuildBundleEdges extracts deduplicated OKF §6.4 bundle edges (and `okf_index_link`
// edges for RoleBundleIndex/RoleSubIndex) from a parsed document and its Markdown body.
// Any link or path field attempting to escape the bundle root is returned as a
// LevelWarning Finding and is NEVER emitted as a BundleEdge.
func BuildBundleEdges(
	doc *ParsedDocument,
	body string,
	bodyStartLine int,
	bundleInfo BundleInfo,
	existsInRepo func(repoRelPath string) bool,
) ([]BundleEdge, []Finding) {
	if doc == nil {
		return nil, nil
	}
	if doc.Role != RoleConcept && doc.Role != RoleBundleIndex && doc.Role != RoleSubIndex {
		return nil, nil
	}

	var edges []BundleEdge
	var findings []Finding
	seen := make(map[string]struct{})
	addTarget := func(kind, rawTarget string, line int, excerpt string, allowV02 bool) {
		res := ResolveInBundleTarget(doc.BundleRoot, doc.RelPath, rawTarget, allowV02, existsInRepo)
		if res.EscapedBundleRoot {
			findings = append(findings, Finding{
				Path:    doc.RelPath,
				Line:    line,
				Level:   LevelWarning,
				Code:    "W117",
				Message: fmt.Sprintf("target %q escapes OKF bundle root %q (OKF §6)", rawTarget, doc.BundleRoot),
			})
			return
		}
		if res.Kind != TargetInBundle || res.RepoRelPath == "" || res.RepoRelPath == doc.RelPath {
			return
		}
		dedupKey := kind + "\x00" + res.RepoRelPath
		if _, dup := seen[dedupKey]; dup {
			return
		}
		seen[dedupKey] = struct{}{}
		edges = append(edges, BundleEdge{
			SourcePath: doc.RelPath,
			TargetPath: res.RepoRelPath,
			Kind:       kind,
			Line:       line,
			Excerpt:    excerpt,
			RawTarget:  rawTarget,
		})
	}

	// Body links (§6.1 for concepts; okf_index_link for index.md).
	linkKind := EdgeKindLink
	if doc.Role == RoleBundleIndex || doc.Role == RoleSubIndex {
		linkKind = EdgeKindIndexLink
	}
	for _, bl := range ExtractBodyLinks(body, bodyStartLine) {
		addTarget(linkKind, bl.Target, bl.Line, bl.Excerpt, false)
	}

	if doc.Role != RoleConcept {
		return edges, findings
	}

	// Frontmatter §6.2 path fields -> §6.4 bundle graph edges.
	v02 := bundleInfo.AllowV02RootFallback()
	if doc.Resource != "" {
		addTarget(EdgeKindResource, doc.Resource, 1, "resource: "+doc.Resource, v02)
	}
	for _, src := range doc.Sources {
		if src.Resource != "" {
			addTarget(EdgeKindSource, src.Resource, 1, "source: "+src.Resource, v02)
		}
	}
	if doc.ComputationPath != "" {
		addTarget(EdgeKindComputation, doc.ComputationPath, 1, "computation: "+doc.ComputationPath, v02)
	}
	if doc.ExecutorResource != "" {
		addTarget(EdgeKindExecutor, doc.ExecutorResource, 1, "executor: "+doc.ExecutorResource, v02)
	}
	if doc.AttesterResource != "" {
		addTarget(EdgeKindAttester, doc.AttesterResource, 1, "attester: "+doc.AttesterResource, v02)
	}
	if doc.Status == "deprecated" && doc.SupersededBy != "" {
		addTarget(EdgeKindSupersededBy, doc.SupersededBy, 1, "superseded_by: "+doc.SupersededBy, v02)
	}

	return edges, findings
}
