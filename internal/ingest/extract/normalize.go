package extract

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// NormalizePageText applies deterministic PDF text cleanup:
//   - normalizes line endings (\r\n / \r -> \n)
//   - expands Unicode typographic ligatures and NFKC compatibility whitespace/ASCII
//   - strips soft hyphens and zero-width characters
//   - joins line-wrapped hyphenated words ("algo-\nrithm" -> "algorithm") outside
//     fenced code blocks and display math
//   - trims trailing line spaces and collapses runs of >2 blank lines
func NormalizePageText(raw string) string {
	if raw == "" {
		return ""
	}
	compat := normalizeCompatRunes(raw)
	dehyph := dehyphenateLines(compat)
	return collapseBlankLines(dehyph)
}

func normalizeCompatRunes(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == '\r' {
			if i+1 < len(s) && s[i+1] == '\n' {
				i += 2
			} else {
				i++
			}
			b.WriteByte('\n')
			continue
		}
		if s[i] < utf8.RuneSelf {
			b.WriteByte(s[i])
			i++
			continue
		}
		r, sz := utf8.DecodeRuneInString(s[i:])
		i += sz
		switch r {
		case '\uFB00':
			b.WriteString("ff")
		case '\uFB01':
			b.WriteString("fi")
		case '\uFB02':
			b.WriteString("fl")
		case '\uFB03':
			b.WriteString("ffi")
		case '\uFB04':
			b.WriteString("ffl")
		case '\uFB05', '\uFB06':
			b.WriteString("st")
		case '\u0132':
			b.WriteString("IJ")
		case '\u0133':
			b.WriteString("ij")
		case '\u00AD', '\u200B', '\u200C', '\u200D', '\uFEFF':
			// Strip soft hyphens, zero-width spaces/joiners, and BOM.
		case '\u00A0', '\u1680', '\u2000', '\u2001', '\u2002', '\u2003',
			'\u2004', '\u2005', '\u2006', '\u2007', '\u2008', '\u2009',
			'\u200A', '\u202F', '\u205F', '\u3000':
			b.WriteByte(' ')
		default:
			// Fullwidth ASCII variants (U+FF01..U+FF5E -> '!'..'~').
			if r >= 0xFF01 && r <= 0xFF5E {
				b.WriteByte(byte(r - 0xFF00 + 0x20))
			} else if r == utf8.RuneError && sz == 1 {
				b.WriteByte(' ')
			} else {
				b.WriteRune(r)
			}
		}
	}
	return b.String()
}

func dehyphenateLines(s string) string {
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	inFence := false
	inDollarMath := false
	inBracketMath := false

	for i := 0; i < len(lines); i++ {
		line := strings.TrimRight(lines[i], " \t")
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			inFence = !inFence
			out = append(out, line)
			continue
		}
		if !inFence && !inBracketMath && strings.HasPrefix(trimmed, "$$") {
			if !strings.Contains(trimmed[2:], "$$") {
				inDollarMath = !inDollarMath
			}
			out = append(out, line)
			continue
		}
		if !inFence && !inDollarMath {
			if inBracketMath {
				if strings.Contains(trimmed, `\]`) {
					inBracketMath = false
				}
				out = append(out, line)
				continue
			}
			if strings.HasPrefix(trimmed, `\[`) {
				if !strings.Contains(trimmed[2:], `\]`) {
					inBracketMath = true
				}
				out = append(out, line)
				continue
			}
		}
		if !inFence && !inDollarMath && !inBracketMath && len(out) > 0 {
			prev := out[len(out)-1]
			if shouldJoinHyphenated(prev, trimmed) {
				out[len(out)-1] = prev[:len(prev)-1] + trimmed
				continue
			}
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

// shouldJoinHyphenated reports whether prev ends with a soft line-wrap hyphen
// ("<>=2 letters>-") and nextTrimmed starts with a lowercase letter.
func shouldJoinHyphenated(prev, nextTrimmed string) bool {
	if len(prev) < 3 || prev[len(prev)-1] != '-' {
		return false
	}
	if nextTrimmed == "" {
		return false
	}
	// Do not de-hyphenate double hyphens ("--") or bullet/heading prefixes.
	if prev[len(prev)-2] == '-' {
		return false
	}
	// Require at least two letters immediately preceding the trailing hyphen.
	body := prev[:len(prev)-1]
	r1, sz1 := utf8.DecodeLastRuneInString(body)
	if !unicode.IsLetter(r1) {
		return false
	}
	r2, _ := utf8.DecodeLastRuneInString(body[:len(body)-sz1])
	if !unicode.IsLetter(r2) {
		return false
	}
	// Require the continuation line to begin with a lowercase letter.
	nextFirst, _ := utf8.DecodeRuneInString(nextTrimmed)
	return unicode.IsLower(nextFirst)
}

func collapseBlankLines(s string) string {
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	blankRun := 0
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			blankRun++
			if blankRun <= 1 {
				out = append(out, "")
			}
			continue
		}
		blankRun = 0
		out = append(out, line)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

// NormalizeDocPages normalizes every page's text and, for documents with at
// least 5 pages, strips repeating running headers and footers while leaving
// ExtractedPage.PageNum and ExtractedPage.PageLabel intact.
func NormalizeDocPages(pages []ExtractedPage) []ExtractedPage {
	if len(pages) == 0 {
		return nil
	}
	out := make([]ExtractedPage, len(pages))
	for i, p := range pages {
		cp := p
		cp.Text = NormalizePageText(p.Text)
		out[i] = cp
	}
	if len(out) < 5 {
		return out
	}

	headerCounts := make(map[string]int, len(out))
	footerCounts := make(map[string]int, len(out))
	nonEmptyPages := 0
	firstLines := make([]string, len(out))
	lastLines := make([]string, len(out))

	for i := range out {
		if out[i].Text == "" {
			continue
		}
		nonEmptyPages++
		lines := strings.Split(out[i].Text, "\n")
		first := firstNonEmptyLine(lines)
		last := lastNonEmptyLine(lines)
		if first != "" && !isMarkdownHeadingLine(first) {
			if key := runningBannerKey(first); key != "" {
				firstLines[i] = key
				headerCounts[key]++
			}
		}
		if last != "" && len(lines) > 1 && !isMarkdownHeadingLine(last) {
			if key := runningBannerKey(last); key != "" {
				lastLines[i] = key
				footerCounts[key]++
			}
		}
	}
	if nonEmptyPages < 5 {
		return out
	}

	// Require a candidate running header/footer to appear on at least 60% of
	// non-empty pages (minimum 3 pages) so unique titles/captions are never stripped.
	threshold := (nonEmptyPages*3 + 4) / 5
	if threshold < 3 {
		threshold = 3
	}

	for i := range out {
		if out[i].Text == "" {
			continue
		}
		stripHeader := firstLines[i] != "" && headerCounts[firstLines[i]] >= threshold
		stripFooter := lastLines[i] != "" && footerCounts[lastLines[i]] >= threshold
		if !stripHeader && !stripFooter {
			continue
		}
		lines := strings.Split(out[i].Text, "\n")
		if stripHeader {
			for idx := 0; idx < len(lines); idx++ {
				if strings.TrimSpace(lines[idx]) != "" {
					lines = lines[idx+1:]
					break
				}
			}
		}
		if stripFooter {
			for idx := len(lines) - 1; idx >= 0; idx-- {
				if strings.TrimSpace(lines[idx]) != "" {
					lines = lines[:idx]
					break
				}
			}
		}
		out[i].Text = collapseBlankLines(strings.Join(lines, "\n"))
	}
	return out
}

func firstNonEmptyLine(lines []string) string {
	for _, l := range lines {
		if t := strings.TrimSpace(l); t != "" {
			return t
		}
	}
	return ""
}

func lastNonEmptyLine(lines []string) string {
	for i := len(lines) - 1; i >= 0; i-- {
		if t := strings.TrimSpace(lines[i]); t != "" {
			return t
		}
	}
	return ""
}

func isMarkdownHeadingLine(line string) bool {
	return strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "## ") || strings.HasPrefix(line, "### ")
}

// runningBannerKey normalizes a candidate running header/footer line by
// replacing digit runs with '#' and collapsing whitespace. Returns "" if the
// line is too long (>160 runes) or contains fewer than 3 letters (preventing
// bare page numbers or horizontal rules from being treated as running banners).
func runningBannerKey(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > 160 {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	letters := 0
	inDigits := false
	inSpace := false
	for _, r := range trimmed {
		switch {
		case unicode.IsDigit(r):
			if !inDigits {
				b.WriteByte('#')
				inDigits = true
			}
			inSpace = false
		case unicode.IsSpace(r):
			inDigits = false
			if !inSpace && b.Len() > 0 {
				b.WriteByte(' ')
				inSpace = true
			}
		default:
			inDigits = false
			inSpace = false
			if unicode.IsLetter(r) {
				letters++
			}
			b.WriteRune(unicode.ToLower(r))
		}
	}
	if letters < 3 {
		return ""
	}
	return strings.TrimSpace(b.String())
}
