package search

import (
	"context"
	"encoding/json"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
)

func hasFileListFilter(opts CodeOptions) bool {
	return strings.TrimSpace(opts.PathPrefix) != "" ||
		strings.TrimSpace(opts.PathGlob) != "" ||
		strings.TrimSpace(opts.TopDir) != "" ||
		strings.TrimSpace(opts.SubDir) != "" ||
		strings.TrimSpace(opts.Ext) != "" ||
		strings.TrimSpace(opts.Lang) != "" ||
		strings.TrimSpace(opts.Path) != ""
}

// matchPathGlob matches relPath against one or more comma- or pipe-separated
// glob/substring patterns (case-insensitive, slash-normalized).
func matchPathGlob(relPath, pattern string) bool {
	pattern = strings.TrimSpace(pattern)
	if pattern == "" {
		return true
	}
	p := strings.ToLower(filepath.ToSlash(relPath))
	base := path.Base(p)
	for _, raw := range strings.FieldsFunc(pattern, func(r rune) bool { return r == ',' || r == '|' }) {
		pat := strings.ToLower(strings.TrimSpace(raw))
		if pat == "" {
			continue
		}
		if !strings.ContainsAny(pat, "*?") {
			if strings.Contains(p, pat) {
				return true
			}
			continue
		}
		// Collapse "**" to "*" so single wildcard matcher handles cross-directory globs cleanly.
		for strings.Contains(pat, "**") {
			pat = strings.ReplaceAll(pat, "**", "*")
		}
		if !strings.Contains(pat, "/") {
			if wildcardMatch(pat, base) || wildcardMatch(pat, p) {
				return true
			}
		} else if wildcardMatch(pat, p) {
			return true
		}
	}
	return false
}

func wildcardMatch(pat, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pat) && (pat[pi] == '?' || pat[pi] == s[si]) {
			pi++
			si++
		} else if pi < len(pat) && pat[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(pat) && pat[pi] == '*' {
		pi++
	}
	return pi == len(pat)
}

func filterHitsByPathGlob(hits []Hit, pattern string, limit int) []Hit {
	if strings.TrimSpace(pattern) == "" {
		return hits
	}
	out := make([]Hit, 0, len(hits))
	for _, h := range hits {
		if matchPathGlob(h.Path, pattern) {
			out = append(out, h)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	for i := range out {
		out[i].Rank = i + 1
	}
	return out
}

func (e *Engine) listCodeFiles(ctx context.Context, opts CodeOptions, start time.Time) (Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	topK := opts.TopK
	if topK <= 0 {
		topK = 50
	}
	if topK > 100 {
		topK = 100
	}

	var ov *commitOverlay
	if strings.TrimSpace(opts.Ref) != "" {
		var ovErr error
		ov, ovErr = e.resolveCommitOverlay(ctx, opts.Ref)
		if ovErr != nil {
			return Response{}, ovErr
		}
	}

	exactPath := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(opts.Path)), "/")
	pathPrefix := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(opts.PathPrefix)), "/")
	topDir := strings.Trim(filepath.ToSlash(strings.TrimSpace(opts.TopDir)), "/")
	subDir := strings.Trim(filepath.ToSlash(strings.TrimSpace(opts.SubDir)), "/")
	extFilter := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Ext), "."))
	langFilter := strings.ToLower(strings.TrimSpace(opts.Lang))
	globFilter := strings.TrimSpace(opts.PathGlob)

	seekPrefix := ""
	switch {
	case exactPath != "":
		seekPrefix = exactPath
	case pathPrefix != "":
		seekPrefix = pathPrefix
	case subDir != "" && subDir != ".":
		seekPrefix = subDir + "/"
	case topDir != "" && topDir != ".":
		seekPrefix = topDir + "/"
	}

	var afterID []byte
	canSeekStop := false
	if seekPrefix != "" && !strings.ContainsAny(seekPrefix, "%#") && seekPrefix[len(seekPrefix)-1] > 0 {
		afterID = make([]byte, len(seekPrefix)+4)
		copy(afterID, seekPrefix)
		afterID[len(seekPrefix)-1] = seekPrefix[len(seekPrefix)-1] - 1
		afterID[len(seekPrefix)] = 0xff
		afterID[len(seekPrefix)+1] = 0xff
		afterID[len(seekPrefix)+2] = 0xff
		afterID[len(seekPrefix)+3] = 0xff
		canSeekStop = true
	}

	matchesPathFilters := func(p string) bool {
		if exactPath != "" && p != exactPath {
			return false
		}
		if pathPrefix != "" && !strings.HasPrefix(p, pathPrefix) {
			return false
		}
		if opts.ExcludeTests && isTestSourcePath(p) {
			return false
		}
		if globFilter != "" && !matchPathGlob(p, globFilter) {
			return false
		}
		return true
	}

	matchesMetaFilters := func(ext, lang, td, sd string) bool {
		if extFilter != "" && strings.ToLower(strings.TrimPrefix(ext, ".")) != extFilter {
			return false
		}
		if langFilter != "" && strings.ToLower(lang) != langFilter {
			return false
		}
		if topDir != "" && td != topDir {
			return false
		}
		if subDir != "" && sd != subDir {
			return false
		}
		return true
	}

	matchedSet := make(map[string]struct{}, topK*2)
	matched := make([]string, 0, topK*2)
	addPath := func(p string) {
		if _, dup := matchedSet[p]; dup {
			return
		}
		matchedSet[p] = struct{}{}
		matched = append(matched, p)
	}

	if e != nil && e.store != nil && e.store.RepoFilesMeta != nil {
		const pageSize = 4096
		curAfter := afterID
		stopEarly := false
		for !stopEarly {
			if err := ctx.Err(); err != nil {
				return Response{}, err
			}
			var lastID []byte
			more, err := e.store.RepoFilesMeta.ScanDocumentsAfterFunc(curAfter, pageSize, func(rec collections.DocumentRecord) (bool, error) {
				lastID = append(lastID[:0], rec.ID...)
				rawID := string(rec.ID)
				if canSeekStop && !strings.ContainsAny(rawID, "%") && !strings.HasPrefix(rawID, seekPrefix) && rawID > seekPrefix {
					stopEarly = true
					return false, nil
				}
				p := decodeParentID(rawID)
				if ov != nil && !ov.isFastPath() {
					if _, masked := ov.MaskedPaths[p]; masked {
						return true, nil
					}
				}
				if !matchesPathFilters(p) {
					return true, nil
				}
				var meta struct {
					SkippedReason string `json:"skipped_reason"`
					Ext           string `json:"ext"`
					Lang          string `json:"lang"`
					TopDir        string `json:"top_dir"`
					SubDir        string `json:"sub_dir"`
				}
				if err := json.Unmarshal(rec.Document, &meta); err != nil {
					return true, nil
				}
				if meta.SkippedReason != "" {
					return true, nil
				}
				if !matchesMetaFilters(meta.Ext, meta.Lang, meta.TopDir, meta.SubDir) {
					return true, nil
				}
				addPath(p)
				return true, nil
			})
			if err != nil {
				return Response{}, err
			}
			if !more || len(lastID) == 0 {
				break
			}
			curAfter = append(curAfter[:0], lastID...)
		}
	}

	if ov != nil && !ov.isFastPath() {
		for p, f := range ov.Files {
			if f == nil || f.Status != "indexed" {
				continue
			}
			if !matchesPathFilters(p) {
				continue
			}
			if !matchesMetaFilters(f.Ext, f.Lang, f.TopDir, f.SubDir) {
				continue
			}
			addPath(p)
		}
	}

	sort.Slice(matched, func(i, j int) bool {
		ti, tj := isTestSourcePath(matched[i]), isTestSourcePath(matched[j])
		if ti != tj {
			return !ti
		}
		gi, gj := isGeneratedCodePath(matched[i]), isGeneratedCodePath(matched[j])
		if gi != gj {
			return !gi
		}
		if globFilter != "" {
			bi, bj := len(path.Base(matched[i])), len(path.Base(matched[j]))
			if bi != bj {
				return bi < bj
			}
		} else {
			di, dj := strings.Count(matched[i], "/"), strings.Count(matched[j], "/")
			if di != dj {
				return di < dj
			}
		}
		return matched[i] < matched[j]
	})
	if len(matched) > topK {
		matched = matched[:topK]
	}

	hits := make([]Hit, len(matched))
	for i, p := range matched {
		hits[i] = Hit{
			Rank:   i + 1,
			Source: "repo",
			Path:   p,
		}
	}
	snap := e.currentSnapshot()
	if ov != nil {
		snap = ov.stampSnapshot(snap)
	}
	return Response{
		Query:     globFilter,
		Mode:      "files",
		ElapsedMs: float64(time.Since(start).Microseconds()) / 1000.0,
		Snapshot:  snap,
		Hits:      hits,
	}, nil
}
