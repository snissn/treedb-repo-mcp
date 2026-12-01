package search

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"

	"github.com/snissn/treedb-repo-mcp/internal/store"
)

const (
	textHotMaxCandidates   = 2048
	textBodyLRUMaxItems    = 2048
	textBodyLRUMaxBytes    = 16 << 20
	compoundIdentPrefix    = "id\x00"
	compoundIdentMinLen    = 6
	compoundIdentMaxStackB = 128
)

type postingSpan struct {
	off uint32
	len uint32
}

type textHotDoc struct {
	idOff        uint32
	idLen        uint16
	path         string
	topDir       string
	ext          string
	lang         string
	title        string
	heading      string
	startLine    int
	endLine      int
	chunkOrdinal int
	chunkCount   int
	updatedAt    int64
	docLen       uint32
}

type textHotIndex struct {
	gen          uint64
	baseHeadSHA  string
	baseSyncedAt time.Time
	docs         []textHotDoc
	idArena      []byte
	postings     []uint32
	terms        map[string]postingSpan
	avgDocLen    float64
	docCount     uint32
	bodyCache    *textBodyLRU
}

type textBodyLRUEntry struct {
	docID uint32
	body  string
}

type textBodyLRU struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int
	curBytes   int
	ll         *list.List
	entries    map[uint32]*list.Element
}

func newTextBodyLRU(maxEntries, maxBytes int) *textBodyLRU {
	return &textBodyLRU{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ll:         list.New(),
		entries:    make(map[uint32]*list.Element, min(maxEntries, 256)),
	}
}

func (c *textBodyLRU) get(docID uint32) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[docID]; ok {
		c.ll.MoveToFront(elem)
		return elem.Value.(*textBodyLRUEntry).body, true
	}
	return "", false
}

func (c *textBodyLRU) put(docID uint32, body string) {
	if c == nil || len(body) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[docID]; ok {
		ent := elem.Value.(*textBodyLRUEntry)
		c.curBytes -= len(ent.body)
		ent.body = body
		c.curBytes += len(body)
		c.ll.MoveToFront(elem)
	} else {
		ent := &textBodyLRUEntry{docID: docID, body: body}
		elem := c.ll.PushFront(ent)
		c.entries[docID] = elem
		c.curBytes += len(body)
	}
	for len(c.entries) > c.maxEntries || c.curBytes > c.maxBytes {
		back := c.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*textBodyLRUEntry)
		c.ll.Remove(back)
		delete(c.entries, ent.docID)
		c.curBytes -= len(ent.body)
	}
}

// EnableTextCache enables the lazy in-memory hot inverted index for RepoChunks
// PhraseSearch on this Engine. Intended for long-lived daemon engines; one-shot
// read-only CLI opens should leave it disabled to avoid full-collection scan
// cost on cold runs.
func (e *Engine) EnableTextCache() {
	if e == nil {
		return
	}
	e.textCacheEnabled.Store(true)
}

// InvalidateTextCache increments the text cache generation counter and drops
// any published hot index snapshot so subsequent PhraseSearch queries rebuild
// lazily and in-flight builds from earlier generations are discarded.
func (e *Engine) InvalidateTextCache() {
	if e == nil {
		return
	}
	e.textCacheGen.Add(1)
	e.textCacheMu.Lock()
	e.textCache = nil
	e.textCacheMu.Unlock()
}

// RefreshTextCacheWatermark updates the cached hot text index's sync watermark
// after a no-op repository sync that only advanced SyncedAt while HeadSHA
// stayed unchanged. Clones the small header struct so concurrent readers remain
// race-free and the cache stays warm for subsequent --ref queries.
func (e *Engine) RefreshTextCacheWatermark(headSHA string, syncedAt time.Time) {
	if e == nil {
		return
	}
	headSHA = strings.TrimSpace(headSHA)
	e.textCacheMu.Lock()
	idx := e.textCache
	if idx != nil && headSHA != "" && idx.baseHeadSHA == headSHA {
		cp := *idx
		cp.baseSyncedAt = syncedAt
		e.textCache = &cp
		e.textCacheMu.Unlock()
		return
	}
	e.textCacheMu.Unlock()
	if idx != nil {
		e.InvalidateTextCache()
	}
}

func (e *Engine) getOrBuildTextCache(ctx context.Context) (*textHotIndex, error) {
	if e == nil || !e.textCacheEnabled.Load() || e.store == nil || e.store.RepoChunks == nil {
		return nil, nil
	}
	gen := e.textCacheGen.Load()
	e.textCacheMu.RLock()
	idx := e.textCache
	e.textCacheMu.RUnlock()
	if idx != nil && idx.gen == gen {
		return idx, nil
	}

	e.textBuildMu.Lock()
	defer e.textBuildMu.Unlock()

	genBefore := e.textCacheGen.Load()
	e.textCacheMu.RLock()
	idx = e.textCache
	e.textCacheMu.RUnlock()
	if idx != nil && idx.gen == genBefore {
		return idx, nil
	}

	built, err := buildTextHotIndex(ctx, e.store, genBefore)
	if err != nil {
		return nil, err
	}
	if built == nil {
		return nil, nil
	}

	e.textCacheMu.Lock()
	if e.textCacheGen.Load() == genBefore {
		e.textCache = built
		e.textCacheMu.Unlock()
		return built, nil
	}
	e.textCacheMu.Unlock()

	// Generation changed while scanning RepoChunks; discard stale snapshot
	// and let the caller fall back to the uncached DB path.
	return nil, nil
}

func isASCIIUpper(b byte) bool { return b >= 'A' && b <= 'Z' }
func isASCIILower(b byte) bool { return b >= 'a' && b <= 'z' }
func isASCIIDigit(b byte) bool { return b >= '0' && b <= '9' }
func isASCIIAlpha(b byte) bool { return isASCIIUpper(b) || isASCIILower(b) }
func isASCIIAlnum(b byte) bool { return isASCIIAlpha(b) || isASCIIDigit(b) }
func isIdentStart(b byte) bool { return isASCIIAlpha(b) || b == '_' }
func isIdentCont(b byte) bool  { return isASCIIAlnum(b) || b == '_' }

func toLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func isPureASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// isCompoundASCIIIdent reports whether s is a single ASCII identifier of length
// >= compoundIdentMinLen that contains an internal '_' or camelCase/digit
// transition (meaning the code analyzer splits it into >= 2 subtokens).
func isCompoundASCIIIdent(s string) bool {
	n := len(s)
	if n < compoundIdentMinLen || !isIdentStart(s[0]) {
		return false
	}
	hasBoundary := false
	for i := 0; i < n; i++ {
		c := s[i]
		if !isIdentCont(c) {
			return false
		}
		if i > 0 && !hasBoundary {
			prev := s[i-1]
			if c == '_' && i < n-1 && isASCIIAlnum(prev) && isASCIIAlnum(s[i+1]) {
				hasBoundary = true
			} else if isASCIILower(prev) && isASCIIUpper(c) {
				hasBoundary = true
			} else if i+1 < n && isASCIIUpper(prev) && isASCIIUpper(c) && isASCIILower(s[i+1]) {
				hasBoundary = true
			} else if (isASCIIAlpha(prev) && isASCIIDigit(c)) || (isASCIIDigit(prev) && isASCIIAlpha(c)) {
				hasBoundary = true
			}
		}
	}
	return hasBoundary
}

// indexCompoundIdents scans text for ASCII compound identifiers (len >= 6 with
// an internal '_' or camelCase/digit transition) and records docID under
// "id\x00" + lower(ident) in termPostings with zero allocations on hits.
func indexCompoundIdents(docID uint32, text string, termPostings map[string][]uint32) {
	n := len(text)
	var stackBuf [len(compoundIdentPrefix) + compoundIdentMaxStackB]byte
	copy(stackBuf[:len(compoundIdentPrefix)], compoundIdentPrefix)
	i := 0
	for i < n {
		if !isIdentStart(text[i]) {
			i++
			continue
		}
		start := i
		i++
		for i < n && isIdentCont(text[i]) {
			i++
		}
		identLen := i - start
		if identLen < compoundIdentMinLen || identLen > compoundIdentMaxStackB {
			continue
		}
		ident := text[start:i]
		if !isCompoundASCIIIdent(ident) {
			continue
		}
		keyLen := len(compoundIdentPrefix) + identLen
		for k := 0; k < identLen; k++ {
			stackBuf[len(compoundIdentPrefix)+k] = toLowerASCII(ident[k])
		}
		keyBytes := stackBuf[:keyLen]
		if list, exists := termPostings[string(keyBytes)]; exists {
			if len(list) == 0 || list[len(list)-1] != docID {
				termPostings[string(keyBytes)] = append(list, docID)
			}
		} else {
			termPostings[string(keyBytes)] = []uint32{docID}
		}
	}
}

func buildTextHotIndex(ctx context.Context, st *store.Store, gen uint64) (*textHotIndex, error) {
	if st == nil || st.RepoChunks == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	col := st.RepoChunks
	spec := st.TextAnalyzerFor(col)
	headBefore, syncedBefore, okBefore := readRepoSyncWatermark(st)

	internMap := make(map[string]string, 1024)
	intern := func(s string) string {
		if s == "" {
			return ""
		}
		if v, ok := internMap[s]; ok {
			return v
		}
		internMap[s] = s
		return s
	}

	var docs []textHotDoc
	var idArena []byte
	termPostings := make(map[string][]uint32, 4096)
	var totalDocLen uint64
	docsScanned := 0

	addFieldTokens := func(docID uint32, text string) uint32 {
		if text == "" {
			return 0
		}
		toks, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, text)
		if err != nil || len(toks) == 0 {
			return 0
		}
		for _, tk := range toks {
			list := termPostings[tk.Term]
			if len(list) == 0 || list[len(list)-1] != docID {
				termPostings[tk.Term] = append(list, docID)
			}
		}
		indexCompoundIdents(docID, text, termPostings)
		return uint32(len(toks))
	}

	truncated, err := col.ScanDocumentsFunc(math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
		docsScanned++
		if docsScanned&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if len(rec.Document) == 0 || len(rec.ID) > math.MaxUint16 {
			return true, nil
		}
		var d repoChunkDoc
		if json.Unmarshal(rec.Document, &d) != nil {
			return true, nil
		}

		docID := uint32(len(docs))
		var docLen uint32
		// Match store.go ColRepoChunks TextIndexName fields exactly:
		// title, heading, path, body.
		docLen += addFieldTokens(docID, d.Title)
		docLen += addFieldTokens(docID, d.Heading)
		docLen += addFieldTokens(docID, d.Path)
		docLen += addFieldTokens(docID, d.Body)
		totalDocLen += uint64(docLen)

		path := intern(d.Path)
		idOff := uint32(len(idArena))
		idArena = append(idArena, rec.ID...)

		docs = append(docs, textHotDoc{
			idOff:        idOff,
			idLen:        uint16(len(rec.ID)),
			path:         path,
			topDir:       intern(d.Meta.TopDir),
			ext:          intern(strings.ToLower(strings.TrimPrefix(strings.TrimSpace(d.Meta.Ext), "."))),
			lang:         intern(d.Meta.Lang),
			title:        intern(d.Title),
			heading:      d.Heading,
			startLine:    d.Meta.StartLine,
			endLine:      d.Meta.EndLine,
			chunkOrdinal: d.ChunkOrdinal,
			chunkCount:   d.Meta.ChunkCount,
			updatedAt:    d.Meta.UpdatedAt,
			docLen:       docLen,
		})
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, nil
	}

	headAfter, syncedAfter, okAfter := readRepoSyncWatermark(st)
	if okBefore != okAfter || headBefore != headAfter || !syncedBefore.Equal(syncedAfter) {
		return nil, nil
	}

	totalPostings := 0
	for _, list := range termPostings {
		totalPostings += len(list)
	}
	postings := make([]uint32, totalPostings)
	terms := make(map[string]postingSpan, len(termPostings))
	off := uint32(0)
	for term, list := range termPostings {
		n := uint32(len(list))
		copy(postings[off:off+n], list)
		terms[term] = postingSpan{off: off, len: n}
		off += n
	}
	// Release temporary build maps eagerly so GC can reclaim them promptly.
	termPostings = nil
	internMap = nil

	avgDocLen := 1.0
	if len(docs) > 0 && totalDocLen > 0 {
		avgDocLen = float64(totalDocLen) / float64(len(docs))
	}

	return &textHotIndex{
		gen:          gen,
		baseHeadSHA:  headBefore,
		baseSyncedAt: syncedBefore,
		docs:         docs,
		idArena:      idArena,
		postings:     postings,
		terms:        terms,
		avgDocLen:    avgDocLen,
		docCount:     uint32(len(docs)),
		bodyCache:    newTextBodyLRU(textBodyLRUMaxItems, textBodyLRUMaxBytes),
	}, nil
}

func (idx *textHotIndex) docIDBytes(doc *textHotDoc) []byte {
	end := doc.idOff + uint32(doc.idLen)
	return idx.idArena[doc.idOff:end:end]
}

func (idx *textHotIndex) postingSlice(span postingSpan) []uint32 {
	end := span.off + span.len
	return idx.postings[span.off:end:end]
}

// intersectSortedUint32 intersects two sorted unique uint32 slices into dst.
// Uses galloping search when the slices differ in length by more than 8x, and
// a linear two-pointer merge otherwise.
func intersectSortedUint32(a, b, dst []uint32) []uint32 {
	dst = dst[:0]
	if len(a) == 0 || len(b) == 0 {
		return dst
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(b) > len(a)*8 {
		pos := 0
		for _, target := range a {
			if pos >= len(b) {
				break
			}
			// Exponential gallop forward in b starting at pos.
			if b[pos] < target {
				step := 1
				lo := pos
				hi := pos + step
				for hi < len(b) && b[hi] < target {
					lo = hi
					step <<= 1
					hi = pos + step
				}
				if hi >= len(b) {
					hi = len(b) - 1
				}
				// Binary search in b[lo..hi].
				l, r := lo, hi
				for l <= r {
					mid := l + (r-l)/2
					if b[mid] < target {
						l = mid + 1
					} else {
						r = mid - 1
					}
				}
				pos = l
			}
			if pos < len(b) && b[pos] == target {
				dst = append(dst, target)
				pos++
			}
		}
		return dst
	}
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va == vb {
			dst = append(dst, va)
			i++
			j++
		} else if va < vb {
			i++
		} else {
			j++
		}
	}
	return dst
}

// indexASCIIFold returns the first byte index of ASCII needle in haystack
// using zero-alloc ASCII case folding, or -1 if not found. Caller must ensure
// needle is non-empty and pure ASCII.
func indexASCIIFold(haystack, needle string) int {
	nLen := len(needle)
	hLen := len(haystack)
	if nLen == 0 || nLen > hLen {
		return -1
	}
	firstLo := toLowerASCII(needle[0])
	firstHi := firstLo
	if firstLo >= 'a' && firstLo <= 'z' {
		firstHi = firstLo - ('a' - 'A')
	}
	limit := hLen - nLen
	for i := 0; i <= limit; i++ {
		c := haystack[i]
		if c != firstLo && c != firstHi {
			continue
		}
		match := true
		for j := 1; j < nLen; j++ {
			if toLowerASCII(haystack[i+j]) != toLowerASCII(needle[j]) {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

// indexASCIIFoldBoundary finds the first case-insensitive ASCII occurrence of
// needle in haystack that starts and ends on a token/camelCase boundary so
// partial-word matches (e.g. "value log" inside "revalue logging") are skipped.
func indexASCIIFoldBoundary(haystack, needle string) int {
	nLen := len(needle)
	if nLen == 0 || nLen > len(haystack) || !isPureASCII(needle) {
		return -1
	}
	offset := 0
	for offset+nLen <= len(haystack) {
		rel := indexASCIIFold(haystack[offset:], needle)
		if rel < 0 {
			return -1
		}
		pos := offset + rel
		end := pos + nLen
		startOK := pos == 0 || !isASCIIAlnum(haystack[pos-1]) || !isASCIIAlnum(haystack[pos]) ||
			(isASCIILower(haystack[pos-1]) && isASCIIUpper(haystack[pos]))
		endOK := end == len(haystack) || !isASCIIAlnum(haystack[end]) || !isASCIIAlnum(haystack[end-1]) ||
			(isASCIILower(haystack[end-1]) && isASCIIUpper(haystack[end]))
		if startOK && endOK {
			return pos
		}
		offset = pos + 1
	}
	return -1
}

// countASCIIFold counts non-overlapping case-insensitive ASCII occurrences of
// needle in haystack with zero allocations.
func countASCIIFold(haystack, needle string) int {
	nLen := len(needle)
	if nLen == 0 || nLen > len(haystack) || !isPureASCII(needle) {
		return 0
	}
	count := 0
	offset := 0
	for offset+nLen <= len(haystack) {
		rel := indexASCIIFold(haystack[offset:], needle)
		if rel < 0 {
			break
		}
		count++
		offset += rel + nLen
	}
	return count
}

func findTokenizedPhraseSpanFromTokens(docTokens []collections.TextToken, queryTokens []collections.TextToken, slop int) (startByte, endByte int, ok bool) {
	if len(queryTokens) == 0 || len(docTokens) < len(queryTokens) {
		return 0, 0, false
	}
	if slop < 0 {
		slop = 0
	}
	if len(queryTokens) == 1 {
		want := queryTokens[0].Term
		for _, dt := range docTokens {
			if dt.Term == want {
				return dt.StartOffset, dt.EndOffset, true
			}
		}
		return 0, 0, false
	}
	first := queryTokens[0].Term
	steps := 0
	for i := 0; i < len(docTokens); i++ {
		if steps >= phrasePositionMatchBudget {
			break
		}
		if docTokens[i].Term != first {
			continue
		}
		if endOffset, matched := matchPhraseFrom(docTokens, i, queryTokens, 1, 0, slop, &steps); matched {
			return docTokens[i].StartOffset, endOffset, true
		}
	}
	return 0, 0, false
}

// findTokenizedPhraseWindowed runs AnalyzeTextWithOptions only on line windows
// around lines containing rarestPrefix (plus 1 line before and 1+slop lines
// after to preserve cross-line phrase matches), avoiding full-chunk
// tokenization on 4 KB chunks that do not match on the fast path.
func findTokenizedPhraseWindowed(
	text string,
	rarestPrefix string,
	queryTokens []collections.TextToken,
	slop int,
	spec store.TextAnalyzerSpec,
) (startByte, endByte int, ok bool) {
	if len(text) == 0 || len(queryTokens) == 0 {
		return 0, 0, false
	}
	if len(rarestPrefix) < 3 || !isPureASCII(rarestPrefix) || len(text) <= 256 {
		docTokens, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, text)
		if err != nil {
			return 0, 0, false
		}
		return findTokenizedPhraseSpanFromTokens(docTokens, queryTokens, slop)
	}

	// Collect line boundaries only if rarestPrefix appears anywhere in text.
	if indexASCIIFold(text, rarestPrefix) < 0 {
		return 0, 0, false
	}

	// Build line start offsets.
	type lineSpan struct{ start, end int }
	var lines [64]lineSpan
	lineSlice := lines[:0]
	off := 0
	for off <= len(text) {
		nl := strings.IndexByte(text[off:], '\n')
		if nl < 0 {
			lineSlice = append(lineSlice, lineSpan{start: off, end: len(text)})
			break
		}
		lineSlice = append(lineSlice, lineSpan{start: off, end: off + nl})
		off += nl + 1
	}

	afterLines := 1 + slop
	if afterLines > 4 {
		afterLines = 4
	}
	nLines := len(lineSlice)
	for li := 0; li < nLines; li++ {
		if indexASCIIFold(text[lineSlice[li].start:lineSlice[li].end], rarestPrefix) < 0 {
			continue
		}
		wStartLine := li - 1
		if wStartLine < 0 {
			wStartLine = 0
		}
		wEndLine := li + afterLines
		if wEndLine >= nLines {
			wEndLine = nLines - 1
		}
		wStart := lineSlice[wStartLine].start
		wEnd := lineSlice[wEndLine].end
		docTokens, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, text[wStart:wEnd])
		if err == nil {
			if sb, eb, matched := findTokenizedPhraseSpanFromTokens(docTokens, queryTokens, slop); matched {
				return wStart + sb, wStart + eb, true
			}
		}
	}
	return 0, 0, false
}

type hotPhraseField struct {
	name   string
	text   string
	weight float64
}

func matchAndScoreHotPhrase(
	fields []hotPhraseField,
	chunkStartLine int,
	trimmedPhrase string,
	qTokens []collections.TextToken,
	uniqueTerms []string,
	rarestPrefix string,
	tfs []float64,
	slop int,
	exactLiteral bool,
	spec store.TextAnalyzerSpec,
) phraseMatchInfo {
	var info phraseMatchInfo
	for i := range tfs {
		tfs[i] = 0
	}
	tryFastASCII := !exactLiteral && slop == 0 && len(trimmedPhrase) > 0 && isPureASCII(trimmedPhrase)

	for _, f := range fields {
		if strings.TrimSpace(f.text) == "" {
			continue
		}
		var sb, eb int
		var ok bool
		if exactLiteral {
			sb, eb, ok = findExactSingleLineLiteral(f.text, trimmedPhrase)
		} else {
			if tryFastASCII {
				if pos := indexASCIIFoldBoundary(f.text, trimmedPhrase); pos >= 0 {
					sb, eb, ok = pos, pos+len(trimmedPhrase), true
				}
			}
			if !ok {
				sb, eb, ok = findTokenizedPhraseWindowed(f.text, rarestPrefix, qTokens, slop, spec)
			}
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

	if info.matched {
		for _, f := range fields {
			if f.text == "" {
				continue
			}
			for ti, term := range uniqueTerms {
				if cnt := countASCIIFold(f.text, term); cnt > 0 {
					tfs[ti] += float64(cnt) * f.weight
				}
			}
		}
	}
	return info
}

func (e *Engine) phraseSearchHotIndex(
	ctx context.Context,
	idx *textHotIndex,
	opts PhraseOptions,
	effSlop int,
	topK int,
	maxPerParent int,
	start time.Time,
) (Response, bool, error) {
	spec := e.store.TextAnalyzerFor(e.store.RepoChunks)
	trimmedPhrase := strings.TrimSpace(opts.Phrase)
	qTokens, err := collections.AnalyzeTextWithOptions(spec.Analyzer, spec.Options, opts.Phrase)
	if err != nil || len(qTokens) == 0 {
		return Response{}, false, nil
	}

	uniqueTerms := make([]string, 0, len(qTokens))
	uniqueTermIdx := make(map[string]int, len(qTokens))
	for _, tk := range qTokens {
		if _, exists := uniqueTermIdx[tk.Term]; !exists {
			uniqueTermIdx[tk.Term] = len(uniqueTerms)
			uniqueTerms = append(uniqueTerms, tk.Term)
		}
	}

	emptyResp := func() Response {
		return Response{
			Query:     opts.Phrase,
			Mode:      "phrase",
			ElapsedMs: float64(time.Since(start).Microseconds()) / 1000.0,
			Snapshot:  e.currentSnapshot(),
			Stats:     buildResultStats([]Hit{}, 0, 0, 0, false, false),
			Hits:      []Hit{},
		}
	}

	// Fast compound-identifier posting lookup when slop == 0 and the query is a
	// single compound ASCII identifier (e.g. "IndexOuterLeavesInValueLog").
	var compoundSpan postingSpan
	useCompoundSpan := false
	if effSlop == 0 && len(qTokens) >= 2 && !strings.ContainsAny(trimmedPhrase, " \t\r\n") && isCompoundASCIIIdent(trimmedPhrase) {
		if sp, ok := idx.terms[compoundIdentPrefix+strings.ToLower(trimmedPhrase)]; ok && sp.len > 0 {
			compoundSpan = sp
			useCompoundSpan = true
		} else if opts.ExactLiteral {
			return emptyResp(), true, nil
		}
	}

	spans := make([]postingSpan, len(uniqueTerms))
	for i, term := range uniqueTerms {
		sp, ok := idx.terms[term]
		if !ok || sp.len == 0 {
			return emptyResp(), true, nil
		}
		spans[i] = sp
	}

	// Precompute BM25 IDFs per unique term.
	const (
		bm25K1 = 1.2
		bm25B  = 0.75
	)
	nDocs := float64(idx.docCount)
	idfs := make([]float64, len(uniqueTerms))
	for i, sp := range spans {
		df := float64(sp.len)
		idfs[i] = math.Log(1.0 + (nDocs-df+0.5)/(df+0.5))
	}

	// Sort posting lists rarest-term-first for fast intersection and to pick the
	// rarest term prefix for windowed tokenization fallback.
	order := make([]int, len(spans))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return spans[order[i]].len < spans[order[j]].len
	})
	rarestPrefix := uniqueTerms[order[0]]
	if len(rarestPrefix) > 4 {
		rarestPrefix = rarestPrefix[:4]
	}

	topDirFilter := normalizeTopDirFilter(opts.TopDir)
	extFilter := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Ext), "."))
	hasFilter := topDirFilter != "" || extFilter != ""

	var cands []uint32
	if useCompoundSpan {
		base := idx.postingSlice(compoundSpan)
		if !hasFilter {
			if len(base) > textHotMaxCandidates {
				return Response{}, false, nil
			}
			cands = base
		} else {
			cands = make([]uint32, 0, min(len(base), textHotMaxCandidates+1))
			for _, docID := range base {
				doc := &idx.docs[docID]
				if topDirFilter != "" && doc.topDir != topDirFilter {
					continue
				}
				if extFilter != "" && doc.ext != extFilter {
					continue
				}
				cands = append(cands, docID)
				if len(cands) > textHotMaxCandidates {
					return Response{}, false, nil
				}
			}
		}
	} else if len(order) == 1 {
		base := idx.postingSlice(spans[order[0]])
		if !hasFilter {
			if len(base) > textHotMaxCandidates {
				return Response{}, false, nil
			}
			cands = base
		} else {
			cands = make([]uint32, 0, min(len(base), textHotMaxCandidates+1))
			for _, docID := range base {
				doc := &idx.docs[docID]
				if topDirFilter != "" && doc.topDir != topDirFilter {
					continue
				}
				if extFilter != "" && doc.ext != extFilter {
					continue
				}
				cands = append(cands, docID)
				if len(cands) > textHotMaxCandidates {
					return Response{}, false, nil
				}
			}
		}
	} else {
		cur := idx.postingSlice(spans[order[0]])
		var scratchA, scratchB []uint32
		for step := 1; step < len(order); step++ {
			next := idx.postingSlice(spans[order[step]])
			if step&1 == 1 {
				scratchA = intersectSortedUint32(cur, next, scratchA)
				cur = scratchA
			} else {
				scratchB = intersectSortedUint32(cur, next, scratchB)
				cur = scratchB
			}
			if len(cur) == 0 {
				break
			}
		}
		if hasFilter && len(cur) > 0 {
			filtered := make([]uint32, 0, min(len(cur), textHotMaxCandidates+1))
			for _, docID := range cur {
				doc := &idx.docs[docID]
				if topDirFilter != "" && doc.topDir != topDirFilter {
					continue
				}
				if extFilter != "" && doc.ext != extFilter {
					continue
				}
				filtered = append(filtered, docID)
				if len(filtered) > textHotMaxCandidates {
					return Response{}, false, nil
				}
			}
			cands = filtered
		} else {
			if len(cur) > textHotMaxCandidates {
				return Response{}, false, nil
			}
			cands = cur
		}
	}

	if len(cands) == 0 {
		return emptyResp(), true, nil
	}

	// Fetch candidate bodies: check bounded LRU first, then batch-fetch misses
	// via a single CollectionReadView.
	bodies := make([]string, len(cands))
	var missPositions []int
	for i, docID := range cands {
		if body, ok := idx.bodyCache.get(docID); ok {
			bodies[i] = body
		} else {
			missPositions = append(missPositions, i)
		}
	}
	if len(missPositions) > 0 {
		view, viewErr := e.store.RepoChunks.OpenCollectionReadView()
		if viewErr != nil {
			return Response{}, false, viewErr
		}
		ids := make([][]byte, len(missPositions))
		posByID := make(map[string]int, len(missPositions))
		for k, candPos := range missPositions {
			id := idx.docIDBytes(&idx.docs[cands[candPos]])
			ids[k] = id
			posByID[string(id)] = candPos
		}
		fResp, fErr := view.FetchDocumentsByID(ids, excludeEmbeddingFetchOpts(ctx))
		_ = view.Close()
		if fErr != nil {
			return Response{}, false, fErr
		}
		var bodyOnly struct {
			Body string `json:"body"`
		}
		for _, r := range fResp.Results {
			if !r.Found || len(r.Document) == 0 {
				continue
			}
			bodyOnly.Body = ""
			if json.Unmarshal(r.Document, &bodyOnly) != nil {
				continue
			}
			if candPos, ok := posByID[string(r.ID)]; ok {
				bodies[candPos] = bodyOnly.Body
				idx.bodyCache.put(cands[candPos], bodyOnly.Body)
			}
		}
	}

	type scoredHotCand struct {
		docID uint32
		body  string
		info  phraseMatchInfo
		score float64
	}

	matched := make([]scoredHotCand, 0, min(len(cands), 64))
	tfs := make([]float64, len(uniqueTerms))
	omittedPost := 0
	avgDL := idx.avgDocLen
	if avgDL <= 0 {
		avgDL = 1.0
	}

	for i, docID := range cands {
		doc := &idx.docs[docID]
		body := bodies[i]
		fields := []hotPhraseField{
			{name: "body", text: body, weight: 1.0},
			{name: "heading", text: doc.heading, weight: 2.5},
			{name: "title", text: doc.title, weight: 3.0},
			{name: "path", text: doc.path, weight: 2.0},
		}
		info := matchAndScoreHotPhrase(fields, doc.startLine, trimmedPhrase, qTokens, uniqueTerms, rarestPrefix, tfs, effSlop, opts.ExactLiteral, spec)
		if !info.matched {
			if opts.ExactLiteral {
				tokInfo := matchAndScoreHotPhrase(fields, doc.startLine, trimmedPhrase, qTokens, uniqueTerms, rarestPrefix, tfs, effSlop, false, spec)
				if tokInfo.matched {
					omittedPost++
				}
			}
			continue
		}
		if opts.BodyOnly && !info.bodyMatched {
			omittedPost++
			continue
		}

		norm := 1.0 - bm25B + bm25B*(float64(doc.docLen)/avgDL)
		score := 0.0
		for ti, idf := range idfs {
			tf := tfs[ti]
			if tf <= 0 {
				continue
			}
			score += idf * ((tf * (bm25K1 + 1.0)) / (tf + bm25K1*norm))
		}
		if score <= 0 {
			score = 0.001
		}
		matched = append(matched, scoredHotCand{
			docID: docID,
			body:  body,
			info:  info,
			score: score,
		})
	}

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].score != matched[j].score {
			return matched[i].score > matched[j].score
		}
		di, dj := &idx.docs[matched[i].docID], &idx.docs[matched[j].docID]
		if di.path != dj.path {
			return di.path < dj.path
		}
		if di.startLine != dj.startLine {
			return di.startLine < dj.startLine
		}
		return bytes.Compare(idx.docIDBytes(di), idx.docIDBytes(dj)) < 0
	})

	out := make([]Hit, 0, min(topK, len(matched)))
	seenBodies := make(map[string]int, min(topK, len(matched)))
	parentCounts := make(map[string]int, min(topK, len(matched)))
	omittedCap := 0
	moreAfterTopK := false

	for _, m := range matched {
		doc := &idx.docs[m.docID]
		var bodyHash string
		if strings.TrimSpace(m.body) != "" {
			bodyHash = contentBodyHash(m.body)
			if opts.DedupeContent {
				if prevIdx, exists := seenBodies[bodyHash]; exists {
					if doc.path != "" && out[prevIdx].Path != doc.path {
						out[prevIdx].DuplicatePaths = appendUniqueString(out[prevIdx].DuplicatePaths, doc.path)
					}
					omittedPost++
					continue
				}
			}
		}

		if maxPerParent > 0 {
			pkey := "repo:" + doc.path
			if parentCounts[pkey] >= maxPerParent {
				omittedCap++
				continue
			}
			if len(out) >= topK {
				moreAfterTopK = true
				continue
			}
			parentCounts[pkey]++
		} else if len(out) >= topK {
			moreAfterTopK = true
			continue
		}

		idStr := string(idx.docIDBytes(doc))
		h := Hit{
			ID:           idStr,
			Source:       "repo",
			Rank:         len(out) + 1,
			Score:        m.score,
			ScoreKind:    "text_bm25",
			Title:        doc.title,
			Path:         doc.path,
			Ext:          doc.ext,
			Lang:         doc.lang,
			Heading:      doc.heading,
			StartLine:    doc.startLine,
			EndLine:      doc.endLine,
			ChunkOrdinal: chunkOrdinalPtr(doc.chunkOrdinal, doc.chunkCount, idStr),
			ChunkCount:   doc.chunkCount,
			UpdatedAt:    formatUnix(doc.updatedAt),
			contentHash:  bodyHash,
		}
		if len(m.info.matchFields) > 0 {
			h.MatchFields = m.info.matchFields
		}
		if m.info.matchLine > 0 {
			h.MatchLine = m.info.matchLine
			h.MatchEndLine = m.info.matchEndLine
		}
		if m.info.matchExcerpt != "" {
			h.MatchExcerpt = m.info.matchExcerpt
		}
		if m.info.snippet != "" {
			h.Snippet = m.info.snippet
		} else {
			snip, terms := extractSnippet(m.body, opts.Phrase, spec.Analyzer, spec.Options)
			h.Snippet = snip
			if len(h.MatchedTerms) == 0 {
				h.MatchedTerms = terms
			}
		}
		if len(h.MatchedTerms) == 0 {
			h.MatchedTerms = uniqueTerms
		}
		if bodyHash != "" {
			seenBodies[bodyHash] = len(out)
		}
		out = append(out, h)
	}

	resp := Response{
		Query:     opts.Phrase,
		Mode:      "phrase",
		ElapsedMs: float64(time.Since(start).Microseconds()) / 1000.0,
		Snapshot:  e.currentSnapshot(),
		Stats:     buildResultStats(out, len(cands), omittedCap, omittedPost, moreAfterTopK, false),
		Hits:      out,
	}
	return resp, true, nil
}
