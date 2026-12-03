package doccodec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/collections/chunking"
)

// IsTemplateV1 reports whether col stores documents in DocumentFormatTemplateV1.
// It uses MetaView to avoid deep-copying slice metadata on hot paths.
func IsTemplateV1(col *collections.Collection) bool {
	return col != nil && col.MetaView().Options.DocumentFormat == collections.DocumentFormatTemplateV1
}

// IsJSON reports whether col stores raw JSON documents (DocumentFormatJSON or unset).
func IsJSON(col *collections.Collection) bool {
	if col == nil {
		return true
	}
	f := col.MetaView().Options.DocumentFormat
	return f == "" || f == collections.DocumentFormatJSON
}

// DocumentFetchOptionsExcludingEmbedding returns DocumentFetchOptions that
// exclude the "embedding" path when col stores raw JSON (which may have a
// float32 ColumnStore embedding column). For DocumentFormatTemplateV1 and
// DocumentFormatBSON collections, gomap rejects JSON document projection and
// no embedding column exists, so ExcludePaths is omitted.
func DocumentFetchOptionsExcludingEmbedding(ctx context.Context, col *collections.Collection) collections.DocumentFetchOptions {
	if IsJSON(col) {
		return collections.DocumentFetchOptions{
			Context:      ctx,
			ExcludePaths: []string{"embedding"},
		}
	}
	return collections.DocumentFetchOptions{
		Context: ctx,
	}
}

// HybridScalarFilterStrategy returns the optimal TreeDB hybrid scalar filter
// strategy supported by col's document format. DocumentFormatJSON persists
// scalar index state and supports IndexStatePostfilter; DocumentFormatTemplateV1
// does not persist scalar index state so Prefilter is used.
func HybridScalarFilterStrategy(col *collections.Collection) collections.HybridScalarFilterStrategy {
	if IsJSON(col) {
		return collections.HybridScalarFilterStrategyIndexStatePostfilter
	}
	return collections.HybridScalarFilterStrategyPrefilter
}

// ChunkChildren returns ordered child chunk IDs for parentID.
// For DocumentFormatJSON collections, delegates to col.ChunkChildren.
// For DocumentFormatTemplateV1 collections, uses the chunk_parent secondary
// index (with prefix-scan fallback) and sorts by chunk ordinal, because
// gomap's ChunkChildren parses raw stored bytes as JSON.
func ChunkChildren(col *collections.Collection, parentID []byte) ([][]byte, error) {
	if col == nil || len(parentID) == 0 {
		return nil, nil
	}
	if !IsTemplateV1(col) {
		return col.ChunkChildren(parentID)
	}
	parentStr := string(parentID)
	if err := chunking.ValidateParentID(parentStr); err != nil {
		return nil, err
	}
	ids, err := col.FindByIndexValue("chunk_parent", parentStr)
	if err != nil {
		ids, err = scanChunkChildIDsByPrefix(col, parentID)
		if err != nil {
			return nil, err
		}
	}
	type childOrd struct {
		id  []byte
		ord int
	}
	children := make([]childOrd, 0, len(ids))
	for _, id := range ids {
		p, ord, ok := chunking.ParseChildID(string(id))
		if !ok || p != parentStr {
			continue
		}
		children = append(children, childOrd{id: bytes.Clone(id), ord: ord})
	}
	sort.Slice(children, func(i, j int) bool {
		return children[i].ord < children[j].ord
	})
	out := make([][]byte, len(children))
	for i, c := range children {
		out[i] = c.id
	}
	return out, nil
}

// DeleteChunkedDocuments deletes all child chunk documents belonging to
// parentIDs. For DocumentFormatJSON collections, delegates to
// col.DeleteChunkedDocuments. For DocumentFormatTemplateV1 collections, resolves
// child IDs via the chunk_parent secondary index (with prefix-scan fallback)
// and deletes them via DeleteBatch.
func DeleteChunkedDocuments(col *collections.Collection, parentIDs [][]byte) (int, error) {
	if col == nil || len(parentIDs) == 0 {
		return 0, nil
	}
	if !IsTemplateV1(col) {
		return col.DeleteChunkedDocuments(parentIDs)
	}
	seen := make(map[string]struct{}, len(parentIDs)*2)
	idsToDelete := make([][]byte, 0, len(parentIDs)*2)
	for _, parentID := range parentIDs {
		if len(parentID) == 0 {
			continue
		}
		parentStr := string(parentID)
		childIDs, err := col.FindByIndexValue("chunk_parent", parentStr)
		if err != nil {
			childIDs, err = scanChunkChildIDsByPrefix(col, parentID)
			if err != nil {
				return 0, err
			}
		}
		for _, cid := range childIDs {
			key := string(cid)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			idsToDelete = append(idsToDelete, bytes.Clone(cid))
		}
	}
	if len(idsToDelete) == 0 {
		return 0, nil
	}
	return col.DeleteBatch(idsToDelete)
}

func scanChunkChildIDsByPrefix(col *collections.Collection, parentID []byte) ([][]byte, error) {
	prefix := make([]byte, len(parentID)+1)
	copy(prefix, parentID)
	prefix[len(parentID)] = '#'

	afterID := make([]byte, len(parentID)+1)
	copy(afterID, parentID)
	afterID[len(parentID)] = '#' - 1

	var out [][]byte
	const pageSize = 1024
	for {
		var lastID []byte
		stop := false
		more, err := col.ScanDocumentsAfterFunc(afterID, pageSize, func(rec collections.DocumentRecord) (bool, error) {
			lastID = append(lastID[:0], rec.ID...)
			if !bytes.HasPrefix(rec.ID, prefix) {
				stop = true
				return false, nil
			}
			out = append(out, bytes.Clone(rec.ID))
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if stop || !more || len(lastID) == 0 {
			break
		}
		afterID = append(afterID[:0], lastID...)
	}
	return out, nil
}

// EncodeJSON encodes a raw JSON document for insertion/update into col.
// For DocumentFormatJSON collections, rawJSON is returned unchanged.
// For DocumentFormatTemplateV1 collections, rawJSON is encoded into the
// TemplateV1 wire envelope.
func EncodeJSON(col *collections.Collection, rawJSON []byte) ([]byte, error) {
	if !IsTemplateV1(col) {
		return rawJSON, nil
	}
	return collections.EncodeTemplateV1DocumentJSON(rawJSON)
}

// InsertJSON inserts a single JSON document into col, encoding for TemplateV1
// when col uses DocumentFormatTemplateV1.
func InsertJSON(col *collections.Collection, id, rawJSON []byte) ([]byte, error) {
	doc, err := EncodeJSON(col, rawJSON)
	if err != nil {
		return nil, err
	}
	return col.Insert(id, doc)
}

// UpdateJSON replaces an existing document in col with rawJSON, encoding for
// TemplateV1 when col uses DocumentFormatTemplateV1.
func UpdateJSON(col *collections.Collection, id, rawJSON []byte) (bool, bool, error) {
	doc, err := EncodeJSON(col, rawJSON)
	if err != nil {
		return false, false, err
	}
	return col.Update(id, func([]byte) ([]byte, bool, error) {
		return doc, true, nil
	})
}

// UpsertJSON inserts or updates a single JSON document in col and reports
// whether a new document was inserted.
func UpsertJSON(col *collections.Collection, id, rawJSON []byte) (inserted bool, err error) {
	doc, err := EncodeJSON(col, rawJSON)
	if err != nil {
		return false, err
	}
	existing, err := col.Get(id)
	if err != nil || len(existing) == 0 {
		_, err = col.Insert(id, doc)
		return err == nil, err
	}
	_, _, err = col.Update(id, func([]byte) ([]byte, bool, error) {
		return doc, true, nil
	})
	return false, err
}

// InsertBatchJSON inserts a batch of JSON documents into col. When col uses
// DocumentFormatTemplateV1, it encodes the batch with a TemplateV1Encoder and
// writes via InsertBatchWithTemplateV1Encoder so learned template IDs are
// shared across the batch.
func InsertBatchJSON(col *collections.Collection, ids, rawJSONDocs [][]byte) ([][]byte, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) != len(rawJSONDocs) {
		return nil, fmt.Errorf("doccodec: InsertBatchJSON id/doc count mismatch (%d vs %d)", len(ids), len(rawJSONDocs))
	}
	if !IsTemplateV1(col) {
		return col.InsertBatch(ids, rawJSONDocs)
	}
	var enc collections.TemplateV1Encoder
	encoded := make([][]byte, len(rawJSONDocs))
	for i, raw := range rawJSONDocs {
		doc, err := enc.EncodeDocumentJSON(raw)
		if err != nil {
			return nil, fmt.Errorf("doccodec: encode template-v1 doc %d: %w", i, err)
		}
		encoded[i] = doc
	}
	return col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc)
}

// UpdateBatchJSON replaces a batch of documents in col with rawJSONDocs,
// encoding each replacement for TemplateV1 when col uses DocumentFormatTemplateV1.
func UpdateBatchJSON(col *collections.Collection, ids, rawJSONDocs [][]byte) ([]collections.UpdateBatchResult, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) != len(rawJSONDocs) {
		return nil, fmt.Errorf("doccodec: UpdateBatchJSON id/doc count mismatch (%d vs %d)", len(ids), len(rawJSONDocs))
	}
	templateV1 := IsTemplateV1(col)
	items := make([]collections.UpdateBatchItem, len(ids))
	for i := range ids {
		doc := rawJSONDocs[i]
		if templateV1 {
			var err error
			doc, err = collections.EncodeTemplateV1DocumentJSON(doc)
			if err != nil {
				return nil, fmt.Errorf("doccodec: encode template-v1 update %d: %w", i, err)
			}
		}
		replacement := doc
		items[i] = collections.UpdateBatchItem{
			DocumentID: ids[i],
			Update: func([]byte) ([]byte, bool, error) {
				return replacement, true, nil
			},
		}
	}
	return col.UpdateBatch(items)
}

// GetJSON reads a single document from col and materializes it to JSON when
// col uses DocumentFormatTemplateV1.
func GetJSON(col *collections.Collection, id []byte) ([]byte, error) {
	if col == nil {
		return nil, nil
	}
	raw, err := col.Get(id)
	if err != nil || len(raw) == 0 {
		return raw, err
	}
	if !IsTemplateV1(col) {
		return raw, nil
	}
	return col.StoredDocumentJSON(raw)
}

// Reader reuses a single StoredDocumentJSONMaterializer and scratch buffer
// across scans, index lookups, and batch reads on one collection.
// For DocumentFormatJSON collections, Reader performs zero snapshot acquisition
// and returns raw stored bytes directly with zero copy.
type Reader struct {
	col        *collections.Collection
	templateV1 bool
	mat        *collections.StoredDocumentJSONMaterializer
	buf        []byte
}

// NewReader opens a format-aware document reader for col. Callers must call
// Close when done.
func NewReader(col *collections.Collection) (*Reader, error) {
	r := &Reader{
		col:        col,
		templateV1: IsTemplateV1(col),
	}
	if r.templateV1 {
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		r.mat = mat
	}
	return r, nil
}

// Close releases any underlying TreeDB snapshot held by the materializer.
func (r *Reader) Close() error {
	if r == nil || r.mat == nil {
		return nil
	}
	err := r.mat.Close()
	r.mat = nil
	return err
}

// JSON returns materialized JSON bytes for raw stored bytes.
// For DocumentFormatJSON collections, raw is returned directly.
// For DocumentFormatTemplateV1 collections, the returned slice aliases r's
// internal scratch buffer and is valid until the next call to JSON or GetIntoJSON.
func (r *Reader) JSON(raw []byte) ([]byte, error) {
	if len(raw) == 0 || r == nil || !r.templateV1 {
		return raw, nil
	}
	out, err := r.mat.MaterializeJSONInto(r.buf[:0], raw)
	if err != nil {
		// Refresh the materializer once in case a concurrent writer introduced
		// a new template ID after this Reader was opened.
		if refreshed, rErr := r.col.NewStoredDocumentJSONMaterializer(); rErr == nil {
			_ = r.mat.Close()
			r.mat = refreshed
			out, err = r.mat.MaterializeJSONInto(r.buf[:0], raw)
		}
	}
	if err != nil {
		return nil, err
	}
	r.buf = out
	return out, nil
}

// GetIntoJSON loads id via GetInto using rawBuf and returns materialized JSON
// bytes along with the updated rawBuf for reuse.
func (r *Reader) GetIntoJSON(id, rawBuf []byte) (jsonDoc []byte, nextRawBuf []byte, found bool, err error) {
	if r == nil || r.col == nil {
		return nil, rawBuf, false, nil
	}
	raw, ok, err := r.col.GetInto(id, rawBuf[:0])
	if err != nil || !ok || len(raw) == 0 {
		return nil, rawBuf, false, err
	}
	nextRawBuf = raw
	if !r.templateV1 {
		return raw, nextRawBuf, true, nil
	}
	jsonDoc, err = r.JSON(raw)
	if err != nil {
		return nil, nextRawBuf, false, err
	}
	return jsonDoc, nextRawBuf, true, nil
}

// ForEachJSON scans all documents in col in primary key order, invoking fn with
// materialized JSON bytes. The jsonDoc slice is reused across iterations.
func ForEachJSON(col *collections.Collection, pageSize int, fn func(id, jsonDoc []byte) error) error {
	if col == nil {
		return nil
	}
	if pageSize <= 0 {
		pageSize = 4096
	}
	reader, err := NewReader(col)
	if err != nil {
		return err
	}
	defer reader.Close()

	var afterID []byte
	for {
		var lastID []byte
		more, err := col.ScanDocumentsAfterFunc(afterID, pageSize, func(rec collections.DocumentRecord) (bool, error) {
			lastID = append(lastID[:0], rec.ID...)
			doc, mErr := reader.JSON(rec.Document)
			if mErr != nil {
				return false, mErr
			}
			if err := fn(rec.ID, doc); err != nil {
				return false, err
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		if !more || len(lastID) == 0 {
			return nil
		}
		afterID = append(afterID[:0], lastID...)
	}
}

// MaterializeFetchResults converts DocumentFetchResult payloads in-place to
// JSON when col uses DocumentFormatTemplateV1. It is a no-op for JSON collections.
func MaterializeFetchResults(col *collections.Collection, results []collections.DocumentFetchResult) error {
	if len(results) == 0 || !IsTemplateV1(col) {
		return nil
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return err
	}
	defer mat.Close()

	totalRaw := 0
	for i := range results {
		if results[i].Found {
			totalRaw += len(results[i].Document)
		}
	}
	arena := make([]byte, 0, totalRaw*2+len(results)*32)
	var scratch []byte
	for i := range results {
		if !results[i].Found || len(results[i].Document) == 0 {
			continue
		}
		doc, err := mat.MaterializeJSONInto(scratch[:0], results[i].Document)
		if err != nil {
			return err
		}
		scratch = doc
		start := len(arena)
		arena = append(arena, doc...)
		results[i].Document = arena[start:len(arena):len(arena)]
	}
	return nil
}

// MaterializeTextResults converts TextSearchResult payloads in-place to JSON
// when col uses DocumentFormatTemplateV1. It is a no-op for JSON collections.
func MaterializeTextResults(col *collections.Collection, results []collections.TextSearchResult) error {
	if len(results) == 0 || !IsTemplateV1(col) {
		return nil
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return err
	}
	defer mat.Close()

	totalRaw := 0
	for i := range results {
		totalRaw += len(results[i].Document)
	}
	if totalRaw == 0 {
		return nil
	}
	arena := make([]byte, 0, totalRaw*2+len(results)*32)
	var scratch []byte
	for i := range results {
		if len(results[i].Document) == 0 {
			continue
		}
		doc, err := mat.MaterializeJSONInto(scratch[:0], results[i].Document)
		if err != nil {
			return err
		}
		scratch = doc
		start := len(arena)
		arena = append(arena, doc...)
		results[i].Document = arena[start:len(arena):len(arena)]
	}
	return nil
}

// MaterializeHybridResults converts HybridSearchResult payloads in-place to
// JSON when col uses DocumentFormatTemplateV1. It is a no-op for JSON collections.
func MaterializeHybridResults(col *collections.Collection, results []collections.HybridSearchResult) error {
	if len(results) == 0 || !IsTemplateV1(col) {
		return nil
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return err
	}
	defer mat.Close()

	totalRaw := 0
	for i := range results {
		if results[i].DocumentFound {
			totalRaw += len(results[i].Document)
		}
	}
	if totalRaw == 0 {
		return nil
	}
	arena := make([]byte, 0, totalRaw*2+len(results)*32)
	var scratch []byte
	for i := range results {
		if !results[i].DocumentFound || len(results[i].Document) == 0 {
			continue
		}
		doc, err := mat.MaterializeJSONInto(scratch[:0], results[i].Document)
		if err != nil {
			return err
		}
		scratch = doc
		start := len(arena)
		arena = append(arena, doc...)
		results[i].Document = arena[start:len(arena):len(arena)]
	}
	return nil
}

// SearchHybrid executes col.SearchHybrid(opts), materializing returned
// documents to JSON when col uses DocumentFormatTemplateV1. On TemplateV1
// collections (where gomap does not persist scalar index state for
// IndexStatePostfilter), if a broad scalar prefilter exceeds gomap's bounded
// lookup limit, it retries the bounded lexical/phrase search unfiltered and
// post-filters the materialized candidate documents against opts.ScalarFilter
// without full primary collection scans.
func SearchHybrid(col *collections.Collection, opts collections.HybridSearchOptions) (collections.HybridSearchResponse, error) {
	resp, err := col.SearchHybrid(opts)
	if err == nil {
		if opts.IncludeDocuments {
			if mErr := MaterializeHybridResults(col, resp.Results); mErr != nil {
				return resp, mErr
			}
		}
		return resp, nil
	}
	if opts.ScalarFilter == nil || !IsTemplateV1(col) ||
		!errors.Is(err, collections.ErrHybridSearchIndexUnavailable) ||
		!strings.Contains(err.Error(), "exceeded bounded lookup limit") {
		return resp, err
	}

	unfiltered := opts
	unfiltered.ScalarFilter = nil
	unfiltered.ScalarFilterStrategy = ""
	unfiltered.IncludeDocuments = true
	unfiltered.MaxChunksPerParent = 0
	targetTopK := opts.TopK
	if targetTopK <= 0 {
		targetTopK = 10
	}
	overfetch := targetTopK * 16
	if overfetch < 256 {
		overfetch = 256
	}
	if overfetch > 1024 {
		overfetch = 1024
	}
	if overfetch < targetTopK {
		overfetch = targetTopK
	}
	unfiltered.TopK = overfetch

	resp, err = col.SearchHybrid(unfiltered)
	if err != nil {
		return resp, err
	}
	if mErr := MaterializeHybridResults(col, resp.Results); mErr != nil {
		return resp, mErr
	}

	meta := col.MetaView()
	idxByName := make(map[string]collections.IndexDefinition, len(meta.Indexes))
	for _, idx := range meta.Indexes {
		idxByName[idx.Name] = idx
	}
	leaves := flattenScalarFilterLeaves(*opts.ScalarFilter)

	filtered := make([]collections.HybridSearchResult, 0, min(len(resp.Results), targetTopK))
	var parentCounts map[string]int
	if opts.MaxChunksPerParent > 0 {
		parentCounts = make(map[string]int, targetTopK)
	}
	for _, r := range resp.Results {
		if !r.DocumentFound || len(r.Document) == 0 {
			continue
		}
		if !docMatchesScalarLeaves(r.Document, leaves, idxByName) {
			continue
		}
		if opts.MaxChunksPerParent > 0 {
			parent := string(r.ID)
			if p, _, ok := chunking.ParseChildID(parent); ok {
				parent = p
			}
			if parentCounts[parent] >= opts.MaxChunksPerParent {
				continue
			}
			parentCounts[parent]++
		}
		r.Rank = len(filtered) + 1
		if !opts.IncludeDocuments {
			r.Document = nil
			r.DocumentFound = false
		}
		filtered = append(filtered, r)
		if len(filtered) >= targetTopK {
			break
		}
	}
	resp.Results = filtered
	return resp, nil
}

func flattenScalarFilterLeaves(f collections.HybridScalarFilter) []collections.HybridScalarFilter {
	if len(f.And) == 0 {
		if f.IndexName == "" {
			return nil
		}
		return []collections.HybridScalarFilter{f}
	}
	var out []collections.HybridScalarFilter
	for _, child := range f.And {
		out = append(out, flattenScalarFilterLeaves(child)...)
	}
	return out
}

func docMatchesScalarLeaves(doc []byte, leaves []collections.HybridScalarFilter, idxByName map[string]collections.IndexDefinition) bool {
	for _, leaf := range leaves {
		idx, ok := idxByName[leaf.IndexName]
		if !ok {
			return false
		}
		path := strings.Split(idx.Field, ".")
		val, dt, _, err := jsonparser.Get(doc, path...)
		if err != nil {
			return false
		}
		if !jsonFieldMatchesScalarLeaf(val, dt, leaf, idx.ValueType) {
			return false
		}
	}
	return true
}

func jsonFieldMatchesScalarLeaf(val []byte, dt jsonparser.ValueType, leaf collections.HybridScalarFilter, valType collections.IndexValueType) bool {
	if dt == jsonparser.Array {
		matched := false
		_, _ = jsonparser.ArrayEach(val, func(elem []byte, elemType jsonparser.ValueType, _ int, elemErr error) {
			if matched || elemErr != nil {
				return
			}
			if jsonScalarMatchesLeaf(elem, elemType, leaf, valType) {
				matched = true
			}
		})
		return matched
	}
	return jsonScalarMatchesLeaf(val, dt, leaf, valType)
}

func jsonScalarMatchesLeaf(val []byte, dt jsonparser.ValueType, leaf collections.HybridScalarFilter, valType collections.IndexValueType) bool {
	if leaf.Range != nil {
		switch valType {
		case collections.IndexValueInt64:
			if dt != jsonparser.Number {
				return false
			}
			n, err := jsonparser.ParseInt(val)
			if err != nil {
				return false
			}
			if !leaf.Range.Lower.Unbounded && leaf.Range.Lower.Value != nil {
				lo, ok := asInt64(leaf.Range.Lower.Value)
				if !ok {
					return false
				}
				if leaf.Range.Lower.Inclusive {
					if n < lo {
						return false
					}
				} else if n <= lo {
					return false
				}
			}
			if !leaf.Range.Upper.Unbounded && leaf.Range.Upper.Value != nil {
				hi, ok := asInt64(leaf.Range.Upper.Value)
				if !ok {
					return false
				}
				if leaf.Range.Upper.Inclusive {
					if n > hi {
						return false
					}
				} else if n >= hi {
					return false
				}
			}
			return true
		case collections.IndexValueString:
			if dt != jsonparser.String {
				return false
			}
			s, err := jsonparser.ParseString(val)
			if err != nil {
				return false
			}
			if !leaf.Range.Lower.Unbounded && leaf.Range.Lower.Value != nil {
				lo, ok := leaf.Range.Lower.Value.(string)
				if !ok {
					return false
				}
				if leaf.Range.Lower.Inclusive {
					if s < lo {
						return false
					}
				} else if s <= lo {
					return false
				}
			}
			if !leaf.Range.Upper.Unbounded && leaf.Range.Upper.Value != nil {
				hi, ok := leaf.Range.Upper.Value.(string)
				if !ok {
					return false
				}
				if leaf.Range.Upper.Inclusive {
					if s > hi {
						return false
					}
				} else if s >= hi {
					return false
				}
			}
			return true
		default:
			return false
		}
	}

	switch valType {
	case collections.IndexValueString:
		if dt != jsonparser.String {
			return false
		}
		want, ok := leaf.Value.(string)
		if !ok {
			return false
		}
		got, err := jsonparser.ParseString(val)
		return err == nil && got == want
	case collections.IndexValueBool:
		if dt != jsonparser.Boolean {
			return false
		}
		want, ok := leaf.Value.(bool)
		if !ok {
			return false
		}
		got, err := jsonparser.ParseBoolean(val)
		return err == nil && got == want
	case collections.IndexValueInt64:
		if dt != jsonparser.Number {
			return false
		}
		want, ok := asInt64(leaf.Value)
		if !ok {
			return false
		}
		got, err := jsonparser.ParseInt(val)
		return err == nil && got == want
	default:
		return false
	}
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint64:
		return int64(x), true
	case uint32:
		return int64(x), true
	default:
		return 0, false
	}
}
