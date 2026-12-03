package store

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
)

type spyBatchEmbedder struct {
	mu           sync.Mutex
	calls        [][]string
	err          error
	shortReturn  bool
	dims         int
	vectorForKey func(string) []float32
}

func (e *spyBatchEmbedder) Dimensions() int { return e.dims }

func (e *spyBatchEmbedder) EmbedBatch(_ context.Context, texts [][]byte) ([][]float32, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	batch := make([]string, len(texts))
	for i, b := range texts {
		batch[i] = string(b)
	}
	e.calls = append(e.calls, batch)
	if e.err != nil {
		return nil, e.err
	}
	if e.shortReturn && len(texts) > 0 {
		return make([][]float32, len(texts)-1), nil
	}
	out := make([][]float32, len(texts))
	for i, s := range batch {
		out[i] = e.vectorForKey(s)
	}
	return out, nil
}

func (e *spyBatchEmbedder) snapshotCalls() [][]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([][]string, len(e.calls))
	for i, c := range e.calls {
		cp := make([]string, len(c))
		copy(cp, c)
		out[i] = cp
	}
	return out
}

func TestQueryEmbedCacheLRUAndIsolation(t *testing.T) {
	c := newQueryEmbedCache(2)

	c.Put("fp1", "alpha", []float32{1, 2})
	c.Put("fp1", "beta", []float32{3, 4})

	// Hit promotes "alpha" to MRU and returns a defensive copy.
	got, ok := c.Get("fp1", "alpha")
	if !ok || len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("Get(fp1, alpha) = %v, %v", got, ok)
	}
	got[0] = 999
	got2, ok := c.Get("fp1", "alpha")
	if !ok || got2[0] != 1 {
		t.Fatalf("cache was mutated by caller: got %v", got2)
	}

	// Fingerprint isolation: fp2 must not see fp1 entries.
	if _, ok := c.Get("fp2", "alpha"); ok {
		t.Fatalf("expected fingerprint isolation between fp1 and fp2")
	}

	// Inserting a 3rd entry evicts "beta" (LRU), retaining "alpha".
	c.Put("fp1", "gamma", []float32{5, 6})
	if _, ok := c.Get("fp1", "beta"); ok {
		t.Fatalf("expected beta to be evicted by LRU")
	}
	if _, ok := c.Get("fp1", "alpha"); !ok {
		t.Fatalf("expected alpha to remain in cache")
	}
	if _, ok := c.Get("fp1", "gamma"); !ok {
		t.Fatalf("expected gamma to be in cache")
	}
}

func TestStoreEmbedQueryBatchCacheSplitDedupAndZeroRPCWarm(t *testing.T) {
	ctx := context.Background()

	// Unconfigured store fails cleanly.
	emptyStore := &Store{}
	if _, err := emptyStore.EmbedQueryBatch(ctx, []string{"alpha"}); err == nil {
		t.Fatalf("expected error on store without queryEmbedder")
	}

	vecMap := map[string][]float32{
		"alpha": {1, 0, 0},
		"beta":  {0, 1, 0},
		"gamma": {0, 0, 1},
		"delta": {0.5, 0.5, 0},
	}
	spy := &spyBatchEmbedder{
		dims: 3,
		vectorForKey: func(k string) []float32 {
			v := vecMap[k]
			cp := make([]float32, len(v))
			copy(cp, v)
			return cp
		},
	}
	st := &Store{
		cfg: config.Config{
			Embedding: config.EmbeddingConfig{
				Provider:   "test_embed_query_batch",
				Model:      t.Name(),
				Dimensions: 3,
			},
		},
		queryEmbedder: spy,
	}

	// Empty batch is a no-op with zero RPCs.
	if vecs, err := st.EmbedQueryBatch(ctx, nil); err != nil || vecs != nil {
		t.Fatalf("EmbedQueryBatch(nil) = %v, %v; want nil, nil", vecs, err)
	}
	if calls := spy.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("expected 0 RPCs on empty batch, got %v", calls)
	}

	// Pre-warm "alpha" via EmbedQuery.
	vAlpha, err := st.EmbedQuery(ctx, "alpha")
	if err != nil {
		t.Fatalf("EmbedQuery(alpha): %v", err)
	}
	if len(vAlpha) != 3 || vAlpha[0] != 1 {
		t.Fatalf("unexpected alpha vec: %v", vAlpha)
	}

	// Mixed hits, misses, and duplicates should produce exactly ONE EmbedBatch RPC
	// containing only the 3 unique misses: beta, gamma, delta.
	batch := []string{"alpha", "beta", "gamma", "beta", "alpha", "delta"}
	vecs, err := st.EmbedQueryBatch(ctx, batch)
	if err != nil {
		t.Fatalf("EmbedQueryBatch: %v", err)
	}
	if len(vecs) != len(batch) {
		t.Fatalf("len(vecs) = %d, want %d", len(vecs), len(batch))
	}
	for i, key := range batch {
		want := vecMap[key]
		if len(vecs[i]) != len(want) {
			t.Fatalf("vecs[%d] (%s) len = %d, want %d", i, key, len(vecs[i]), len(want))
		}
		for d := range want {
			if vecs[i][d] != want[d] {
				t.Fatalf("vecs[%d][%d] (%s) = %v, want %v", i, d, key, vecs[i][d], want[d])
			}
		}
	}

	calls := spy.snapshotCalls()
	if len(calls) != 2 {
		t.Fatalf("expected 2 total RPCs (1 pre-warm + 1 batch), got %d: %v", len(calls), calls)
	}
	wantMissBatch := []string{"beta", "gamma", "delta"}
	if len(calls[1]) != len(wantMissBatch) {
		t.Fatalf("batch RPC texts = %v, want %v", calls[1], wantMissBatch)
	}
	for i := range wantMissBatch {
		if calls[1][i] != wantMissBatch[i] {
			t.Fatalf("batch RPC text[%d] = %q, want %q", i, calls[1][i], wantMissBatch[i])
		}
	}

	// Mutating one duplicate slot must not mutate the other duplicate slot or the cache.
	vecs[1][1] = 42
	if vecs[3][1] != 1 {
		t.Fatalf("duplicate batch slots shared backing slice: vecs[3]=%v", vecs[3])
	}

	// Second identical call must make ZERO RPCs and avoid acquiring st.queryEmbMu.
	st.queryEmbMu.Lock()
	vecs2, err := st.EmbedQueryBatch(ctx, batch)
	st.queryEmbMu.Unlock()
	if err != nil {
		t.Fatalf("warm EmbedQueryBatch: %v", err)
	}
	if len(vecs2) != len(batch) || vecs2[1][1] != 1 || vecs2[5][0] != 0.5 {
		t.Fatalf("unexpected warm batch result: %v", vecs2)
	}
	if calls2 := spy.snapshotCalls(); len(calls2) != 2 {
		t.Fatalf("expected zero additional RPCs on warm batch, got %d total calls", len(calls2))
	}

	// Embedder error and vector count mismatch propagate cleanly.
	spy.err = errors.New("embed backend down")
	if _, err := st.EmbedQueryBatch(ctx, []string{"uncached-err"}); err == nil {
		t.Fatalf("expected error from failing embedder")
	}
	spy.err = nil
	spy.shortReturn = true
	if _, err := st.EmbedQueryBatch(ctx, []string{"uncached-short"}); err == nil {
		t.Fatalf("expected error from short vector return")
	}
}
