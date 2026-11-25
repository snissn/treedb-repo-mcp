package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections/chunking"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

// IndexGitHubItems chunks and upserts GitHub issues, PRs, reviews, and comments
// into TreeDB gh_items and gh_comments collections.
func IndexGitHubItems(ctx context.Context, st *store.Store, items []GitHubItem) (int, int, error) {
	if len(items) == 0 {
		return 0, 0, nil
	}
	cfg := st.Config()
	chunkCfg := chunking.Config{
		Strategy:   chunking.StrategyRecursive,
		SizeUnit:   chunking.SizeUnitRunes,
		Size:       3500,
		Overlap:    250,
		Separators: []string{"\n## ", "\n\n", "\n", ". ", " ", ""},
	}

	var itemParentsToReplace [][]byte
	var itemChunks []pendingChunk

	var commentParentsToReplace [][]byte
	var commentChunks []pendingChunk

	itemChunksWritten := 0
	commentChunksWritten := 0

	flushItems := func() error {
		if len(itemParentsToReplace) > 0 {
			if _, err := st.GHItems.DeleteChunkedDocuments(itemParentsToReplace); err != nil {
				return fmt.Errorf("delete stale gh_items chunks: %w", err)
			}
		}
		if st.HasEmbedder() && len(itemChunks) > 0 {
			texts := make([][]byte, len(itemChunks))
			for i := range itemChunks {
				texts[i] = itemChunks[i].bodyText
			}
			vecs, err := st.EmbedTexts(ctx, texts)
			if err != nil {
				return fmt.Errorf("embed gh_items: %w", err)
			}
			for i := range itemChunks {
				itemChunks[i].doc["embedding"] = vecs[i]
			}
		}
		if len(itemChunks) > 0 {
			ids := make([][]byte, len(itemChunks))
			docs := make([][]byte, len(itemChunks))
			for i := range itemChunks {
				ids[i] = itemChunks[i].id
				raw, err := json.Marshal(itemChunks[i].doc)
				if err != nil {
					return err
				}
				docs[i] = raw
			}
			if _, err := st.GHItems.InsertBatch(ids, docs); err != nil {
				return fmt.Errorf("insert gh_items batch: %w", err)
			}
			itemChunksWritten += len(itemChunks)
		}
		itemParentsToReplace = itemParentsToReplace[:0]
		itemChunks = itemChunks[:0]
		return nil
	}

	flushComments := func() error {
		if len(commentParentsToReplace) > 0 {
			if _, err := st.GHComments.DeleteChunkedDocuments(commentParentsToReplace); err != nil {
				return fmt.Errorf("delete stale gh_comments chunks: %w", err)
			}
		}
		if st.HasEmbedder() && len(commentChunks) > 0 {
			texts := make([][]byte, len(commentChunks))
			for i := range commentChunks {
				texts[i] = commentChunks[i].bodyText
			}
			vecs, err := st.EmbedTexts(ctx, texts)
			if err != nil {
				return fmt.Errorf("embed gh_comments: %w", err)
			}
			for i := range commentChunks {
				commentChunks[i].doc["embedding"] = vecs[i]
			}
		}
		if len(commentChunks) > 0 {
			ids := make([][]byte, len(commentChunks))
			docs := make([][]byte, len(commentChunks))
			for i := range commentChunks {
				ids[i] = commentChunks[i].id
				raw, err := json.Marshal(commentChunks[i].doc)
				if err != nil {
					return err
				}
				docs[i] = raw
			}
			if _, err := st.GHComments.InsertBatch(ids, docs); err != nil {
				return fmt.Errorf("insert gh_comments batch: %w", err)
			}
			commentChunksWritten += len(commentChunks)
		}
		commentParentsToReplace = commentParentsToReplace[:0]
		commentChunks = commentChunks[:0]
		return nil
	}

	for _, it := range items {
		if err := ctx.Err(); err != nil {
			return itemChunksWritten, commentChunksWritten, err
		}
		parentID := fmt.Sprintf("%s:%d", it.Kind, it.Number)
		itemParentsToReplace = append(itemParentsToReplace, []byte(parentID))

		body := sanitizeUTF8(it.Body)
		if strings.TrimSpace(body) == "" {
			body = it.Title
		}
		chunks, err := chunking.SplitChunks(parentID, body, chunkCfg)
		if err != nil || len(chunks) == 0 {
			chunks = []chunking.Chunk{{ID: parentID + "#0", ParentID: parentID, Ordinal: 0, Kind: chunking.KindChunk, Text: body}}
		}
		labels := it.Labels
		if labels == nil {
			labels = []string{}
		}
		filesStr := strings.Join(it.FilesChanged, "\n")
		labelsStr := strings.Join(labels, " ")
		isBot := cfg.IsBotLogin(it.Author)
		var mergedUnix int64
		if it.MergedAt != nil {
			mergedUnix = it.MergedAt.UTC().Unix()
		}

		for _, ch := range chunks {
			doc := map[string]any{
				"kind":                    it.Kind,
				"number":                  it.Number,
				"title":                   sanitizeUTF8(it.Title),
				"labels_text":             labelsStr,
				"files_changed":           filesStr,
				"body":                    ch.Text,
				chunking.MetaFieldParent:  ch.ParentID,
				chunking.MetaFieldOrdinal: ch.Ordinal,
				chunking.MetaFieldKind:    chunking.KindChunk,
				"meta": map[string]any{
					"kind":          it.Kind,
					"number":        int64(it.Number),
					"state":         it.State,
					"author":        it.Author,
					"is_bot":        isBot,
					"url":           it.URL,
					"labels":        labels,
					"files_changed": it.FilesChanged,
					"comment_count": len(it.Comments),
					"chunk_count":   len(chunks),
					"created_at":    it.CreatedAt.UTC().Unix(),
					"updated_at":    it.UpdatedAt.UTC().Unix(),
					"merged_at":     mergedUnix,
				},
			}
			itemChunks = append(itemChunks, pendingChunk{
				id:       []byte(ch.ID),
				doc:      doc,
				bodyText: []byte(it.Title + "\n" + ch.Text),
			})
		}

		// Index all comments/reviews/review-thread comments belonging to this item.
		// Delete prior comment chunks for this parent_number first if updating? Each
		// comment has its own stable node ID so deleting by comment parent ID cleanly
		// handles edits and prevents duplicates.
		for _, cm := range it.Comments {
			cmBody := sanitizeUTF8(cm.Body)
			if strings.TrimSpace(cmBody) == "" {
				continue
			}
			cmParentID := fmt.Sprintf("comment:%s:%d:%s", it.Kind, it.Number, store.EncodeParentID(cm.ID))
			commentParentsToReplace = append(commentParentsToReplace, []byte(cmParentID))
			cmChunks, err := chunking.SplitChunks(cmParentID, cmBody, chunkCfg)
			if err != nil || len(cmChunks) == 0 {
				cmChunks = []chunking.Chunk{{ID: cmParentID + "#0", ParentID: cmParentID, Ordinal: 0, Kind: chunking.KindChunk, Text: cmBody}}
			}
			cmIsBot := cfg.IsBotLogin(cm.Author)
			for _, ch := range cmChunks {
				doc := map[string]any{
					"parent_kind":             it.Kind,
					"parent_number":           it.Number,
					"parent_title":            sanitizeUTF8(it.Title),
					"comment_kind":            cm.CommentKind,
					"review_path":             cm.ReviewPath,
					"body":                    ch.Text,
					chunking.MetaFieldParent:  ch.ParentID,
					chunking.MetaFieldOrdinal: ch.Ordinal,
					chunking.MetaFieldKind:    chunking.KindChunk,
					"meta": map[string]any{
						"parent_kind":   it.Kind,
						"parent_number": int64(it.Number),
						"parent_url":    it.URL,
						"comment_id":    cm.ID,
						"comment_kind":  cm.CommentKind,
						"author":        cm.Author,
						"is_bot":        cmIsBot,
						"state":         cm.State,
						"review_path":   cm.ReviewPath,
						"review_line":   cm.ReviewLine,
						"url":           cm.URL,
						"chunk_count":   len(cmChunks),
						"created_at":    cm.CreatedAt.UTC().Unix(),
						"updated_at":    cm.UpdatedAt.UTC().Unix(),
					},
				}
				commentChunks = append(commentChunks, pendingChunk{
					id:       []byte(ch.ID),
					doc:      doc,
					bodyText: []byte(it.Title + "\n" + cm.ReviewPath + "\n" + ch.Text),
				})
			}
		}

		if len(itemChunks) >= 256 {
			if err := flushItems(); err != nil {
				return itemChunksWritten, commentChunksWritten, err
			}
		}
		if len(commentChunks) >= 512 {
			if err := flushComments(); err != nil {
				return itemChunksWritten, commentChunksWritten, err
			}
		}
	}
	if err := flushItems(); err != nil {
		return itemChunksWritten, commentChunksWritten, err
	}
	if err := flushComments(); err != nil {
		return itemChunksWritten, commentChunksWritten, err
	}
	return itemChunksWritten, commentChunksWritten, nil
}

// SyncGitHub incrementally fetches updated issues/PRs/comments from GitHub (or
// replays from local JSONL cache if fromCacheOnly is true), updates the local
// cache, indexes into TreeDB, and updates the sync_state watermark.
func SyncGitHub(ctx context.Context, st *store.Store, client *GitHubClient, fromCacheOnly bool) (GitHubSyncStats, error) {
	cfg := st.Config()
	if cfg.DisableGitHub || strings.TrimSpace(cfg.GitHubRepo) == "" {
		return GitHubSyncStats{}, nil
	}
	prev, _, _ := st.GetSyncState("github")

	if fromCacheOnly {
		cached, err := LoadGitHubCache(cfg.GitHubCacheDir())
		if err != nil {
			return GitHubSyncStats{}, err
		}
		var stats GitHubSyncStats
		stats.FromCacheOnly = true
		for _, it := range cached {
			if it.Kind == "issue" {
				stats.IssuesFetched++
				if it.UpdatedAt.After(stats.LatestIssueAt) {
					stats.LatestIssueAt = it.UpdatedAt
				}
			} else {
				stats.PRsFetched++
				if it.UpdatedAt.After(stats.LatestPRAt) {
					stats.LatestPRAt = it.UpdatedAt
				}
			}
			stats.CommentsFetched += len(it.Comments)
		}
		if _, _, err := IndexGitHubItems(ctx, st, cached); err != nil {
			return stats, err
		}
		_ = st.PutSyncState("github", store.SyncStateRecord{
			GitHubRepo:    cfg.GitHubRepo,
			IssuesCount:   stats.IssuesFetched,
			PRsCount:      stats.PRsFetched,
			CommentsCount: stats.CommentsFetched,
			LastIssueAt:   stats.LatestIssueAt,
			LastPRAt:      stats.LatestPRAt,
			SyncedAt:      time.Now().UTC(),
		})
		return stats, nil
	}

	if client == nil {
		var err error
		client, err = NewGitHubClient("")
		if err != nil {
			return GitHubSyncStats{}, err
		}
	}

	stats, err := client.FetchUpdatedSince(ctx, cfg.GitHubRepo, prev.LastIssueAt, prev.LastPRAt, func(batch []GitHubItem) error {
		if err := AppendGitHubCache(cfg.GitHubCacheDir(), batch); err != nil {
			return err
		}
		_, _, err := IndexGitHubItems(ctx, st, batch)
		return err
	})
	if err != nil {
		return stats, err
	}

	latestIssue := prev.LastIssueAt
	if stats.LatestIssueAt.After(latestIssue) {
		latestIssue = stats.LatestIssueAt
	}
	latestPR := prev.LastPRAt
	if stats.LatestPRAt.After(latestPR) {
		latestPR = stats.LatestPRAt
	}
	// Derive accurate cumulative counts from TreeDB storage stats or cache.
	rec := store.SyncStateRecord{
		GitHubRepo:    cfg.GitHubRepo,
		IssuesCount:   prev.IssuesCount + stats.IssuesFetched,
		PRsCount:      prev.PRsCount + stats.PRsFetched,
		CommentsCount: prev.CommentsCount + stats.CommentsFetched,
		LastIssueAt:   latestIssue,
		LastPRAt:      latestPR,
		SyncedAt:      time.Now().UTC(),
	}
	if prev.LastIssueAt.IsZero() && prev.LastPRAt.IsZero() {
		rec.IssuesCount = stats.IssuesFetched
		rec.PRsCount = stats.PRsFetched
		rec.CommentsCount = stats.CommentsFetched
	}
	_ = st.PutSyncState("github", rec)
	return stats, nil
}

func sanitizeUTF8(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, " ")
	}
	return config.SanitizeIndexText(s)
}
