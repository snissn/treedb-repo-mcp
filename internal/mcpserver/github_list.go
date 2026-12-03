package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/buger/jsonparser"

	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
	"github.com/snissn/treedb-repo-mcp/internal/search"
)

const (
	maxGitHubRefreshTimeout  = 20 * time.Second
	maxGitHubRefreshCacheCap = 256
)

type ghRefreshCall struct {
	done chan struct{}
	err  error
}

func decodeListGitHubOpenMeta(data []byte, sel *repoSelector, maxAgeSec *int64) error {
	*sel = repoSelector{}
	*maxAgeSec = 0
	var scratch []byte
	return jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		var err error
		switch string(key) {
		case "repo":
			sel.Repo, err = jsoncodec.String(val, dt, &scratch)
		case "repos":
			sel.Repos, err = jsoncodec.StringSlice(val, dt, &scratch)
		case "max_age_sec":
			*maxAgeSec, err = jsoncodec.Int64(val, dt)
		}
		return err
	})
}

func canonicalGHRefreshKey(name string) string {
	k := strings.ToLower(strings.TrimSpace(name))
	if k == "" {
		return "__default__"
	}
	return k
}

// runSingleFlightGitHubRefresh coalesces concurrent stale-cache GitHub refreshes
// for the same canonical repository into at most 1 TriggerSync(syncCtx, false, true, false)
// call. Must NEVER be called while holding s.runtimeMu.
func (s *Server) runSingleFlightGitHubRefresh(ctx context.Context, repoName string, checkedAt time.Time, ctrl SyncController) error {
	if ctrl == nil {
		return nil
	}
	key := canonicalGHRefreshKey(repoName)

	s.ghRefreshMu.Lock()
	if s.ghRefreshInflight == nil {
		s.ghRefreshInflight = make(map[string]*ghRefreshCall)
	}
	if existing, ok := s.ghRefreshInflight[key]; ok {
		s.ghRefreshMu.Unlock()
		select {
		case <-existing.done:
			return existing.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if lastOK, ok := s.ghRefreshLastOK[key]; ok && !lastOK.Before(checkedAt) {
		// Another concurrent caller completed a refresh after this caller checked
		// staleness, so we can reuse that fresh state without polling GitHub again.
		s.ghRefreshMu.Unlock()
		return nil
	}
	call := &ghRefreshCall{done: make(chan struct{})}
	s.ghRefreshInflight[key] = call
	s.ghRefreshMu.Unlock()

	// Bounded timeout min(ctx deadline, 20s) executed completely outside runtimeMu & ghRefreshMu.
	syncCtx, cancel := context.WithTimeout(ctx, maxGitHubRefreshTimeout)
	defer cancel()

	var syncErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				syncErr = fmt.Errorf("github refresh panic: %v", r)
			}
			call.err = syncErr
			s.ghRefreshMu.Lock()
			if syncErr == nil {
				if s.ghRefreshLastOK == nil {
					s.ghRefreshLastOK = make(map[string]time.Time)
				}
				if len(s.ghRefreshLastOK) >= maxGitHubRefreshCacheCap {
					var oldestKey string
					var oldestTime time.Time
					for k, ts := range s.ghRefreshLastOK {
						if oldestKey == "" || ts.Before(oldestTime) {
							oldestKey = k
							oldestTime = ts
						}
					}
					if oldestKey != "" {
						delete(s.ghRefreshLastOK, oldestKey)
					}
				}
				s.ghRefreshLastOK[key] = time.Now()
			}
			delete(s.ghRefreshInflight, key)
			s.ghRefreshMu.Unlock()
			close(call.done)
		}()
		_, syncErr = ctrl.TriggerSync(syncCtx, false, true, false)
	}()

	return syncErr
}

// handleListGitHubOpen executes list_github_open without holding s.runtimeMu.RLock()
// across TriggerSync (preventing AB-BA deadlocks with Server.SwapStore).
func (s *Server) handleListGitHubOpen(ctx context.Context, args jsoncodec.RawMessage) toolCallResult {
	start := time.Now()

	var sel repoSelector
	var maxAgeSec int64
	if err := decodeListGitHubOpenMeta(args, &sel, &maxAgeSec); err != nil {
		return errToolResult("invalid arguments for list_github_open: " + err.Error())
	}
	var opts search.GitHubOpenOptions
	if err := search.DecodeGitHubOpenOptions(args, &opts); err != nil {
		return errToolResult("invalid arguments for list_github_open: " + err.Error())
	}
	if err := search.ValidateGitHubOpenOptions(opts); err != nil {
		return errToolResult(err.Error())
	}

	type staleTarget struct {
		name string
		ctrl SyncController
	}

	// Step 1: Briefly hold runtimeMu.RLock() to resolve targets and inspect staleness.
	checkedAt := time.Now()
	s.runtimeMu.RLock()
	initialTargets, err := s.resolveSearchTargets(sel)
	if err != nil {
		s.runtimeMu.RUnlock()
		return errToolResult(err.Error())
	}
	var staleTargets []staleTarget
	if maxAgeSec > 0 {
		maxAge := time.Duration(maxAgeSec) * time.Second
		for _, t := range initialTargets {
			if t.Store == nil || t.Ctrl == nil {
				continue
			}
			rec, ok, stErr := t.Store.GetSyncState("github")
			if stErr != nil || !ok || rec.SyncedAt.IsZero() || time.Since(rec.SyncedAt) > maxAge {
				staleTargets = append(staleTargets, staleTarget{
					name: t.Name,
					ctrl: t.Ctrl,
				})
			}
		}
	}
	// Fast path: no refresh needed — run ListGitHubOpen directly under the current RLock.
	if len(staleTargets) == 0 {
		res, qErr := s.runFanOutGitHubOpen(ctx, initialTargets, opts, false, nil, start)
		s.runtimeMu.RUnlock()
		if qErr != nil {
			return errToolResult(qErr.Error())
		}
		return jsonToolResult(res)
	}
	multiTarget := len(initialTargets) > 1
	s.runtimeMu.RUnlock()

	// Step 2: Execute per-repo single-flight refreshes OUTSIDE runtimeMu.RLock().
	type refreshOutcome struct {
		name string
		err  error
	}
	outcomes := make([]refreshOutcome, len(staleTargets))
	if len(staleTargets) == 1 {
		outcomes[0] = refreshOutcome{
			name: staleTargets[0].name,
			err:  s.runSingleFlightGitHubRefresh(ctx, staleTargets[0].name, checkedAt, staleTargets[0].ctrl),
		}
	} else {
		var wg sync.WaitGroup
		for i, st := range staleTargets {
			wg.Add(1)
			go func(idx int, tgt staleTarget) {
				defer wg.Done()
				outcomes[idx] = refreshOutcome{
					name: tgt.name,
					err:  s.runSingleFlightGitHubRefresh(ctx, tgt.name, checkedAt, tgt.ctrl),
				}
			}(i, st)
		}
		wg.Wait()
	}

	refreshedAny := false
	var refreshNotes []string
	for _, o := range outcomes {
		if o.err != nil {
			if multiTarget && o.name != "" {
				refreshNotes = append(refreshNotes, fmt.Sprintf("[%s] stale cache served: github refresh failed: %v", o.name, o.err))
			} else {
				refreshNotes = append(refreshNotes, fmt.Sprintf("stale cache served: github refresh failed: %v", o.err))
			}
		} else {
			refreshedAny = true
		}
	}

	// Step 3: Re-acquire runtimeMu.RLock(), re-resolve active RepoTarget handles
	// (picking up any reopened Store/Engine after SwapStore), and read cached TreeDB items.
	s.runtimeMu.RLock()
	targets, err := s.resolveSearchTargets(sel)
	if err != nil {
		s.runtimeMu.RUnlock()
		return errToolResult(err.Error())
	}
	res, qErr := s.runFanOutGitHubOpen(ctx, targets, opts, refreshedAny, refreshNotes, start)
	s.runtimeMu.RUnlock()
	if qErr != nil {
		return errToolResult(qErr.Error())
	}
	return jsonToolResult(res)
}

func (s *Server) runFanOutGitHubOpen(
	ctx context.Context,
	targets []RepoTarget,
	opts search.GitHubOpenOptions,
	refreshed bool,
	refreshNotes []string,
	start time.Time,
) (search.GitHubOpenResponse, error) {
	if len(targets) == 0 {
		return search.GitHubOpenResponse{}, errors.New("no repository targets available")
	}
	if len(targets) == 1 {
		if targets[0].Engine == nil {
			return search.GitHubOpenResponse{}, errors.New("repository search engine is temporarily unavailable (reopen pending)")
		}
		res, err := targets[0].Engine.ListGitHubOpen(ctx, opts)
		if err != nil {
			return search.GitHubOpenResponse{}, err
		}
		res.Refreshed = refreshed
		if len(refreshNotes) > 0 {
			res.Notes = append(res.Notes, refreshNotes...)
		}
		if s.multiMode {
			if targets[0].Name != "" {
				res.Repo = targets[0].Name
			}
			for i := range res.Items {
				if res.Items[i].Repo == "" {
					res.Items[i].Repo = targets[0].Name
				}
			}
		} else if res.Repo == "" && targets[0].Name != "" {
			res.Repo = targets[0].Name
		}
		res.ElapsedMs = float64(time.Since(start).Microseconds()) / 1000.0
		return res, nil
	}

	type partResult struct {
		name string
		res  search.GitHubOpenResponse
		err  error
	}
	parts := make([]partResult, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func(idx int, tgt RepoTarget) {
			defer wg.Done()
			if tgt.Engine == nil {
				parts[idx] = partResult{name: tgt.Name, err: errors.New("repository search engine is temporarily unavailable (reopen pending)")}
				return
			}
			r, err := tgt.Engine.ListGitHubOpen(ctx, opts)
			parts[idx] = partResult{name: tgt.Name, res: r, err: err}
		}(i, t)
	}
	wg.Wait()

	limit := opts.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	merged := search.GitHubOpenResponse{
		Refreshed: refreshed,
		Items:     []search.GitHubOpenItem{},
	}
	if len(refreshNotes) > 0 {
		merged.Notes = append(merged.Notes, refreshNotes...)
	}

	var allItems []search.GitHubOpenItem
	var errs []string
	anyChildTruncated := false
	hasSyncedMeta := false
	var worstAgeSec int64
	var oldestSyncedAt string

	for _, p := range parts {
		if p.err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", p.name, p.err))
			continue
		}
		if merged.State == "" {
			merged.State = p.res.State
		}
		if merged.Scope == "" {
			merged.Scope = p.res.Scope
		}
		merged.TotalMatching += p.res.TotalMatching
		if p.res.Truncated {
			anyChildTruncated = true
		}
		if p.res.GitHubSyncedAt != "" {
			if !hasSyncedMeta || p.res.CacheAgeSec > worstAgeSec || (p.res.CacheAgeSec == worstAgeSec && p.res.GitHubSyncedAt < oldestSyncedAt) {
				hasSyncedMeta = true
				worstAgeSec = p.res.CacheAgeSec
				oldestSyncedAt = p.res.GitHubSyncedAt
			}
		}
		for _, it := range p.res.Items {
			it.Repo = p.name
			allItems = append(allItems, it)
		}
		for _, note := range p.res.Notes {
			merged.Notes = append(merged.Notes, fmt.Sprintf("[%s] %s", p.name, note))
		}
	}
	if len(errs) == len(targets) {
		return search.GitHubOpenResponse{}, errors.New(strings.Join(errs, "; "))
	}
	if len(errs) > 0 {
		merged.Notes = append(merged.Notes, "partial repo errors: "+strings.Join(errs, "; "))
	}

	search.SortGitHubOpenItems(allItems)
	truncated := anyChildTruncated || len(allItems) > limit
	if len(allItems) > limit {
		allItems = allItems[:limit]
	}
	if allItems == nil {
		allItems = []search.GitHubOpenItem{}
	}

	merged.Items = allItems
	merged.Truncated = truncated
	if hasSyncedMeta {
		merged.GitHubSyncedAt = oldestSyncedAt
		merged.CacheAgeSec = worstAgeSec
	}
	merged.ElapsedMs = float64(time.Since(start).Microseconds()) / 1000.0
	return merged, nil
}
