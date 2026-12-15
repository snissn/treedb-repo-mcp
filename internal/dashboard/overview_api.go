package dashboard

import (
	"context"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tree-db/treedb-repo-mcp/internal/coord"
	"github.com/tree-db/treedb-repo-mcp/internal/daemon"
	"github.com/tree-db/treedb-repo-mcp/internal/jsoncodec"
	"github.com/tree-db/treedb-repo-mcp/internal/telemetry"
)

const (
	overviewCacheTTL        = 3 * time.Second
	maxOverviewCacheEntries = 16
	overviewStatusCacheAge  = 30 * time.Second
)

type overviewCacheKey struct {
	repo   string
	window string
}

type overviewCacheEntry struct {
	payload   []byte
	cachedAt  time.Time
	expiresAt time.Time
}

type overviewSWRStore struct {
	mu      sync.Mutex
	entries map[overviewCacheKey]overviewCacheEntry
}

func (s *overviewSWRStore) get(key overviewCacheKey, now time.Time) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		return nil, false
	}
	e, ok := s.entries[key]
	if !ok || !now.Before(e.expiresAt) {
		return nil, false
	}
	return e.payload, true
}

func (s *overviewSWRStore) put(key overviewCacheKey, payload []byte, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[overviewCacheKey]overviewCacheEntry, maxOverviewCacheEntries)
	}
	if _, exists := s.entries[key]; !exists && len(s.entries) >= maxOverviewCacheEntries {
		var oldestKey overviewCacheKey
		var oldestTime time.Time
		first := true
		for k, v := range s.entries {
			if first || v.cachedAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.cachedAt
				first = false
			}
		}
		if !first {
			delete(s.entries, oldestKey)
		}
	}
	s.entries[key] = overviewCacheEntry{
		payload:   payload,
		cachedAt:  now,
		expiresAt: now.Add(overviewCacheTTL),
	}
}

func (s *overviewSWRStore) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}

func (h *Handler) overviewCacheLen() int {
	return h.overviewCache.len()
}

type overviewRepoItem struct {
	Name       string `json:"name"`
	Health     string `json:"health"`
	LagCommits int    `json:"lag_commits"`
}

type overviewAgentsSummary struct {
	ActiveTotalCount   int     `json:"active_total_count"`
	WorkingCount       int     `json:"working_count"`
	BlockedCount       int     `json:"blocked_count"`
	PushConnectedCount int     `json:"push_connected_count"`
	InactiveCount      int     `json:"inactive_count"`
	TokenInputTotal    int64   `json:"token_input_total"`
	TokenCacheRead     int64   `json:"token_cache_read"`
	TokenCacheHitPct   float64 `json:"token_cache_hit_pct"`
}

type overviewComputeSummary struct {
	HostsCount    int `json:"hosts_count"`
	TotalSlots    int `json:"total_slots"`
	UsedSlots     int `json:"used_slots"`
	ActiveLeases  int `json:"active_leases"`
	StaleLeases   int `json:"stale_leases"`
	WaitlistCount int `json:"waitlist_count"`
}

type overviewLeasesSummary struct {
	ActiveCount int `json:"active_count"`
	StaleCount  int `json:"stale_count"`
}

type overviewMessagesSummary struct {
	TotalCount   int `json:"total_count"`
	UnackedCount int `json:"unacked_count"`
	UrgentCount  int `json:"urgent_count"`
}

type overviewActivitySummary struct {
	TurnsWindow   int     `json:"turns_window"`
	SessionsCount int     `json:"sessions_count"`
	QueriesWindow int     `json:"queries_window"`
	ErrorRatePct  float64 `json:"error_rate_pct"`
	P95Ms         int64   `json:"p95_ms"`
}

type overviewResponse struct {
	GeneratedAt    string                     `json:"generated_at"`
	Mode           string                     `json:"mode"`
	ActiveRepo     string                     `json:"active_repo"`
	ActiveWindow   string                     `json:"active_window"`
	DefaultRepo    string                     `json:"default_repo"`
	AllowRepoAdmin bool                       `json:"allow_repo_admin"`
	OverallHealth  string                     `json:"overall_health"`
	RepoCount      int                        `json:"repo_count"`
	TotalDiskMiB   float64                    `json:"total_disk_mib"`
	ReposList      []overviewRepoItem         `json:"repos_list"`
	Agents         overviewAgentsSummary      `json:"agents"`
	Compute        overviewComputeSummary     `json:"compute"`
	Leases         overviewLeasesSummary      `json:"leases"`
	Messages       overviewMessagesSummary    `json:"messages"`
	Activity       overviewActivitySummary    `json:"activity"`
	StorageAlerts  []telemetry.StorageWarning `json:"storage_alerts"`
	AutoReview     map[string]any             `json:"auto_review"`
}

// overviewAutoReviewSummary returns the auto-review status summary for /api/overview.
// Provisional stub until PR #463 (#438) merges and exposes h.autoReviewSummary().
func (h *Handler) overviewAutoReviewSummary() map[string]any {
	return map[string]any{
		"enabled": false,
		"counts":  map[string]any{},
	}
}

func (h *Handler) handleOverview(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	q := r.URL.Query()
	repoFilter := h.canonicalRepoFilter(q.Get("repo"))
	windowLabel, windowDur := parseWindowParam(q.Get("window"))
	fresh := strings.EqualFold(strings.TrimSpace(q.Get("fresh")), "1") ||
		strings.EqualFold(strings.TrimSpace(q.Get("fresh")), "true")

	cacheKey := overviewCacheKey{repo: repoFilter, window: windowLabel}
	if !fresh {
		if cached, ok := h.overviewCache.get(cacheKey, now); ok {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(cached)
			return
		}
	}

	resp := h.buildOverview(r.Context(), now, repoFilter, windowLabel, windowDur)
	encoded, err := jsoncodec.Marshal(resp)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	h.overviewCache.put(cacheKey, encoded, now)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (h *Handler) buildOverview(
	ctx context.Context,
	now time.Time,
	repoFilter, windowLabel string,
	windowDur time.Duration,
) overviewResponse {
	out := overviewResponse{
		GeneratedAt:   now.Format(time.RFC3339),
		Mode:          "memory-serve",
		ActiveRepo:    repoFilter,
		ActiveWindow:  windowLabel,
		OverallHealth: "green",
		ReposList:     []overviewRepoItem{},
		StorageAlerts: []telemetry.StorageWarning{},
		AutoReview:    h.overviewAutoReviewSummary(),
	}

	// Strictly read-only load of h.hygieneCache — NEVER spawns a disk hygiene scan.
	if entry := h.hygieneCache.Load(); entry != nil && entry.report != nil && len(entry.report.Warnings) > 0 {
		out.StorageAlerts = entry.report.Warnings
	}

	coordSvc := h.coordService()
	var wg sync.WaitGroup

	// Leg 1: Cached repo metadata (multi-repo mode only; zero MultiStatusWithQueries24h walk).
	var statusRep daemon.MultiStatusReport
	var allowRepoAdmin bool
	if h.md != nil {
		out.Mode = "multi-repo"
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg := h.md.RegistryConfigSnapshot()
			allowRepoAdmin = reg.AllowRepoAdmin
			statusRep = h.md.MultiStatusCached(overviewStatusCacheAge)
		}()
	}

	// Leg 2: Fast active agents summary (PresenceOnly; zero mailbox scan).
	var agentSum coord.AgentListSummary
	if coordSvc != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, agentSum = coordSvc.CurrentAgents(ctx, repoFilter, "", 1)
		}()
	}

	// Leg 3: Compute pool snapshot + leases + messages summary.
	var compSnap coord.ComputePoolSnapshot
	var compOK bool
	var lSum leaseSummary
	var mSum messageSummary
	if coordSvc != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if snap, err := coordSvc.ComputePoolSnapshot(ctx); err == nil {
				compSnap = snap
				compOK = true
			}
			allLeases := coordSvc.ListLeases(ctx, coord.LeaseFilter{
				Repo:   repoFilter,
				Status: "all",
				Limit:  200,
			})
			lSum = summarizeLeases(allLeases)
			var msgSince int64
			if windowDur > 0 {
				msgSince = now.Add(-windowDur).Unix()
			}
			msgs := coordSvc.ListMessages(ctx, coord.MessageListOptions{
				Repo:      repoFilter,
				SinceUnix: msgSince,
				Limit:     100,
			})
			mSum = summarizeMessages(msgs)
		}()
	}

	// Leg 4: Activity counts (counts only via DashboardSnapshotFiltered(..., 1, 1) or standalone coord).
	var act overviewActivitySummary
	if h.md != nil && h.md.ControlStore() != nil {
		cs := h.md.ControlStore()
		wg.Add(1)
		go func() {
			defer wg.Done()
			ov, _, sess, _, _ := cs.DashboardSnapshotFiltered(now, windowDur, repoFilter, 1, 1)
			act = overviewActivitySummary{
				TurnsWindow:   ov.Turns24h,
				SessionsCount: len(sess),
				QueriesWindow: ov.Queries24h,
				ErrorRatePct:  ov.ErrorRatePct24h,
				P95Ms:         ov.P95LatencyMs24h,
			}
		}()
	} else if coordSvc != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sinceMin := int(windowDur.Minutes())
			csess, cturns := coordSvc.ListTurnsAndSessions(repoFilter, "", "", sinceMin, 100)
			act = overviewActivitySummary{
				TurnsWindow:   len(cturns),
				SessionsCount: len(csess),
			}
		}()
	}

	wg.Wait()

	if h.md != nil {
		out.DefaultRepo = statusRep.DefaultRepo
		out.AllowRepoAdmin = allowRepoAdmin
		if statusRep.OverallHealth != "" {
			out.OverallHealth = statusRep.OverallHealth
		}
		out.RepoCount = statusRep.RepoCount
		reposList := make([]overviewRepoItem, 0, len(statusRep.Summaries))
		var diskMiB float64
		for _, s := range statusRep.Summaries {
			diskMiB += s.DiskMiB
			reposList = append(reposList, overviewRepoItem{
				Name:       s.Name,
				Health:     s.Health,
				LagCommits: s.LagCommits,
			})
		}
		out.TotalDiskMiB = math.Round(diskMiB*10) / 10
		out.ReposList = reposList
	}

	out.Agents = overviewAgentsSummary{
		ActiveTotalCount:   agentSum.ActiveTotalCount,
		WorkingCount:       agentSum.WorkingCount,
		BlockedCount:       agentSum.BlockedCount,
		PushConnectedCount: agentSum.PushConnectedCount,
		InactiveCount:      agentSum.InactiveCount,
		TokenInputTotal:    agentSum.TokenInputTotal,
		TokenCacheRead:     agentSum.TokenCacheRead,
		TokenCacheHitPct:   agentSum.TokenCacheHitPct,
	}

	if compOK {
		out.Compute = overviewComputeSummary{
			HostsCount:    len(compSnap.Hosts),
			TotalSlots:    compSnap.TotalSlots,
			UsedSlots:     compSnap.UsedSlots,
			ActiveLeases:  compSnap.ActiveLeases,
			StaleLeases:   compSnap.StaleLeases,
			WaitlistCount: compSnap.WaitlistCount,
		}
	}

	out.Leases = overviewLeasesSummary{
		ActiveCount: lSum.ActiveCount,
		StaleCount:  lSum.StaleCount,
	}

	out.Messages = overviewMessagesSummary{
		TotalCount:   mSum.TotalCount,
		UnackedCount: mSum.UnackedCount,
		UrgentCount:  mSum.UrgentCount,
	}

	out.Activity = act
	return out
}
