package coord

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/snissn/treedb-repo-mcp/internal/doccodec"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
)

// ExtendAgentLeasesPassive cheaply renews active leases held by agentID (or its
// canonical session) when the agent demonstrates active work (MCP tool calls or
// presence heartbeats). Throttled to at most once every 60s per agent in memory
// to avoid COW write amplification, and skips short-lived test leases (<120s).
func (s *Service) ExtendAgentLeasesPassive(agentID, sessionID string) int {
	if s == nil || s.readOnly || s.leaseCol == nil {
		return 0
	}
	if s.leaseCount.Load() == 0 {
		return 0
	}
	aid := strings.TrimSpace(agentID)
	low := strings.ToLower(aid)
	sessLow := strings.ToLower(strings.TrimSpace(sessionID))
	if low == "" && !isCanonicalSessionID(sessLow) {
		return 0
	}

	now := s.now()
	nowUnix := now.Unix()
	throttleKey := low
	if isCanonicalSessionID(sessLow) {
		throttleKey = "s:" + sessLow
	}

	s.leaseRenewMu.Lock()
	if s.lastLeaseAutoRenew == nil {
		s.lastLeaseAutoRenew = make(map[string]int64)
	}
	if last, ok := s.lastLeaseAutoRenew[throttleKey]; ok && nowUnix-last < leaseAutoRenewThrottleSec {
		s.leaseRenewMu.Unlock()
		return 0
	}
	s.lastLeaseAutoRenew[throttleKey] = nowUnix
	s.leaseRenewMu.Unlock()

	extended := 0
	needFlush := false
	func() {
		unlock := s.lockWrite()
		defer unlock()
		if s.closed || s.leaseCol == nil {
			return
		}
		canonSess, aliasLowers := s.resolveSessionIdentityLocked(aid, sessionID)
		_ = doccodec.ForEachJSON(s.leaseCol, 0, func(id, raw []byte) error {
			var rec LeaseRecord
			if err := DecodeLeaseRecord(raw, &rec); err != nil {
				return nil
			}
			if rec.State != "active" || rec.TTLSec < leaseMinAutoLifecycleTTL {
				return nil
			}
			// Only extend leases that are still active (not already expired/stale).
			if nowUnix >= rec.ExpiresAt {
				return nil
			}
			// Skip write if lease was already refreshed within the last 60s.
			if rec.ExpiresAt-nowUnix >= rec.TTLSec-leaseAutoRenewThrottleSec {
				return nil
			}
			if !leaseMatchesHolderIdentity(rec, low, canonSess, aliasLowers) {
				return nil
			}
			rec.LastHeartbeatAt = nowUnix
			rec.LastHeartbeatISO = now.Format(time.RFC3339)
			rec.ExpiresAt = nowUnix + rec.TTLSec
			rec.ExpiresAtISO = now.Add(time.Duration(rec.TTLSec) * time.Second).Format(time.RFC3339)
			rec.HeartbeatCount++
			rec.ExpiryNotifiedAt = 0
			populateLeaseLowerFields(&rec)
			if encoded, err := jsoncodec.Marshal(rec); err == nil {
				if err := s.putDoc(s.leaseCol, id, encoded); err == nil {
					extended++
					needFlush = true
				}
			}
			return nil
		})
	}()
	if needFlush {
		_ = s.flushUnlocked()
	}
	return extended
}

func leaseMatchesHolderIdentity(rec LeaseRecord, agentLow, canonSess string, aliasLowers map[string]struct{}) bool {
	recSess := strings.ToLower(strings.TrimSpace(rec.HolderSessionID))
	if canonSess != "" && isCanonicalSessionID(recSess) {
		return recSess == canonSess
	}
	recHolder := strings.ToLower(strings.TrimSpace(rec.HolderAgentID))
	if recHolder == "" {
		return false
	}
	if agentLow != "" && recHolder == agentLow {
		return true
	}
	_, ok := aliasLowers[recHolder]
	return ok
}

// NotifyExpiringLeases scans open leases (TTL >= 120s) whose expiry is within
// warnWindow (or already elapsed) and sends at most ONE high-priority wake-up
// message from "treedb-lease-monitor" per TTL cycle so silent agents can either
// heartbeat (if still working) or release (if done).
func (s *Service) NotifyExpiringLeases(ctx context.Context, warnWindow time.Duration) int {
	if s == nil || s.readOnly || s.leaseCol == nil || s.msgCol == nil {
		return 0
	}
	if s.leaseCount.Load() == 0 {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	warnSec := int64(warnWindow.Seconds())
	if warnSec < 0 {
		warnSec = 0
	}

	type pendingPing struct {
		rec        LeaseRecord
		expired    bool
		remainingS int64
	}
	var toNotify []pendingPing
	needFlush := false

	func() {
		unlock := s.lockWrite()
		defer unlock()
		if s.closed || s.leaseCol == nil {
			return
		}
		now := s.now()
		nowUnix := now.Unix()
		_ = doccodec.ForEachJSON(s.leaseCol, 0, func(id, raw []byte) error {
			var rec LeaseRecord
			if err := DecodeLeaseRecord(raw, &rec); err != nil {
				return nil
			}
			if rec.State != "active" || rec.TTLSec < leaseMinAutoLifecycleTTL || rec.ExpiryNotifiedAt > 0 {
				return nil
			}
			if strings.TrimSpace(rec.HolderAgentID) == "" {
				return nil
			}
			rem := rec.ExpiresAt - nowUnix
			if rem > warnSec {
				return nil
			}
			rec.ExpiryNotifiedAt = nowUnix
			if encoded, err := jsoncodec.Marshal(rec); err == nil {
				if err := s.putDoc(s.leaseCol, id, encoded); err == nil {
					needFlush = true
					toNotify = append(toNotify, pendingPing{
						rec:        rec,
						expired:    rem <= 0,
						remainingS: rem,
					})
				}
			}
			return nil
		})
	}()
	if needFlush {
		_ = s.flushUnlocked()
	}

	sent := 0
	for _, item := range toNotify {
		if ctx.Err() != nil {
			break
		}
		rec := item.rec
		var statusLine string
		if item.expired {
			statusLine = fmt.Sprintf("Lease %q (lease_id=%s) has EXPIRED (%ds overdue).", rec.Resource, rec.LeaseID, -item.remainingS)
		} else {
			statusLine = fmt.Sprintf("Lease %q (lease_id=%s) expires in %ds.", rec.Resource, rec.LeaseID, item.remainingS)
		}
		body := fmt.Sprintf(
			"%s If you are still actively working on this resource, renew it with agent_lease(action=\"heartbeat\", lease_id=%q). If your work is finished, release it with agent_lease(action=\"release\", lease_id=%q) so /dashboard stays clean.",
			statusLine, rec.LeaseID, rec.LeaseID,
		)
		subject := fmt.Sprintf("Lease expiring: %s", rec.Resource)
		if item.expired {
			subject = fmt.Sprintf("Lease expired (stale): %s", rec.Resource)
		}
		if _, err := s.SendMessage(ctx, SendMessageInput{
			FromAgentID: leaseMonitorAgentID,
			ToAgentID:   rec.HolderAgentID,
			Subject:     subject,
			Body:        body,
			Repo:        rec.Repo,
			TaskRef:     rec.Resource,
			Priority:    "high",
		}); err == nil {
			sent++
		}
	}
	return sent
}
