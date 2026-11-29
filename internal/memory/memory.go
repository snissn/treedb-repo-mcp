package memory

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/snissn/gomap/TreeDB/collections"

	"github.com/snissn/treedb-repo-mcp/internal/store"
)

const (
	maxMemoryBodyBytes = 64 << 10 // 64 KiB
	defaultRecallTopK  = 10
	maxRecallTopK      = 100
)

var validKinds = map[string]bool{
	"fact":       true,
	"decision":   true,
	"gotcha":     true,
	"preference": true,
	"procedure":  true,
}

// MemoryRecord is the persisted document stored inside TreeDB's agent_memories collection.
type MemoryRecord struct {
	ID                string   `json:"id"`
	Namespace         string   `json:"namespace"`
	Kind              string   `json:"kind"`
	Title             string   `json:"title,omitempty"`
	Body              string   `json:"body"`
	Tags              []string `json:"tags,omitempty"`
	TagsText          string   `json:"tags_text,omitempty"`
	LinkedPaths       []string `json:"linked_paths,omitempty"`
	LinkedSymbols     []string `json:"linked_symbols,omitempty"`
	LinkedText        string   `json:"linked_text,omitempty"`
	LinkedCommitSHA   string   `json:"linked_commit_sha,omitempty"`
	Version           int      `json:"version"`
	SupersedesID      string   `json:"supersedes_id,omitempty"`
	SupersededBy      string   `json:"superseded_by,omitempty"`
	InvalidatedReason string   `json:"invalidated_reason,omitempty"`
	Active            bool     `json:"active"`
	CreatedAt         int64    `json:"created_at"`
	UpdatedAt         int64    `json:"updated_at"`
	ExpiresAt         int64    `json:"expires_at,omitempty"`
}

// MemoryView is the external representation returned by Retain, Recall, and Invalidate,
// enriched with optional code-drift telemetry and multi-repo provenance.
type MemoryView struct {
	ID                string   `json:"id"`
	Repo              string   `json:"repo,omitempty"`
	Score             float64  `json:"score,omitempty"`
	Namespace         string   `json:"namespace"`
	Kind              string   `json:"kind"`
	Title             string   `json:"title,omitempty"`
	Body              string   `json:"body"`
	Tags              []string `json:"tags,omitempty"`
	LinkedPaths       []string `json:"linked_paths,omitempty"`
	LinkedSymbols     []string `json:"linked_symbols,omitempty"`
	LinkedCommitSHA   string   `json:"linked_commit_sha,omitempty"`
	Version           int      `json:"version"`
	SupersedesID      string   `json:"supersedes_id,omitempty"`
	SupersededBy      string   `json:"superseded_by,omitempty"`
	InvalidatedReason string   `json:"invalidated_reason,omitempty"`
	Active            bool     `json:"active"`
	CreatedAt         string   `json:"created_at"`
	UpdatedAt         string   `json:"updated_at"`
	ExpiresAt         string   `json:"expires_at,omitempty"`
	StaleCodeWarning  bool     `json:"stale_code_warning,omitempty"`
	StaleCodeReason   string   `json:"stale_code_reason,omitempty"`
	ChangedPaths      []string `json:"changed_paths,omitempty"`
	CheckedCommitSHA  string   `json:"checked_commit_sha,omitempty"`
}

// RetainInput configures memory_retain.
type RetainInput struct {
	Namespace       string   `json:"namespace,omitempty"`
	Kind            string   `json:"kind,omitempty"`
	Title           string   `json:"title,omitempty"`
	Body            string   `json:"body"`
	Tags            []string `json:"tags,omitempty"`
	LinkedPaths     []string `json:"linked_paths,omitempty"`
	LinkedSymbols   []string `json:"linked_symbols,omitempty"`
	LinkedCommitSHA string   `json:"linked_commit_sha,omitempty"`
	SupersedesID    string   `json:"supersedes_id,omitempty"`
	TTLSeconds      int64    `json:"ttl_seconds,omitempty"`
}

// RecallOptions configures memory_recall.
type RecallOptions struct {
	Query           string `json:"query,omitempty"`
	Namespace       string `json:"namespace,omitempty"`
	Kind            string `json:"kind,omitempty"`
	Tag             string `json:"tag,omitempty"`
	LinkedPath      string `json:"linked_path,omitempty"`
	Ref             string `json:"ref,omitempty"`
	IncludeInactive bool   `json:"include_inactive,omitempty"`
	IncludeExpired  bool   `json:"include_expired,omitempty"`
	TopK            int    `json:"top_k,omitempty"`
}

// RecallResponse is returned by memory_recall.
type RecallResponse struct {
	Query            string       `json:"query,omitempty"`
	CheckedCommitSHA string       `json:"checked_commit_sha,omitempty"`
	ElapsedMs        float64      `json:"elapsed_ms"`
	Memories         []MemoryView `json:"memories"`
	Notes            []string     `json:"notes,omitempty"`
}

// InvalidateInput configures memory_invalidate.
type InvalidateInput struct {
	ID           string `json:"id"`
	Reason       string `json:"reason,omitempty"`
	SupersededBy string `json:"superseded_by,omitempty"`
}

// Service manages code-linked agent memories backed by a Store's agent_memories collection.
type Service struct {
	store   *store.Store
	writeMu sync.Mutex
}

// NewService creates a memory Service bound to st.
func NewService(st *store.Store) *Service {
	return &Service{store: st}
}

func (s *Service) defaultNamespace() string {
	if s == nil || s.store == nil {
		return "global"
	}
	cfg := s.store.Config()
	if gh := strings.TrimSpace(cfg.GitHubRepo); gh != "" {
		return "repo:" + gh
	}
	if dir := strings.TrimSpace(cfg.RepoDir); dir != "" {
		return "repo:" + filepath.Base(dir)
	}
	return "global"
}

// Retain persists a new immutable memory record (or a new version superseding SupersedesID)
// after running the secret-scanning gate.
func (s *Service) Retain(ctx context.Context, in RetainInput) (MemoryView, error) {
	if s == nil || s.store == nil {
		return MemoryView{}, errors.New("memory store is unavailable")
	}
	if s.store.ReadOnly() {
		return MemoryView{}, errors.New("memory_retain is unavailable in read-only mode")
	}
	if s.store.AgentMemories == nil {
		return MemoryView{}, errors.New("agent_memories collection is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MemoryView{}, err
	}

	body := strings.TrimSpace(in.Body)
	if body == "" {
		return MemoryView{}, errors.New("body is required")
	}
	if len(body) > maxMemoryBodyBytes {
		return MemoryView{}, fmt.Errorf("body exceeds %d-byte limit (%d bytes)", maxMemoryBodyBytes, len(body))
	}
	title := strings.TrimSpace(in.Title)
	kind := strings.ToLower(strings.TrimSpace(in.Kind))
	if kind == "" {
		kind = "fact"
	}
	if !validKinds[kind] {
		return MemoryView{}, fmt.Errorf("unsupported memory kind %q (want fact, decision, gotcha, preference, or procedure)", in.Kind)
	}
	ns := strings.TrimSpace(in.Namespace)
	if ns == "" {
		ns = s.defaultNamespace()
	}
	if in.TTLSeconds < 0 {
		return MemoryView{}, fmt.Errorf("ttl_seconds must be >= 0, got %d", in.TTLSeconds)
	}

	tags := normalizeStringSlice(in.Tags, true)
	linkedPaths := normalizeLinkedPaths(in.LinkedPaths)
	linkedSymbols := normalizeStringSlice(in.LinkedSymbols, false)

	// Run secret-scanning gate across all user-supplied text fields BEFORE persisting.
	scanInputs := make([]string, 0, 2+len(tags)+len(linkedPaths)+len(linkedSymbols))
	scanInputs = append(scanInputs, title, body)
	scanInputs = append(scanInputs, tags...)
	scanInputs = append(scanInputs, linkedPaths...)
	scanInputs = append(scanInputs, linkedSymbols...)
	if err := ScanSecrets(scanInputs...); err != nil {
		return MemoryView{}, err
	}

	linkedCommit := strings.TrimSpace(in.LinkedCommitSHA)
	repoDir := strings.TrimSpace(s.store.Config().RepoDir)
	if linkedCommit != "" {
		if err := validateGitRefToken(linkedCommit); err != nil {
			return MemoryView{}, err
		}
		if repoDir != "" {
			if resolved, err := gitResolveCommit(ctx, repoDir, linkedCommit); err == nil {
				linkedCommit = resolved
			}
		}
	} else if (len(linkedPaths) > 0 || len(linkedSymbols) > 0) && repoDir != "" {
		if head, err := gitResolveCommit(ctx, repoDir, "HEAD"); err == nil {
			linkedCommit = head
		}
	}

	now := time.Now().UTC()
	nowUnix := now.Unix()
	var expiresAt int64
	if in.TTLSeconds > 0 {
		expiresAt = nowUnix + in.TTLSeconds
	}

	newID := generateMemoryID(now)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	version := 1
	supersedes := strings.TrimSpace(in.SupersedesID)
	var prevRec MemoryRecord
	hasPrev := false
	if supersedes != "" {
		rawPrev, err := s.store.AgentMemories.Get([]byte(supersedes))
		if err != nil {
			return MemoryView{}, fmt.Errorf("load superseded memory %q: %w", supersedes, err)
		}
		if len(rawPrev) == 0 {
			return MemoryView{}, fmt.Errorf("supersedes_id %q not found", supersedes)
		}
		if err := json.Unmarshal(rawPrev, &prevRec); err != nil {
			return MemoryView{}, fmt.Errorf("decode superseded memory %q: %w", supersedes, err)
		}
		if prevRec.SupersededBy != "" {
			return MemoryView{}, fmt.Errorf("memory %q was already superseded by %q", supersedes, prevRec.SupersededBy)
		}
		version = prevRec.Version + 1
		hasPrev = true
	}

	rec := MemoryRecord{
		ID:              newID,
		Namespace:       ns,
		Kind:            kind,
		Title:           title,
		Body:            body,
		Tags:            tags,
		TagsText:        strings.Join(tags, " "),
		LinkedPaths:     linkedPaths,
		LinkedSymbols:   linkedSymbols,
		LinkedText:      strings.TrimSpace(strings.Join(append(append([]string(nil), linkedPaths...), linkedSymbols...), " ")),
		LinkedCommitSHA: linkedCommit,
		Version:         version,
		SupersedesID:    supersedes,
		Active:          true,
		CreatedAt:       nowUnix,
		UpdatedAt:       nowUnix,
		ExpiresAt:       expiresAt,
	}
	rawNew, err := json.Marshal(&rec)
	if err != nil {
		return MemoryView{}, fmt.Errorf("encode memory: %w", err)
	}
	if _, err := s.store.AgentMemories.Insert([]byte(rec.ID), rawNew); err != nil {
		return MemoryView{}, fmt.Errorf("insert memory: %w", err)
	}

	if hasPrev {
		prevRec.Active = false
		prevRec.SupersededBy = rec.ID
		prevRec.UpdatedAt = nowUnix
		rawUpdatedPrev, err := json.Marshal(&prevRec)
		if err != nil {
			return MemoryView{}, fmt.Errorf("encode superseded memory: %w", err)
		}
		if _, _, err := s.store.AgentMemories.Update([]byte(prevRec.ID), func([]byte) ([]byte, bool, error) {
			return rawUpdatedPrev, true, nil
		}); err != nil {
			return MemoryView{}, fmt.Errorf("update superseded memory %q: %w", prevRec.ID, err)
		}
	}

	return recordToView(rec, 0), nil
}

// Invalidate marks an existing memory inactive while preserving audit history.
func (s *Service) Invalidate(ctx context.Context, in InvalidateInput) (MemoryView, error) {
	if s == nil || s.store == nil {
		return MemoryView{}, errors.New("memory store is unavailable")
	}
	if s.store.ReadOnly() {
		return MemoryView{}, errors.New("memory_invalidate is unavailable in read-only mode")
	}
	if s.store.AgentMemories == nil {
		return MemoryView{}, errors.New("agent_memories collection is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return MemoryView{}, err
	}
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return MemoryView{}, errors.New("id is required")
	}
	reason := strings.TrimSpace(in.Reason)
	if err := ScanSecrets(reason); err != nil {
		return MemoryView{}, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	raw, err := s.store.AgentMemories.Get([]byte(id))
	if err != nil {
		return MemoryView{}, fmt.Errorf("load memory %q: %w", id, err)
	}
	if len(raw) == 0 {
		return MemoryView{}, fmt.Errorf("memory %q not found", id)
	}
	var rec MemoryRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return MemoryView{}, fmt.Errorf("decode memory %q: %w", id, err)
	}
	rec.Active = false
	if reason != "" {
		rec.InvalidatedReason = reason
	}
	if sup := strings.TrimSpace(in.SupersededBy); sup != "" {
		rec.SupersededBy = sup
	}
	rec.UpdatedAt = time.Now().UTC().Unix()
	updatedRaw, err := json.Marshal(&rec)
	if err != nil {
		return MemoryView{}, fmt.Errorf("encode invalidated memory: %w", err)
	}
	if _, _, err := s.store.AgentMemories.Update([]byte(id), func([]byte) ([]byte, bool, error) {
		return updatedRaw, true, nil
	}); err != nil {
		return MemoryView{}, fmt.Errorf("update memory %q: %w", id, err)
	}
	return recordToView(rec, 0), nil
}

// Recall retrieves relevant memories by lexical BM25F search (when Query is non-empty)
// or filtered metadata lookup (when Query is empty), annotating code-linked memories
// with automatic git drift warnings against opts.Ref (or current repo HEAD).
func (s *Service) Recall(ctx context.Context, opts RecallOptions) (RecallResponse, error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RecallResponse{}, err
	}
	resp := RecallResponse{
		Query:    strings.TrimSpace(opts.Query),
		Memories: []MemoryView{},
	}
	if s == nil || s.store == nil || s.store.AgentMemories == nil {
		resp.Notes = append(resp.Notes, "agent_memories collection unavailable (legacy read-only store)")
		resp.ElapsedMs = float64(time.Since(start).Microseconds()) / 1000.0
		return resp, nil
	}

	topK := opts.TopK
	if topK <= 0 {
		topK = defaultRecallTopK
	}
	if topK > maxRecallTopK {
		topK = maxRecallTopK
	}
	nsFilter := strings.TrimSpace(opts.Namespace)
	kindFilter := strings.ToLower(strings.TrimSpace(opts.Kind))
	if kindFilter != "" && !validKinds[kindFilter] {
		return RecallResponse{}, fmt.Errorf("unsupported memory kind %q", opts.Kind)
	}
	tagFilter := strings.ToLower(strings.TrimSpace(opts.Tag))
	linkedPathFilter := normalizeOnePath(opts.LinkedPath)

	repoDir := strings.TrimSpace(s.store.Config().RepoDir)
	targetSHA := ""
	if ref := strings.TrimSpace(opts.Ref); ref != "" {
		if err := validateGitRefToken(ref); err != nil {
			return RecallResponse{}, err
		}
		if repoDir == "" {
			return RecallResponse{}, errors.New("memory_recall ref requires a configured repository directory")
		}
		sha, err := gitResolveCommit(ctx, repoDir, ref)
		if err != nil {
			return RecallResponse{}, fmt.Errorf("memory_recall ref failed closed: %w", err)
		}
		targetSHA = sha
	} else if repoDir != "" {
		if sha, err := gitResolveCommit(ctx, repoDir, "HEAD"); err == nil {
			targetSHA = sha
		}
	}
	resp.CheckedCommitSHA = targetSHA

	nowUnix := time.Now().UTC().Unix()
	matchesFilters := func(rec MemoryRecord) bool {
		if !opts.IncludeInactive && !rec.Active {
			return false
		}
		if !opts.IncludeExpired && rec.ExpiresAt > 0 && rec.ExpiresAt <= nowUnix {
			return false
		}
		if nsFilter != "" && !strings.EqualFold(rec.Namespace, nsFilter) {
			return false
		}
		if kindFilter != "" && strings.ToLower(rec.Kind) != kindFilter {
			return false
		}
		if tagFilter != "" {
			found := false
			for _, t := range rec.Tags {
				if strings.EqualFold(t, tagFilter) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		if linkedPathFilter != "" {
			found := false
			for _, lp := range rec.LinkedPaths {
				if lp == linkedPathFilter {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}

	type scoredRec struct {
		rec   MemoryRecord
		score float64
	}
	var matched []scoredRec

	q := strings.TrimSpace(opts.Query)
	if q != "" {
		tResp, err := s.store.AgentMemories.SearchText(collections.TextSearchOptions{
			IndexName:        store.TextIndexName,
			Query:            q,
			Operator:         collections.TextSearchOperatorOR,
			Fuzzy:            collections.TextSearchFuzzyAuto,
			TopK:             max(topK*6, 64),
			CandidateLimit:   2048,
			IncludeDocuments: true,
		})
		if err != nil {
			return RecallResponse{}, fmt.Errorf("search agent_memories: %w", err)
		}
		for _, r := range tResp.Results {
			if len(r.Document) == 0 {
				continue
			}
			var rec MemoryRecord
			if json.Unmarshal(r.Document, &rec) != nil {
				continue
			}
			if !matchesFilters(rec) {
				continue
			}
			matched = append(matched, scoredRec{rec: rec, score: r.Score})
		}
	} else {
		// Metadata-only listing: prefer the narrowest scalar index, falling back to full scan.
		var candIDs [][]byte
		var idxErr error
		switch {
		case linkedPathFilter != "":
			candIDs, idxErr = s.store.AgentMemories.FindByIndexValue("linked_paths", linkedPathFilter)
		case tagFilter != "":
			candIDs, idxErr = s.store.AgentMemories.FindByIndexValue("tags", tagFilter)
		case nsFilter != "":
			candIDs, idxErr = s.store.AgentMemories.FindByIndexValue("namespace", nsFilter)
		case kindFilter != "":
			candIDs, idxErr = s.store.AgentMemories.FindByIndexValue("kind", kindFilter)
		case !opts.IncludeInactive:
			candIDs, idxErr = s.store.AgentMemories.FindByIndexValue("active", true)
		default:
			const pageSize = 4096
			var afterID []byte
			for {
				var lastID []byte
				more, scanErr := s.store.AgentMemories.ScanDocumentsAfterFunc(afterID, pageSize, func(doc collections.DocumentRecord) (bool, error) {
					lastID = append(lastID[:0], doc.ID...)
					var rec MemoryRecord
					if json.Unmarshal(doc.Document, &rec) == nil && matchesFilters(rec) {
						matched = append(matched, scoredRec{rec: rec, score: float64(rec.UpdatedAt)})
					}
					return true, nil
				})
				if scanErr != nil {
					return RecallResponse{}, fmt.Errorf("scan agent_memories: %w", scanErr)
				}
				if !more || len(lastID) == 0 {
					break
				}
				afterID = append(afterID[:0], lastID...)
			}
		}
		if idxErr != nil {
			return RecallResponse{}, fmt.Errorf("query agent_memories index: %w", idxErr)
		}
		for _, id := range candIDs {
			raw, err := s.store.AgentMemories.Get(id)
			if err != nil || len(raw) == 0 {
				continue
			}
			var rec MemoryRecord
			if json.Unmarshal(raw, &rec) != nil {
				continue
			}
			if !matchesFilters(rec) {
				continue
			}
			matched = append(matched, scoredRec{rec: rec, score: float64(rec.UpdatedAt)})
		}
	}

	sort.SliceStable(matched, func(i, j int) bool {
		if matched[i].score != matched[j].score {
			return matched[i].score > matched[j].score
		}
		if matched[i].rec.UpdatedAt != matched[j].rec.UpdatedAt {
			return matched[i].rec.UpdatedAt > matched[j].rec.UpdatedAt
		}
		return matched[i].rec.ID < matched[j].rec.ID
	})
	if len(matched) > topK {
		matched = matched[:topK]
	}

	// Cache git diff checks per LinkedCommitSHA within this Recall call.
	var subdirPrefix string
	subdirChecked := false
	diffCache := make(map[string]commitDriftCheck)

	views := make([]MemoryView, 0, len(matched))
	for _, m := range matched {
		sc := m.score
		if q == "" {
			sc = 0
		}
		v := recordToView(m.rec, sc)
		if targetSHA != "" && len(m.rec.LinkedPaths) > 0 && m.rec.LinkedCommitSHA != "" {
			v.CheckedCommitSHA = targetSHA
			if m.rec.LinkedCommitSHA != targetSHA {
				if !subdirChecked {
					subdirPrefix = gitSubdirPrefix(ctx, repoDir)
					subdirChecked = true
				}
				dc, ok := diffCache[m.rec.LinkedCommitSHA]
				if !ok {
					dc = computeCommitDrift(ctx, repoDir, subdirPrefix, m.rec.LinkedCommitSHA, targetSHA)
					diffCache[m.rec.LinkedCommitSHA] = dc
				}
				if dc.unreachable {
					v.StaleCodeWarning = true
					v.StaleCodeReason = fmt.Sprintf("linked commit %s is unreachable in git", shortSHA(m.rec.LinkedCommitSHA))
				} else {
					var changed []string
					for _, lp := range m.rec.LinkedPaths {
						if _, hit := dc.changed[lp]; hit {
							changed = append(changed, lp)
						}
					}
					if len(changed) > 0 {
						sort.Strings(changed)
						v.StaleCodeWarning = true
						v.ChangedPaths = changed
						v.StaleCodeReason = fmt.Sprintf("%d linked file(s) changed between %s and %s", len(changed), shortSHA(m.rec.LinkedCommitSHA), shortSHA(targetSHA))
					}
				}
			}
		}
		views = append(views, v)
	}
	resp.Memories = views
	resp.ElapsedMs = float64(time.Since(start).Microseconds()) / 1000.0
	return resp, nil
}

type commitDriftCheck struct {
	unreachable bool
	changed     map[string]struct{}
}

func computeCommitDrift(ctx context.Context, repoDir, subdirPrefix, fromSHA, toSHA string) commitDriftCheck {
	args := []string{"-C", repoDir, "diff-tree", "-r", "--no-commit-id", "--name-only", "-z", fromSHA, toSHA}
	if subdirPrefix != "" {
		args = append(args, "--", ".")
	}
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, "git", args...).Output()
	if err != nil {
		return commitDriftCheck{unreachable: true}
	}
	changed := make(map[string]struct{})
	for _, tok := range bytes.Split(out, []byte{0}) {
		if len(tok) == 0 {
			continue
		}
		p := filepath.ToSlash(string(tok))
		if subdirPrefix != "" {
			if !strings.HasPrefix(p, subdirPrefix) {
				continue
			}
			p = strings.TrimPrefix(p, subdirPrefix)
		}
		changed[p] = struct{}{}
	}
	return commitDriftCheck{changed: changed}
}

func gitResolveCommit(ctx context.Context, repoDir, ref string) (string, error) {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(runCtx, "git", "-C", repoDir, "rev-parse", "--verify", ref+"^{commit}")
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("resolve git ref %q: %w", ref, err)
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "", fmt.Errorf("resolve git ref %q: empty SHA", ref)
	}
	return sha, nil
}

func gitSubdirPrefix(ctx context.Context, repoDir string) string {
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(runCtx, "git", "-C", repoDir, "rev-parse", "--show-prefix").Output()
	if err != nil {
		return ""
	}
	p := filepath.ToSlash(strings.TrimSpace(string(out)))
	if p == "." || p == "./" {
		return ""
	}
	if p != "" && !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return p
}

func validateGitRefToken(ref string) error {
	ref = strings.TrimSpace(ref)
	if strings.HasPrefix(ref, "-") {
		return fmt.Errorf("invalid git ref %q: must not start with '-'", ref)
	}
	for _, r := range ref {
		if r < 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return fmt.Errorf("invalid git ref %q: must not contain whitespace or control characters", ref)
		}
	}
	return nil
}

func recordToView(rec MemoryRecord, score float64) MemoryView {
	v := MemoryView{
		ID:                rec.ID,
		Score:             score,
		Namespace:         rec.Namespace,
		Kind:              rec.Kind,
		Title:             rec.Title,
		Body:              rec.Body,
		Tags:              rec.Tags,
		LinkedPaths:       rec.LinkedPaths,
		LinkedSymbols:     rec.LinkedSymbols,
		LinkedCommitSHA:   rec.LinkedCommitSHA,
		Version:           rec.Version,
		SupersedesID:      rec.SupersedesID,
		SupersededBy:      rec.SupersededBy,
		InvalidatedReason: rec.InvalidatedReason,
		Active:            rec.Active,
	}
	if rec.CreatedAt > 0 {
		v.CreatedAt = time.Unix(rec.CreatedAt, 0).UTC().Format(time.RFC3339)
	}
	if rec.UpdatedAt > 0 {
		v.UpdatedAt = time.Unix(rec.UpdatedAt, 0).UTC().Format(time.RFC3339)
	}
	if rec.ExpiresAt > 0 {
		v.ExpiresAt = time.Unix(rec.ExpiresAt, 0).UTC().Format(time.RFC3339)
	}
	return v
}

func generateMemoryID(now time.Time) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("mem-%d-%s", now.UnixNano(), hex.EncodeToString(b[:]))
}

func normalizeStringSlice(items []string, lower bool) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if lower {
			s = strings.ToLower(s)
		}
		if s == "" {
			continue
		}
		key := strings.ToLower(s)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeOnePath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimPrefix(p, "/")
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return cleaned
}

func normalizeLinkedPaths(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		p := normalizeOnePath(raw)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; dup {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func shortSHA(sha string) string {
	if len(sha) > 10 {
		return sha[:10]
	}
	return sha
}
