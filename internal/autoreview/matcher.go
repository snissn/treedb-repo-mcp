package autoreview

import (
	"path"
	"strings"
)

// NormalizeRepoPattern normalizes a repository slug or glob pattern by trimming
// whitespace, lowercasing, stripping optional URL/host/SSH prefixes (https://,
// http://, ssh://git@, git@github.com:, www.github.com/, github.com/), and
// stripping trailing "/" and ".git" suffixes.
func NormalizeRepoPattern(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "ssh://git@")
	s = strings.TrimPrefix(s, "git@github.com:")
	s = strings.TrimPrefix(s, "www.github.com/")
	s = strings.TrimPrefix(s, "github.com/")
	s = strings.TrimLeft(s, "/")
	for {
		prev := s
		s = strings.TrimRight(s, "/")
		s = strings.TrimSuffix(s, ".git")
		if s == prev {
			break
		}
	}
	return s
}

// MatchAllowlist reports whether repo is permitted by allowlist and not excluded
// by denylist using path.Match glob matching on normalized "owner/repo" patterns.
// Denylist always overrides allowlist, and malformed denylist patterns fail closed.
func MatchAllowlist(repo string, allowlist, denylist []string) bool {
	target := NormalizeRepoPattern(repo)
	if target == "" {
		return false
	}
	for _, pat := range denylist {
		norm := NormalizeRepoPattern(pat)
		if norm == "" {
			continue
		}
		ok, err := path.Match(norm, target)
		if err != nil || ok {
			return false
		}
	}
	if len(allowlist) == 0 {
		return false
	}
	for _, pat := range allowlist {
		norm := NormalizeRepoPattern(pat)
		if norm == "" {
			continue
		}
		ok, err := path.Match(norm, target)
		if err == nil && ok {
			return true
		}
	}
	return false
}

// ExtractAllowlistOrgs returns unique concrete organization prefixes for
// wildcard allowlist patterns (e.g., "github.com/tree-db/*" -> ["tree-db"]).
// Exact "owner/repo" entries and wildcard owners (e.g., "*/*") are skipped.
func ExtractAllowlistOrgs(allowlist []string) []string {
	if len(allowlist) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(allowlist))
	out := make([]string, 0, len(allowlist))
	for _, pat := range allowlist {
		norm := NormalizeRepoPattern(pat)
		owner, repo, ok := strings.Cut(norm, "/")
		if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") {
			continue
		}
		if strings.ContainsAny(owner, "*?[") {
			continue
		}
		if !strings.ContainsAny(repo, "*?[") {
			continue
		}
		if _, dup := seen[owner]; dup {
			continue
		}
		seen[owner] = struct{}{}
		out = append(out, owner)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
