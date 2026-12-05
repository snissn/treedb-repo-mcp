package search

import (
	"math"
	"sort"
	"strings"

	ingestcontracts "github.com/snissn/treedb-repo-mcp/internal/ingest/contracts"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

// RepoContractStore pairs a logical repository name with its opened TreeDB store
// for multi-repo HTTP contract lookup and bridge matching.
type RepoContractStore struct {
	Repo  string
	Store *store.Store
}

// ContractEndpoint tags an extracted HTTPContract with the repository it came from.
type ContractEndpoint struct {
	Repo string `json:"repo,omitempty"`
	ingestcontracts.HTTPContract
}

// ContractBridge represents a matched HTTP provider <-> consumer link, either
// within a single repository or across two repositories.
type ContractBridge struct {
	ContractID string           `json:"contract_id"`
	Method     string           `json:"method"`
	Path       string           `json:"path"`
	MatchKind  string           `json:"match_kind"` // "exact", "any_method", "subtree"
	Confidence float64          `json:"confidence"`
	CrossRepo  bool             `json:"cross_repo"`
	Provider   ContractEndpoint `json:"provider"`
	Consumer   ContractEndpoint `json:"consumer"`
}

// ContractMatchReport summarizes matched provider <-> consumer bridges along
// with any unmatched providers and consumers.
type ContractMatchReport struct {
	Bridges            []ContractBridge   `json:"bridges"`
	UnmatchedProviders []ContractEndpoint `json:"unmatched_providers,omitempty"`
	UnmatchedConsumers []ContractEndpoint `json:"unmatched_consumers,omitempty"`
	TotalProviders     int                `json:"total_providers"`
	TotalConsumers     int                `json:"total_consumers"`
}

// ContractLookupResult is returned by LookupContract for a specific HTTP
// endpoint or canonical ContractID.
type ContractLookupResult struct {
	Query      string             `json:"query"`
	ContractID string             `json:"contract_id,omitempty"`
	Method     string             `json:"method,omitempty"`
	Path       string             `json:"path,omitempty"`
	Providers  []ContractEndpoint `json:"providers,omitempty"`
	Consumers  []ContractEndpoint `json:"consumers,omitempty"`
	Bridges    []ContractBridge   `json:"bridges,omitempty"`
}

// CrossRepoMatchOptions filters CrossRepoContractBridges results.
type CrossRepoMatchOptions struct {
	// CrossRepoOnly restricts emitted bridges to pairs where Provider.Repo != Consumer.Repo.
	CrossRepoOnly bool
	// PathPrefix restricts matching to contracts whose normalized path equals
	// PathPrefix or sits beneath PathPrefix/.
	PathPrefix string
	// Method optionally filters contracts to a specific HTTP verb (or ANY wildcards).
	Method string
	// MinConfidence drops bridges with combined confidence below this threshold.
	MinConfidence float64
}

// MatchContracts matches HTTP providers and consumers stored in a single
// repository's TreeDB store.
func (e *Engine) MatchContracts(repo string) (ContractMatchReport, error) {
	if e == nil || e.store == nil {
		return ContractMatchReport{}, nil
	}
	return MatchContracts(e.store, repo)
}

// MatchContracts matches HTTP providers and consumers within a single store.
func MatchContracts(st *store.Store, repo string) (ContractMatchReport, error) {
	if st == nil {
		return ContractMatchReport{}, nil
	}
	return CrossRepoContractBridges([]RepoContractStore{{Repo: repo, Store: st}}, CrossRepoMatchOptions{})
}

// LookupContract resolves providers, consumers, and bridges for a single
// canonical ContractID (e.g. "http::GET::/users/{param}") or (method, path)
// pair in this Engine's store.
func (e *Engine) LookupContract(repo, method, rawPath string) (ContractLookupResult, error) {
	if e == nil || e.store == nil {
		return ContractLookupResult{}, nil
	}
	return LookupContract([]RepoContractStore{{Repo: repo, Store: e.store}}, method, rawPath)
}

// LookupContract resolves providers, consumers, and bridges for a canonical
// ContractID ("http::METHOD::/path") or (method, rawPath) across one or more
// TreeDB stores using O(1) secondary-index lookups.
func LookupContract(stores []RepoContractStore, method, rawPath string) (ContractLookupResult, error) {
	qMethod := strings.TrimSpace(method)
	qPath := strings.TrimSpace(rawPath)
	rawQuery := strings.TrimSpace(qMethod + " " + qPath)

	// Allow callers to pass a canonical "http::METHOD::/path" in rawPath.
	if strings.HasPrefix(qPath, "http::") {
		parts := strings.SplitN(qPath, "::", 3)
		if len(parts) == 3 {
			if qMethod == "" {
				qMethod = parts[1]
			}
			qPath = parts[2]
		}
	}

	normPath, _ := ingestcontracts.NormalizeHTTPPath(qPath)
	normMethod := ""
	if qMethod != "" {
		normMethod = ingestcontracts.NormalizeHTTPMethod(qMethod)
	}

	cid := ""
	if normMethod != "" {
		cid = ingestcontracts.CanonicalContractID(normMethod, normPath)
	}

	res := ContractLookupResult{
		Query:      rawQuery,
		ContractID: cid,
		Method:     normMethod,
		Path:       normPath,
	}

	var providers []ContractEndpoint
	var consumers []ContractEndpoint

	for _, rs := range stores {
		if rs.Store == nil {
			continue
		}
		recs, err := rs.Store.LookupContractsByPath(normPath, "")
		if err != nil {
			return res, err
		}
		for _, r := range recs {
			if !methodMatchesQuery(r.Method, normMethod) {
				continue
			}
			ep := ContractEndpoint{Repo: rs.Repo, HTTPContract: r}
			if r.Role == ingestcontracts.RoleProvider {
				providers = append(providers, ep)
			} else {
				consumers = append(consumers, ep)
			}
		}

		// Also check parent prefixes for net/http Subtree providers (e.g. "/v1/tools/"
		// serving "/v1/tools/{param}").
		for _, parent := range parentPaths(normPath) {
			parentRecs, pErr := rs.Store.LookupContractsByPath(parent, ingestcontracts.RoleProvider)
			if pErr != nil {
				return res, pErr
			}
			for _, r := range parentRecs {
				if !r.Subtree || !methodMatchesQuery(r.Method, normMethod) {
					continue
				}
				providers = append(providers, ContractEndpoint{Repo: rs.Repo, HTTPContract: r})
			}
		}
	}

	sortEndpoints(providers)
	sortEndpoints(consumers)
	report := matchEndpoints(providers, consumers, CrossRepoMatchOptions{})

	res.Providers = providers
	res.Consumers = consumers
	res.Bridges = report.Bridges
	return res, nil
}

// CrossRepoContractBridges scans contracts across the supplied stores and links
// consumers to providers across (and optionally within) repositories, including
// ANY wildcard method matching and net/http subtree prefix matching.
func CrossRepoContractBridges(stores []RepoContractStore, opts CrossRepoMatchOptions) (ContractMatchReport, error) {
	var providers []ContractEndpoint
	var consumers []ContractEndpoint

	filterMethod := ""
	if strings.TrimSpace(opts.Method) != "" {
		filterMethod = ingestcontracts.NormalizeHTTPMethod(opts.Method)
	}
	pathPrefix := strings.TrimSpace(opts.PathPrefix)

	for _, rs := range stores {
		if rs.Store == nil {
			continue
		}
		var (
			recs []store.HTTPContract
			err  error
		)
		if pathPrefix != "" {
			recs, err = rs.Store.ScanContractsByPathPrefix(pathPrefix, "", 0)
		} else {
			recs, err = rs.Store.ScanAllContracts("", 0)
		}
		if err != nil {
			return ContractMatchReport{}, err
		}
		for _, r := range recs {
			if !methodMatchesQuery(r.Method, filterMethod) {
				continue
			}
			ep := ContractEndpoint{Repo: rs.Repo, HTTPContract: r}
			if r.Role == ingestcontracts.RoleProvider {
				providers = append(providers, ep)
			} else {
				consumers = append(consumers, ep)
			}
		}
	}

	sortEndpoints(providers)
	sortEndpoints(consumers)
	return matchEndpoints(providers, consumers, opts), nil
}

func matchEndpoints(providers, consumers []ContractEndpoint, opts CrossRepoMatchOptions) ContractMatchReport {
	report := ContractMatchReport{
		TotalProviders: len(providers),
		TotalConsumers: len(consumers),
	}

	// Index providers by exact normalized path, plus collect subtree providers separately.
	byPath := make(map[string][]int, len(providers))
	var subtreeProviders []int
	for i, p := range providers {
		byPath[p.Path] = append(byPath[p.Path], i)
		if p.Subtree && p.Path != "/" {
			subtreeProviders = append(subtreeProviders, i)
		}
	}

	matchedProv := make([]bool, len(providers))
	matchedCons := make([]bool, len(consumers))

	tryLink := func(pi, ci int, matchKind string, factor float64) {
		p := providers[pi]
		c := consumers[ci]
		crossRepo := p.Repo != c.Repo
		if opts.CrossRepoOnly && !crossRepo {
			return
		}
		conf := roundConfidence(minFloat(p.Confidence, c.Confidence) * factor)
		if opts.MinConfidence > 0 && conf < opts.MinConfidence {
			return
		}
		bridgeMethod := p.Method
		if bridgeMethod == "ANY" && c.Method != "" {
			bridgeMethod = c.Method
		}
		bridgePath := c.Path
		if matchKind != "subtree" {
			bridgePath = p.Path
		}
		bridge := ContractBridge{
			ContractID: ingestcontracts.CanonicalContractID(bridgeMethod, bridgePath),
			Method:     bridgeMethod,
			Path:       bridgePath,
			MatchKind:  matchKind,
			Confidence: conf,
			CrossRepo:  crossRepo,
			Provider:   p,
			Consumer:   c,
		}
		report.Bridges = append(report.Bridges, bridge)
		matchedProv[pi] = true
		matchedCons[ci] = true
	}

	for ci, c := range consumers {
		// 1. Exact normalized path candidates (exact method or ANY wildcard).
		for _, pi := range byPath[c.Path] {
			p := providers[pi]
			switch {
			case p.Method == c.Method:
				tryLink(pi, ci, "exact", 1.0)
			case p.Method == "ANY" || c.Method == "ANY":
				tryLink(pi, ci, "any_method", 0.95)
			}
		}

		// 2. Subtree provider candidates (net/http trailing-slash handlers).
		for _, pi := range subtreeProviders {
			p := providers[pi]
			if !strings.HasPrefix(c.Path, p.Path+"/") {
				continue
			}
			if p.Method == c.Method || p.Method == "ANY" || c.Method == "ANY" {
				tryLink(pi, ci, "subtree", 0.85)
			}
		}
	}

	for i, p := range providers {
		if !matchedProv[i] {
			report.UnmatchedProviders = append(report.UnmatchedProviders, p)
		}
	}
	for i, c := range consumers {
		if !matchedCons[i] {
			report.UnmatchedConsumers = append(report.UnmatchedConsumers, c)
		}
	}

	sort.Slice(report.Bridges, func(i, j int) bool {
		a, b := report.Bridges[i], report.Bridges[j]
		if a.ContractID != b.ContractID {
			return a.ContractID < b.ContractID
		}
		if a.Provider.Repo != b.Provider.Repo {
			return a.Provider.Repo < b.Provider.Repo
		}
		if a.Provider.FilePath != b.Provider.FilePath {
			return a.Provider.FilePath < b.Provider.FilePath
		}
		if a.Provider.Line != b.Provider.Line {
			return a.Provider.Line < b.Provider.Line
		}
		if a.Consumer.Repo != b.Consumer.Repo {
			return a.Consumer.Repo < b.Consumer.Repo
		}
		if a.Consumer.FilePath != b.Consumer.FilePath {
			return a.Consumer.FilePath < b.Consumer.FilePath
		}
		return a.Consumer.Line < b.Consumer.Line
	})

	return report
}

func methodMatchesQuery(contractMethod, queryMethod string) bool {
	if queryMethod == "" || queryMethod == "ANY" {
		return true
	}
	return contractMethod == queryMethod || contractMethod == "ANY"
}

func parentPaths(normPath string) []string {
	if normPath == "" || normPath == "/" {
		return nil
	}
	var out []string
	cur := normPath
	for {
		idx := strings.LastIndexByte(cur, '/')
		if idx <= 0 {
			break
		}
		cur = cur[:idx]
		out = append(out, cur)
	}
	return out
}

func sortEndpoints(eps []ContractEndpoint) {
	sort.Slice(eps, func(i, j int) bool {
		if eps[i].ContractID != eps[j].ContractID {
			return eps[i].ContractID < eps[j].ContractID
		}
		if eps[i].Repo != eps[j].Repo {
			return eps[i].Repo < eps[j].Repo
		}
		if eps[i].FilePath != eps[j].FilePath {
			return eps[i].FilePath < eps[j].FilePath
		}
		if eps[i].Line != eps[j].Line {
			return eps[i].Line < eps[j].Line
		}
		return eps[i].Role < eps[j].Role
	})
}

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

func roundConfidence(v float64) float64 {
	return math.Round(v*1000) / 1000
}
