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
	seenProviders := make(map[endpointIdentity]struct{})
	addProvider := func(ep ContractEndpoint) {
		id := makeEndpointIdentity(ep)
		if _, dup := seenProviders[id]; dup {
			return
		}
		seenProviders[id] = struct{}{}
		providers = append(providers, ep)
	}

	paramCandidates, paramComplete := parameterizedPathCandidatesWithCompleteness(normPath)

	for _, rs := range stores {
		if rs.Store == nil {
			continue
		}
		recs, err := rs.Store.LookupContractsByPath(normPath, "")
		if err != nil {
			return res, err
		}
		for _, r := range recs {
			if !methodMatchesQuery(r, normMethod) {
				continue
			}
			ep := ContractEndpoint{Repo: rs.Repo, HTTPContract: r}
			if r.Role == ingestcontracts.RoleProvider {
				addProvider(ep)
			} else {
				consumers = append(consumers, ep)
			}
		}

		// Also check parameterized provider paths (e.g. "/users/{param}" serving
		// concrete query "/users/42") through the native TreeDB path index.
		for _, cand := range paramCandidates {
			paramRecs, pErr := rs.Store.LookupContractsByPath(cand, ingestcontracts.RoleProvider)
			if pErr != nil {
				return res, pErr
			}
			for _, r := range paramRecs {
				if !methodMatchesQuery(r, normMethod) {
					continue
				}
				addProvider(ContractEndpoint{Repo: rs.Repo, HTTPContract: r})
			}
		}
		if !paramComplete {
			if scanErr := rs.Store.ScanContractsFunc(ingestcontracts.RoleProvider, func(r store.HTTPContract) (bool, error) {
				if !methodMatchesQuery(r, normMethod) {
					return true, nil
				}
				if isParameterizedPathMatch(r.Path, normPath) {
					addProvider(ContractEndpoint{Repo: rs.Repo, HTTPContract: r})
				}
				return true, nil
			}); scanErr != nil {
				return res, scanErr
			}
		}

		// Also check parent prefixes (including root "/" and parameterized
		// ancestors like "/users/{param}/files") for net/http Subtree providers.
		for _, parent := range subtreeAncestorCandidates(normPath) {
			parentRecs, pErr := rs.Store.LookupContractsByPath(parent, ingestcontracts.RoleProvider)
			if pErr != nil {
				return res, pErr
			}
			for _, r := range parentRecs {
				if !r.Subtree || !methodMatchesQuery(r, normMethod) {
					continue
				}
				addProvider(ContractEndpoint{Repo: rs.Repo, HTTPContract: r})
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

type endpointIdentity struct {
	repo       string
	filePath   string
	line       int
	contractID string
	framework  string
}

func makeEndpointIdentity(ep ContractEndpoint) endpointIdentity {
	return endpointIdentity{
		repo:       ep.Repo,
		filePath:   ep.FilePath,
		line:       ep.Line,
		contractID: ep.ContractID,
		framework:  ep.Framework,
	}
}

// CrossRepoContractBridges streams consumers in bounded batches across the
// supplied stores and seeks provider candidates directly through TreeDB's
// native path secondary index (including ANY wildcards, net/http GET->HEAD,
// and net/http subtree/root prefix matching) without building a Go-heap sidecar
// index over the provider corpus.
func CrossRepoContractBridges(stores []RepoContractStore, opts CrossRepoMatchOptions) (ContractMatchReport, error) {
	var report ContractMatchReport

	filterMethod := ""
	if strings.TrimSpace(opts.Method) != "" {
		filterMethod = ingestcontracts.NormalizeHTTPMethod(opts.Method)
	}
	pathPrefix := strings.TrimSpace(opts.PathPrefix)
	normPrefix := ""
	if pathPrefix != "" {
		normPrefix, _ = ingestcontracts.NormalizeHTTPPath(pathPrefix)
	}

	matchedProvKeys := make(map[endpointIdentity]struct{})

	streamRole := func(st *store.Store, role ingestcontracts.Role, fn func(store.HTTPContract) (bool, error)) error {
		if pathPrefix != "" {
			return st.ScanContractsByPathPrefixFunc(pathPrefix, role, fn)
		}
		return st.ScanContractsFunc(role, fn)
	}

	// Pass 1: Stream consumers in bounded batches and seek matching providers
	// via TreeDB's native path secondary index (exact path + parent subtree paths).
	for _, crs := range stores {
		if crs.Store == nil {
			continue
		}
		err := streamRole(crs.Store, ingestcontracts.RoleConsumer, func(c store.HTTPContract) (bool, error) {
			if !methodMatchesQuery(c, filterMethod) {
				return true, nil
			}
			report.TotalConsumers++
			epC := ContractEndpoint{Repo: crs.Repo, HTTPContract: c}
			consumerMatched := false

			// 1a. Exact normalized path provider lookup via native path index.
			for _, prs := range stores {
				if prs.Store == nil {
					continue
				}
				provs, lErr := prs.Store.LookupContractsByPath(c.Path, ingestcontracts.RoleProvider)
				if lErr != nil {
					return false, lErr
				}
				for _, p := range provs {
					if !methodMatchesQuery(p, filterMethod) {
						continue
					}
					if normPrefix != "" && !pathMatchesPrefix(p.Path, normPrefix) {
						continue
					}
					matchKind, factor, ok := exactMethodMatch(p, c)
					if !ok {
						continue
					}
					epP := ContractEndpoint{Repo: prs.Repo, HTTPContract: p}
					if bridge, linked := buildContractBridge(epP, epC, matchKind, factor, opts); linked {
						report.Bridges = append(report.Bridges, bridge)
						matchedProvKeys[makeEndpointIdentity(epP)] = struct{}{}
						consumerMatched = true
					}
				}
			}

			// 1a-param. Parameterized provider lookup via native path index
			// (e.g. concrete consumer "/users/42" matching provider "/users/{param}").
			paramCands, paramComplete := parameterizedPathCandidatesWithCompleteness(c.Path)
			seenParamProvs := make(map[endpointIdentity]struct{})
			for _, cand := range paramCands {
				if normPrefix != "" && !pathMatchesPrefix(cand, normPrefix) {
					continue
				}
				for _, prs := range stores {
					if prs.Store == nil {
						continue
					}
					provs, lErr := prs.Store.LookupContractsByPath(cand, ingestcontracts.RoleProvider)
					if lErr != nil {
						return false, lErr
					}
					for _, p := range provs {
						if !methodMatchesQuery(p, filterMethod) {
							continue
						}
						_, factor, ok := exactMethodMatch(p, c)
						if !ok {
							continue
						}
						epP := ContractEndpoint{Repo: prs.Repo, HTTPContract: p}
						id := makeEndpointIdentity(epP)
						if _, dup := seenParamProvs[id]; dup {
							continue
						}
						seenParamProvs[id] = struct{}{}
						if bridge, linked := buildContractBridge(epP, epC, "param", factor*0.95, opts); linked {
							report.Bridges = append(report.Bridges, bridge)
							matchedProvKeys[id] = struct{}{}
							consumerMatched = true
						}
					}
				}
			}
			// Preserve matching completeness for deep (>6-segment) or cap-exceeding
			// paths by scanning providers when the point-probe candidate set is not exhaustive.
			if !paramComplete {
				for _, prs := range stores {
					if prs.Store == nil {
						continue
					}
					if sErr := streamRole(prs.Store, ingestcontracts.RoleProvider, func(p store.HTTPContract) (bool, error) {
						if !methodMatchesQuery(p, filterMethod) || !isParameterizedPathMatch(p.Path, c.Path) {
							return true, nil
						}
						_, factor, ok := exactMethodMatch(p, c)
						if !ok {
							return true, nil
						}
						epP := ContractEndpoint{Repo: prs.Repo, HTTPContract: p}
						id := makeEndpointIdentity(epP)
						if _, dup := seenParamProvs[id]; dup {
							return true, nil
						}
						seenParamProvs[id] = struct{}{}
						if bridge, linked := buildContractBridge(epP, epC, "param", factor*0.95, opts); linked {
							report.Bridges = append(report.Bridges, bridge)
							matchedProvKeys[id] = struct{}{}
							consumerMatched = true
						}
						return true, nil
					}); sErr != nil {
						return false, sErr
					}
				}
			}

			// 1b. Parent subtree provider lookup via native path index (including
			// root "/" and parameterized ancestors like "/users/{param}/files").
			for _, parent := range subtreeAncestorCandidates(c.Path) {
				if normPrefix != "" && !pathMatchesPrefix(parent, normPrefix) {
					continue
				}
				for _, prs := range stores {
					if prs.Store == nil {
						continue
					}
					provs, lErr := prs.Store.LookupContractsByPath(parent, ingestcontracts.RoleProvider)
					if lErr != nil {
						return false, lErr
					}
					for _, p := range provs {
						if !p.Subtree || !methodMatchesQuery(p, filterMethod) {
							continue
						}
						if !subtreeMethodMatch(p, c) {
							continue
						}
						epP := ContractEndpoint{Repo: prs.Repo, HTTPContract: p}
						if bridge, linked := buildContractBridge(epP, epC, "subtree", 0.85, opts); linked {
							report.Bridges = append(report.Bridges, bridge)
							matchedProvKeys[makeEndpointIdentity(epP)] = struct{}{}
							consumerMatched = true
						}
					}
				}
			}

			if !consumerMatched {
				report.UnmatchedConsumers = append(report.UnmatchedConsumers, epC)
			}
			return true, nil
		})
		if err != nil {
			return ContractMatchReport{}, err
		}
	}

	// Pass 2: Stream providers in bounded batches to tally TotalProviders and
	// collect UnmatchedProviders without retaining a full provider index in RAM.
	for _, prs := range stores {
		if prs.Store == nil {
			continue
		}
		err := streamRole(prs.Store, ingestcontracts.RoleProvider, func(p store.HTTPContract) (bool, error) {
			if !methodMatchesQuery(p, filterMethod) {
				return true, nil
			}
			report.TotalProviders++
			epP := ContractEndpoint{Repo: prs.Repo, HTTPContract: p}
			if _, matched := matchedProvKeys[makeEndpointIdentity(epP)]; !matched {
				report.UnmatchedProviders = append(report.UnmatchedProviders, epP)
			}
			return true, nil
		})
		if err != nil {
			return ContractMatchReport{}, err
		}
	}

	sortEndpoints(report.UnmatchedProviders)
	sortEndpoints(report.UnmatchedConsumers)
	sortBridges(report.Bridges)
	return report, nil
}

func matchEndpoints(providers, consumers []ContractEndpoint, opts CrossRepoMatchOptions) ContractMatchReport {
	report := ContractMatchReport{
		TotalProviders: len(providers),
		TotalConsumers: len(consumers),
	}

	matchedProv := make([]bool, len(providers))
	matchedCons := make([]bool, len(consumers))

	for ci, c := range consumers {
		for pi, p := range providers {
			if p.Path == c.Path {
				if matchKind, factor, ok := exactMethodMatch(p.HTTPContract, c.HTTPContract); ok {
					if bridge, linked := buildContractBridge(p, c, matchKind, factor, opts); linked {
						report.Bridges = append(report.Bridges, bridge)
						matchedProv[pi] = true
						matchedCons[ci] = true
					}
				}
				continue
			}
			if isParameterizedPathMatch(p.Path, c.Path) {
				if _, factor, ok := exactMethodMatch(p.HTTPContract, c.HTTPContract); ok {
					if bridge, linked := buildContractBridge(p, c, "param", factor*0.95, opts); linked {
						report.Bridges = append(report.Bridges, bridge)
						matchedProv[pi] = true
						matchedCons[ci] = true
					}
				}
				continue
			}
			if p.Subtree && isSubtreeMatch(p.Path, c.Path) && subtreeMethodMatch(p.HTTPContract, c.HTTPContract) {
				if bridge, linked := buildContractBridge(p, c, "subtree", 0.85, opts); linked {
					report.Bridges = append(report.Bridges, bridge)
					matchedProv[pi] = true
					matchedCons[ci] = true
				}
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

	sortBridges(report.Bridges)
	return report
}

func exactMethodMatch(p, c store.HTTPContract) (matchKind string, factor float64, ok bool) {
	switch {
	case p.Method == c.Method:
		return "exact", 1.0, true
	case p.Framework == "net/http" && p.Method == "GET" && c.Method == "HEAD":
		return "exact", 1.0, true
	case p.Method == "ANY" || c.Method == "ANY":
		return "any_method", 0.95, true
	default:
		return "", 0, false
	}
}

func subtreeMethodMatch(p, c store.HTTPContract) bool {
	if p.Method == c.Method || p.Method == "ANY" || c.Method == "ANY" {
		return true
	}
	return p.Framework == "net/http" && p.Method == "GET" && c.Method == "HEAD"
}

func isSubtreeMatch(providerPath, consumerPath string) bool {
	if providerPath == "/" {
		return consumerPath != "/" && strings.HasPrefix(consumerPath, "/")
	}
	if consumerPath == "/" || providerPath == "" || consumerPath == "" {
		return false
	}
	pSegs := strings.Split(strings.TrimPrefix(providerPath, "/"), "/")
	cSegs := strings.Split(strings.TrimPrefix(consumerPath, "/"), "/")
	if len(pSegs) >= len(cSegs) {
		return false
	}
	for i := range pSegs {
		if !segmentMatchesParam(pSegs[i], cSegs[i]) {
			return false
		}
	}
	return true
}

// segmentMatchesParam reports whether a provider segment matches a concrete
// consumer segment, supporting both whole-segment `{param}` and embedded
// placeholders with literal prefixes/suffixes (e.g. `{param}.json`, `v{param}.json`).
func segmentMatchesParam(provSeg, consSeg string) bool {
	if provSeg == consSeg {
		return true
	}
	if consSeg == "" {
		return false
	}
	if provSeg == "{param}" {
		return true
	}
	if !strings.Contains(provSeg, "{param}") {
		return false
	}
	parts := strings.Split(provSeg, "{param}")
	if !strings.HasPrefix(consSeg, parts[0]) {
		return false
	}
	rem := consSeg[len(parts[0]):]
	last := parts[len(parts)-1]
	if !strings.HasSuffix(rem, last) {
		return false
	}
	rem = rem[:len(rem)-len(last)]
	if len(parts) == 2 {
		return len(rem) > 0
	}
	pos := 0
	for _, mid := range parts[1 : len(parts)-1] {
		if pos >= len(rem) {
			return false
		}
		idx := strings.Index(rem[pos+1:], mid)
		if idx < 0 {
			return false
		}
		pos = pos + 1 + idx + len(mid)
	}
	return pos < len(rem)
}

// subtreeAncestorCandidates returns literal parent prefixes of normPath plus
// bounded `{param}`-substituted variants of each non-root parent so subtree
// providers like `/users/{param}/files` are found via the native path index.
func subtreeAncestorCandidates(normPath string) []string {
	parents := parentPaths(normPath)
	if len(parents) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(parents)*2)
	out := make([]string, 0, len(parents)*2)
	for _, parent := range parents {
		if _, dup := seen[parent]; !dup {
			seen[parent] = struct{}{}
			out = append(out, parent)
		}
		for _, cand := range parameterizedPathCandidates(parent) {
			if _, dup := seen[cand]; !dup {
				seen[cand] = struct{}{}
				out = append(out, cand)
			}
		}
	}
	return out
}

// isParameterizedPathMatch reports whether providerPath matches consumerPath by
// substituting one or more concrete consumer segments with `{param}` placeholders
// in providerPath (same segment count, strictly different paths).
func isParameterizedPathMatch(providerPath, consumerPath string) bool {
	if providerPath == consumerPath || providerPath == "/" || consumerPath == "/" {
		return false
	}
	pSegs := strings.Split(strings.TrimPrefix(providerPath, "/"), "/")
	cSegs := strings.Split(strings.TrimPrefix(consumerPath, "/"), "/")
	if len(pSegs) != len(cSegs) {
		return false
	}
	matchedParam := false
	for i := range pSegs {
		if pSegs[i] == cSegs[i] {
			continue
		}
		if segmentMatchesParam(pSegs[i], cSegs[i]) {
			matchedParam = true
			continue
		}
		return false
	}
	return matchedParam
}

// segmentParamVariants returns bounded `{param}`-substituted variants of a
// single concrete path segment (whole-segment `{param}` plus common embedded
// suffix/prefix variants such as `{param}.json` or `prefix-{param}`).
func segmentParamVariants(seg string) []string {
	if seg == "" || seg == "{param}" {
		return nil
	}
	variants := []string{"{param}"}
	seen := map[string]struct{}{"{param}": {}}
	add := func(v string) {
		if v == "" || v == seg {
			return
		}
		if _, dup := seen[v]; dup {
			return
		}
		seen[v] = struct{}{}
		variants = append(variants, v)
	}
	if lastDot := strings.LastIndexByte(seg, '.'); lastDot > 0 && lastDot < len(seg)-1 {
		add("{param}" + seg[lastDot:])
	}
	if firstDot := strings.IndexByte(seg, '.'); firstDot > 0 && firstDot < len(seg)-1 {
		add("{param}" + seg[firstDot:])
	}
	for _, sep := range []byte{'-', '_'} {
		if idx := strings.IndexByte(seg, sep); idx > 0 && idx < len(seg)-1 {
			add(seg[:idx+1] + "{param}")
		}
		if idx := strings.LastIndexByte(seg, sep); idx > 0 && idx < len(seg)-1 {
			add("{param}" + seg[idx:])
		}
	}
	return variants
}

func parameterizedPathCandidates(normPath string) []string {
	cands, _ := parameterizedPathCandidatesWithCompleteness(normPath)
	return cands
}

// parameterizedPathCandidatesWithCompleteness returns bounded `{param}`-substituted
// provider path candidates for a normalized concrete path and reports whether
// the returned set is exhaustive for whole-segment/embedded substitutions.
func parameterizedPathCandidatesWithCompleteness(normPath string) ([]string, bool) {
	if normPath == "" || normPath == "/" {
		return nil, true
	}
	segs := strings.Split(strings.TrimPrefix(normPath, "/"), "/")
	var concreteIdxs []int
	for i, s := range segs {
		if s != "" && s != "{param}" {
			concreteIdxs = append(concreteIdxs, i)
		}
	}
	k := len(concreteIdxs)
	if k == 0 {
		return nil, true
	}
	const maxCandidates = 128
	buf := make([]string, len(segs))
	seen := make(map[string]struct{}, 32)
	var out []string
	truncated := false
	emit := func(path string) bool {
		if path == normPath {
			return true
		}
		if _, dup := seen[path]; dup {
			return true
		}
		if len(out) >= maxCandidates {
			truncated = true
			return false
		}
		seen[path] = struct{}{}
		out = append(out, path)
		return true
	}

	embeddedSegCount := 0
	for _, idx := range concreteIdxs {
		copy(buf, segs)
		variants := segmentParamVariants(segs[idx])
		if len(variants) > 1 {
			embeddedSegCount++
		}
		for _, v := range variants {
			buf[idx] = v
			if !emit("/" + strings.Join(buf, "/")) {
				return out, false
			}
		}
	}

	if k <= 6 {
		limit := 1 << k
		for mask := 1; mask < limit; mask++ {
			if mask&(mask-1) == 0 {
				continue
			}
			copy(buf, segs)
			for bit := 0; bit < k; bit++ {
				if mask&(1<<bit) != 0 {
					buf[concreteIdxs[bit]] = "{param}"
				}
			}
			if !emit("/" + strings.Join(buf, "/")) {
				return out, false
			}
		}
		for _, idx := range concreteIdxs {
			variants := segmentParamVariants(segs[idx])
			if len(variants) <= 1 {
				continue
			}
			for _, other := range concreteIdxs {
				if other == idx {
					continue
				}
				copy(buf, segs)
				buf[other] = "{param}"
				for _, v := range variants[1:] {
					buf[idx] = v
					if !emit("/" + strings.Join(buf, "/")) {
						return out, false
					}
				}
			}
		}
		// Multi-segment combinations of 2+ embedded-parameter segments (e.g.
		// `/files/{param}.json/thumbs/{param}.png`) are not enumerated above;
		// report complete=false so callers run the exact predicate fallback.
		if embeddedSegCount >= 2 {
			return out, false
		}
		return out, !truncated
	}
	// For >6 concrete segments, emit 2- and 3-segment substitutions up to the cap
	// and mark complete=false so callers fall back to a provider scan for >3 params.
	for i := 0; i < k; i++ {
		copy(buf, segs)
		buf[concreteIdxs[i]] = "{param}"
		for j := i + 1; j < k; j++ {
			buf[concreteIdxs[j]] = "{param}"
			if !emit("/" + strings.Join(buf, "/")) {
				return out, false
			}
			for l := j + 1; l < k; l++ {
				buf[concreteIdxs[l]] = "{param}"
				if !emit("/" + strings.Join(buf, "/")) {
					return out, false
				}
				buf[concreteIdxs[l]] = segs[concreteIdxs[l]]
			}
			buf[concreteIdxs[j]] = segs[concreteIdxs[j]]
		}
	}
	return out, false
}

func buildContractBridge(p, c ContractEndpoint, matchKind string, factor float64, opts CrossRepoMatchOptions) (ContractBridge, bool) {
	crossRepo := p.Repo != c.Repo
	if opts.CrossRepoOnly && !crossRepo {
		return ContractBridge{}, false
	}
	conf := roundConfidence(minFloat(p.Confidence, c.Confidence) * factor)
	if opts.MinConfidence > 0 && conf < opts.MinConfidence {
		return ContractBridge{}, false
	}
	bridgeMethod := p.Method
	if (bridgeMethod == "ANY" || (p.Framework == "net/http" && p.Method == "GET" && c.Method == "HEAD")) && c.Method != "" {
		bridgeMethod = c.Method
	}
	bridgePath := c.Path
	if matchKind != "subtree" {
		bridgePath = p.Path
	}
	return ContractBridge{
		ContractID: ingestcontracts.CanonicalContractID(bridgeMethod, bridgePath),
		Method:     bridgeMethod,
		Path:       bridgePath,
		MatchKind:  matchKind,
		Confidence: conf,
		CrossRepo:  crossRepo,
		Provider:   p,
		Consumer:   c,
	}, true
}

func sortBridges(bridges []ContractBridge) {
	sort.Slice(bridges, func(i, j int) bool {
		a, b := bridges[i], bridges[j]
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
}

func methodMatchesQuery(contract store.HTTPContract, queryMethod string) bool {
	if queryMethod == "" || queryMethod == "ANY" {
		return true
	}
	if contract.Method == queryMethod || contract.Method == "ANY" {
		return true
	}
	// Go net/http ServeMux GET routes also serve HEAD requests.
	if queryMethod == "HEAD" && contract.Role == ingestcontracts.RoleProvider && contract.Framework == "net/http" && contract.Method == "GET" {
		return true
	}
	return false
}

func pathMatchesPrefix(path, normPrefix string) bool {
	if normPrefix == "" || normPrefix == "/" {
		return true
	}
	return path == normPrefix || strings.HasPrefix(path, normPrefix+"/")
}

func parentPaths(normPath string) []string {
	if normPath == "" || normPath == "/" {
		return nil
	}
	var out []string
	cur := normPath
	for {
		idx := strings.LastIndexByte(cur, '/')
		if idx < 0 {
			break
		}
		if idx == 0 {
			out = append(out, "/")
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
