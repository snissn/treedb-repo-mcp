// Copyright 2026 TreeDB Contributors.
//
// Portions of this file are adapted from zzet/gortex (internal/contracts/http.go
// and internal/contracts/contract.go), licensed under the Apache License,
// Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).

package contracts

import (
	"bytes"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/snissn/treedb-repo-mcp/internal/ingest/symbols"
)

// ContractsVersion is bumped whenever the HTTP contract extraction format or
// coverage changes materially so incremental sync can backfill cleanly.
const ContractsVersion = "v1"

// MaxSourceBytes caps per-file scanning to match internal/ingest/symbols.
const MaxSourceBytes = symbols.MaxSourceBytes

// Role identifies whether a contract site exposes (provider) or calls (consumer)
// an HTTP endpoint.
type Role string

const (
	RoleProvider Role = "provider"
	RoleConsumer Role = "consumer"
)

// HTTPContract represents a single detected HTTP route provider or consumer
// extracted from source code.
type HTTPContract struct {
	ContractID  string   `json:"contract_id"` // canonical "http::METHOD::/normalized/path"
	Method      string   `json:"method"`      // GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS, ANY
	Path        string   `json:"path"`        // normalized path, e.g. "/users/{param}"
	RawPath     string   `json:"raw_path,omitempty"`
	ParamNames  []string `json:"param_names,omitempty"`
	Role        Role     `json:"role"`
	Framework   string   `json:"framework"`
	Lang        string   `json:"lang"`
	FilePath    string   `json:"file_path"`
	Line        int      `json:"line"` // 1-based inclusive
	SymbolName  string   `json:"symbol_name,omitempty"`
	HandlerName string   `json:"handler_name,omitempty"`
	Confidence  float64  `json:"confidence"` // 0.0 - 1.0
	Subtree     bool     `json:"subtree,omitempty"`
}

// CanonicalContractID builds the canonical HTTP contract identifier
// "http::METHOD::/normalized/path".
func CanonicalContractID(method, normPath string) string {
	m := NormalizeHTTPMethod(method)
	p := normPath
	if p == "" {
		p = "/"
	}
	return "http::" + m + "::" + p
}

// NormalizeHTTPMethod normalizes HTTP method names and framework aliases
// (e.g. "ALL" -> "ANY", "DEL" -> "DELETE", "http.MethodGet" -> "GET").
func NormalizeHTTPMethod(raw string) string {
	m := strings.TrimSpace(raw)
	if m == "" {
		return "ANY"
	}
	if strings.HasPrefix(m, "http.Method") {
		m = strings.TrimPrefix(m, "http.Method")
	}
	m = strings.ToUpper(m)
	switch m {
	case "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "ANY":
		return m
	case "DEL":
		return "DELETE"
	case "ALL", "*":
		return "ANY"
	default:
		return m
	}
}

var (
	// Leading template-literal base URL prefix: ${API_URL}/v1/users, /${BASE_URL}/v1/users,
	// or Python f-string {base_url}/v1/users (boundary checked in Go).
	tplBasePrefixRE = regexp.MustCompile(`^/?(?:\$\{[^}]+\}|\{[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*\})`)

	// Inline JS/TS template expression ${expr} (may contain member access or calls).
	tplExprRE = regexp.MustCompile(`\$\{([^}]+)\}`)

	// Path parameter placeholders across Express/Gin/Echo/Chi/FastAPI/Flask/Go 1.22:
	//   :id
	//   <int:id> or <id>
	//   {id}, {id:regex}, {id...}
	pathParamRE = regexp.MustCompile(`:([A-Za-z_]\w*)|<([A-Za-z_]\w*(?::[A-Za-z_]\w*)?)>|\{([^}]+)\}`)

	// Multi-slash collapse.
	multiSlashRE = regexp.MustCompile(`/+`)
)

// NormalizeHTTPPath normalizes an HTTP route or URL path into a canonical
// framework-agnostic form and returns the normalized path along with the
// original parameter names in declaration order.
//
// Transformations:
//   - Strips surrounding whitespace and quotes.
//   - Strips URL scheme + host (e.g. https://api.example.com/v1/users -> /v1/users).
//   - Strips leading template base URL prefixes (e.g. ${API_URL}/users -> /users).
//   - Strips query string (?...) and fragment (#...).
//   - Normalizes :param, {param}, <type:param>, <param>, and ${expr} segments to {param}.
//   - Collapses duplicate slashes, ensures a leading '/', and trims trailing '/' (except root).
func NormalizeHTTPPath(raw string) (string, []string) {
	p := strings.Trim(raw, " \t\r\n\"'`")
	if p == "" {
		return "/", nil
	}

	// Strip scheme + authority (http://host/path, https://host/path).
	if idx := strings.Index(p, "://"); idx >= 0 {
		rest := p[idx+3:]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			p = rest[slash:]
		} else {
			p = "/"
		}
	}

	// Strip query string and fragment before param normalization so query
	// interpolations like ?id=${id} do not become path parameters.
	if idx := strings.IndexAny(p, "?#"); idx >= 0 {
		p = p[:idx]
	}

	// Strip leading base-URL template placeholder (e.g. ${API_URL}/users or {base_url}/users).
	// Only strip when it is followed by '/' or end-of-string, and never strip a
	// rooted provider route like "/{id}".
	if loc := tplBasePrefixRE.FindStringIndex(p); loc != nil && (loc[1] == len(p) || p[loc[1]] == '/') {
		if !strings.HasPrefix(p, "/{") {
			p = p[loc[1]:]
		}
	}

	// Convert inline JS/TS template expressions ${expr} -> {expr} so the unified
	// pathParamRE pass below normalizes them to {param} while preserving param names.
	p = tplExprRE.ReplaceAllStringFunc(p, func(m string) string {
		sub := tplExprRE.FindStringSubmatch(m)
		if len(sub) < 2 {
			return "{param}"
		}
		expr := strings.TrimSpace(sub[1])
		return "{" + cleanParamExpr(expr) + "}"
	})

	var paramNames []string
	p = pathParamRE.ReplaceAllStringFunc(p, func(m string) string {
		sub := pathParamRE.FindStringSubmatch(m)
		var name string
		for i := 1; i < len(sub); i++ {
			if sub[i] != "" {
				name = sub[i]
				break
			}
		}
		// Strip Flask/Django converter prefix (<int:id> -> id).
		if idx := strings.IndexByte(name, ':'); idx >= 0 {
			// Distinguish <int:id> (converter before colon) from {id:[0-9]+} (regex after colon).
			if strings.HasPrefix(m, "<") {
				name = name[idx+1:]
			} else {
				name = name[:idx]
			}
		}
		name = strings.TrimSuffix(name, "...")
		name = strings.TrimSpace(name)
		if name != "" {
			paramNames = append(paramNames, name)
		}
		return "{param}"
	})

	// Ensure leading slash.
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	// Collapse duplicate slashes.
	p = multiSlashRE.ReplaceAllString(p, "/")
	// Strip trailing slash except root.
	if len(p) > 1 {
		p = strings.TrimRight(p, "/")
		if p == "" {
			p = "/"
		}
	}
	return p, paramNames
}

func cleanParamExpr(expr string) string {
	// Handle common expressions like encodeURIComponent(userId) or user.id.
	if lp := strings.LastIndexByte(expr, '('); lp >= 0 {
		if rp := strings.IndexByte(expr[lp+1:], ')'); rp >= 0 {
			inner := strings.TrimSpace(expr[lp+1 : lp+1+rp])
			if inner != "" {
				expr = inner
			}
		}
	}
	if dot := strings.LastIndexByte(expr, '.'); dot >= 0 && dot+1 < len(expr) {
		expr = expr[dot+1:]
	}
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return "param"
	}
	return expr
}

// SupportedLang reports whether lang (or filePath's extension) is supported by
// the HTTP contract extractor.
func SupportedLang(lang, filePath string) bool {
	return normalizeLang(lang, filePath) != ""
}

func normalizeLang(lang, filePath string) string {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "go", "golang":
		return "go"
	case "typescript", "ts", "tsx":
		return "typescript"
	case "javascript", "js", "jsx", "mjs", "cjs":
		return "javascript"
	case "python", "py":
		return "python"
	}
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".go":
		return "go"
	case ".ts", ".tsx":
		return "typescript"
	case ".js", ".jsx", ".mjs", ".cjs":
		return "javascript"
	case ".py":
		return "python"
	default:
		return ""
	}
}

type httpPattern struct {
	re         *regexp.Regexp
	role       Role
	method     string // fixed method when methodGrp == 0
	methodGrp  int
	pathGrp    int
	handlerGrp int
	framework  string
	confidence float64
	languages  []string
	// multiMethodGrp captures a Flask methods=[...] argument list when > 0.
	multiMethodGrp int
	// isNetHTTP flags net/http providers so trailing slashes mark Subtree=true.
	isNetHTTP bool
	// isFetchFallback marks default-GET fetch(...) so explicit-method fetch wins.
	isFetchFallback bool
}

var httpPatterns = []httpPattern{
	// ---- Go providers ----
	// Go 1.22+ net/http stdlib mux: HandleFunc("METHOD /path", h) / Handle("METHOD /path", h)
	{
		re:         regexp.MustCompile(`(?:Handle|HandleFunc)\(\s*["` + "`" + `](GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)\s+(/[^"` + "`" + `]*)["` + "`" + `]\s*(?:,\s*([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?))?`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		handlerGrp: 3,
		framework:  "net/http",
		confidence: 0.95,
		languages:  []string{"go"},
		isNetHTTP:  true,
	},
	// Legacy net/http HandleFunc("/path", h) / Handle("/path", h) -> ANY
	{
		re:         regexp.MustCompile(`(?:Handle|HandleFunc)\(\s*["` + "`" + `](/[^"` + "`" + `]*)["` + "`" + `]\s*(?:,\s*([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?))?`),
		role:       RoleProvider,
		method:     "ANY",
		pathGrp:    1,
		handlerGrp: 2,
		framework:  "net/http",
		confidence: 0.90,
		languages:  []string{"go"},
		isNetHTTP:  true,
	},
	// Gin / Echo / Chi router verb methods (both TitleCase and UPPERCASE on common router names)
	{
		re:         regexp.MustCompile(`(?:^|[^/])\b(?:r|g|e|router|group|api|v\d+|mux|app|srv|server)\.(Get|Post|Put|Delete|Patch|Head|Options|GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)\(\s*["` + "`" + `](/[^"` + "`" + `]*)["` + "`" + `]\s*(?:,\s*([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?))?`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		handlerGrp: 3,
		framework:  "gin/echo/chi",
		confidence: 0.90,
		languages:  []string{"go"},
	},
	// Arbitrary receiver uppercase verb (Gin/Echo/Fiber: usersGroup.GET("/...", h))
	{
		re:         regexp.MustCompile(`\.(GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)\(\s*["` + "`" + `](/[^"` + "`" + `]*)["` + "`" + `]\s*(?:,\s*([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)?))?`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		handlerGrp: 3,
		framework:  "gin/echo/chi",
		confidence: 0.88,
		languages:  []string{"go"},
	},

	// ---- Go consumers ----
	{
		re:         regexp.MustCompile(`\bhttp\.(Get|Post|Head)\(\s*["` + "`" + `]([^"` + "`" + `]+)["` + "`" + `]`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "net/http",
		confidence: 0.90,
		languages:  []string{"go"},
	},
	{
		re:         regexp.MustCompile(`\bhttp\.PostForm\(\s*["` + "`" + `]([^"` + "`" + `]+)["` + "`" + `]`),
		role:       RoleConsumer,
		method:     "POST",
		pathGrp:    1,
		framework:  "net/http",
		confidence: 0.90,
		languages:  []string{"go"},
	},
	{
		re:         regexp.MustCompile(`\bhttp\.NewRequest(?:WithContext)?\(\s*(?:[^,]+,\s*)?(?:["` + "`" + `](\w+)["` + "`" + `]|(http\.Method(?:Get|Post|Put|Delete|Patch|Head|Options)))\s*,\s*["` + "`" + `]([^"` + "`" + `]+)["` + "`" + `]`),
		role:       RoleConsumer,
		methodGrp:  1, // falls back to group 2 in extractor
		pathGrp:    3,
		framework:  "net/http",
		confidence: 0.90,
		languages:  []string{"go"},
	},

	// ---- TS/JS providers ----
	{
		re:         regexp.MustCompile(`\bfastify\.(get|post|put|delete|patch|head|options|all)\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]\s*(?:,\s*([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)?))?`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		handlerGrp: 3,
		framework:  "fastify",
		confidence: 0.90,
		languages:  []string{"typescript", "javascript"},
	},
	{
		re:         regexp.MustCompile(`\b(?:app|router|server|api|v\d+)\.(get|post|put|delete|patch|head|options|all)\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]\s*(?:,\s*([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)?))?`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		handlerGrp: 3,
		framework:  "express",
		confidence: 0.90,
		languages:  []string{"typescript", "javascript"},
	},
	{
		re:         regexp.MustCompile(`\b(?:router|app)\.del\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]\s*(?:,\s*([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)?))?`),
		role:       RoleProvider,
		method:     "DELETE",
		pathGrp:    1,
		handlerGrp: 2,
		framework:  "koa",
		confidence: 0.85,
		languages:  []string{"typescript", "javascript"},
	},
	{
		re:         regexp.MustCompile(`@(Get|Post|Put|Delete|Patch|Head|Options|All)\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "nestjs",
		confidence: 0.90,
		languages:  []string{"typescript", "javascript"},
	},

	// ---- TS/JS consumers ----
	// fetch with explicit method: '<VERB>' tried before fallback GET fetch.
	{
		re:         regexp.MustCompile(`\bfetch\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `][^)]*?method\s*:\s*["'](\w+)["']`),
		role:       RoleConsumer,
		methodGrp:  2,
		pathGrp:    1,
		framework:  "fetch",
		confidence: 0.90,
		languages:  []string{"typescript", "javascript"},
	},
	{
		re:              regexp.MustCompile(`\bfetch\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]`),
		role:            RoleConsumer,
		method:          "GET",
		pathGrp:         1,
		framework:       "fetch",
		confidence:      0.70,
		languages:       []string{"typescript", "javascript"},
		isFetchFallback: true,
	},
	{
		re:         regexp.MustCompile(`\baxios\.(get|post|put|delete|patch|head|options)(?:<[^<>()]*>)?\(\s*["'` + "`" + `]([^"'` + "`" + `]+)["'` + "`" + `]`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "axios",
		confidence: 0.90,
		languages:  []string{"typescript", "javascript"},
	},

	// ---- Python providers ----
	// FastAPI / Flask 2.x verb decorators: @app.get("/users/{id}")
	{
		re:         regexp.MustCompile(`@[A-Za-z_]\w*\.(get|post|put|delete|patch|head|options)\(\s*["']([^"']+)["']`),
		role:       RoleProvider,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "fastapi/flask",
		confidence: 0.90,
		languages:  []string{"python"},
	},
	// Flask / Blueprint @app.route("/users/<int:id>", methods=["GET", "POST"])
	{
		re:             regexp.MustCompile(`@[A-Za-z_]\w*\.route\(\s*["']([^"']+)["']([^)]*)\)`),
		role:           RoleProvider,
		method:         "GET",
		pathGrp:        1,
		multiMethodGrp: 2,
		framework:      "flask",
		confidence:     0.90,
		languages:      []string{"python"},
	},

	// ---- Python consumers ----
	{
		re:         regexp.MustCompile(`\brequests\.(get|post|put|delete|patch|head|options)\(\s*f?["']([^"']+)["']`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "requests",
		confidence: 0.85,
		languages:  []string{"python"},
	},
	{
		re:         regexp.MustCompile(`\brequests\.request\(\s*["'](\w+)["']\s*,\s*f?["']([^"']+)["']`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "requests",
		confidence: 0.85,
		languages:  []string{"python"},
	},
	{
		re:         regexp.MustCompile(`\bhttpx\.(get|post|put|delete|patch|head|options)\(\s*f?["']([^"']+)["']`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "httpx",
		confidence: 0.85,
		languages:  []string{"python"},
	},
	{
		re:         regexp.MustCompile(`\bhttpx\.request\(\s*["'](\w+)["']\s*,\s*f?["']([^"']+)["']`),
		role:       RoleConsumer,
		methodGrp:  1,
		pathGrp:    2,
		framework:  "httpx",
		confidence: 0.85,
		languages:  []string{"python"},
	},
}

var (
	flaskMethodsRE = regexp.MustCompile(`methods\s*=\s*[\[\(]([^\]\)]+)[\]\)]`)
	quotedVerbRE   = regexp.MustCompile(`["']([A-Za-z]+)["']`)
	pyDefRE        = regexp.MustCompile(`^\s*(?:async\s+)?def\s+([A-Za-z_]\w*)\s*\(`)
)

var prefilterMarkers = map[string][][]byte{
	"go": {
		[]byte("Handle("),
		[]byte("HandleFunc("),
		[]byte("http.Get("),
		[]byte("http.Post("),
		[]byte("http.PostForm("),
		[]byte("http.Head("),
		[]byte("http.NewRequest"),
		[]byte(".Get("),
		[]byte(".Post("),
		[]byte(".Put("),
		[]byte(".Delete("),
		[]byte(".Patch("),
		[]byte(".Head("),
		[]byte(".Options("),
		[]byte(".GET("),
		[]byte(".POST("),
		[]byte(".PUT("),
		[]byte(".DELETE("),
		[]byte(".PATCH("),
		[]byte(".HEAD("),
		[]byte(".OPTIONS("),
	},
	"typescript": tsJsMarkers,
	"javascript": tsJsMarkers,
	"python": {
		[]byte("@"),
		[]byte("requests."),
		[]byte("httpx."),
	},
}

var tsJsMarkers = [][]byte{
	[]byte("fetch("),
	[]byte("axios."),
	[]byte("app."),
	[]byte("router."),
	[]byte("fastify."),
	[]byte("server."),
	[]byte("api."),
	[]byte("@Get("),
	[]byte("@Post("),
	[]byte("@Put("),
	[]byte("@Delete("),
	[]byte("@Patch("),
	[]byte("@Head("),
	[]byte("@Options("),
	[]byte("@All("),
}

// ExtractHTTPFromSource extracts HTTP contracts from src without pre-extracted
// symbols. It is a convenience wrapper around ExtractHTTP.
func ExtractHTTPFromSource(lang, filePath string, src []byte) []HTTPContract {
	return ExtractHTTP(lang, filePath, src, nil)
}

// ExtractHTTP scans src for HTTP route providers and consumers in Go,
// TypeScript, JavaScript, and Python, normalizing paths to canonical
// "http::METHOD::/normalized/path" contract IDs and attaching enclosing or
// handler symbol names when available.
func ExtractHTTP(lang, filePath string, src []byte, fileSymbols []symbols.Symbol) []HTTPContract {
	if len(src) == 0 || len(src) > MaxSourceBytes {
		return nil
	}
	normLang := normalizeLang(lang, filePath)
	if normLang == "" {
		return nil
	}
	if markers, ok := prefilterMarkers[normLang]; ok && !hasAnyMarker(src, markers) {
		return nil
	}

	text := string(src)
	lines := strings.Split(text, "\n")
	lineOffsets := buildLineOffsets(lines)

	sortedSyms := make([]symbols.Symbol, len(fileSymbols))
	copy(sortedSyms, fileSymbols)
	sort.Slice(sortedSyms, func(i, j int) bool {
		if sortedSyms[i].StartLine != sortedSyms[j].StartLine {
			return sortedSyms[i].StartLine < sortedSyms[j].StartLine
		}
		return sortedSyms[i].EndLine > sortedSyms[j].EndLine
	})

	type dedupKey struct {
		role       Role
		contractID string
		line       int
	}
	bestByKey := make(map[dedupKey]HTTPContract)
	// Track explicit-method fetch matches by (line, normPath) so the default-GET
	// fetch fallback doesn't emit a duplicate GET on the same line.
	explicitFetch := make(map[string]struct{})

	for _, pat := range httpPatterns {
		if !patternMatchesLang(pat.languages, normLang) {
			continue
		}
		matches := pat.re.FindAllStringSubmatchIndex(text, -1)
		for _, m := range matches {
			lineNum := lineAtOffset(lineOffsets, m[0])
			rawPath := extractSubmatch(text, m, pat.pathGrp)
			if rawPath == "" {
				continue
			}

			if pat.role == RoleConsumer && !isLikelyHTTPConsumerTarget(rawPath) {
				continue
			}

			normPath, paramNames := NormalizeHTTPPath(rawPath)
			subtree := pat.isNetHTTP && pat.role == RoleProvider && len(rawPath) > 1 && strings.HasSuffix(strings.TrimSpace(rawPath), "/")

			if pat.isFetchFallback {
				fk := fetchKey(lineNum, normPath)
				if _, exists := explicitFetch[fk]; exists {
					continue
				}
			}

			methods := extractMethods(text, m, pat)
			if len(methods) == 0 {
				continue
			}

			handlerName := ""
			if pat.handlerGrp > 0 && pat.role == RoleProvider {
				handlerName = strings.TrimSpace(extractSubmatch(text, m, pat.handlerGrp))
			}

			symName := resolveSymbolName(normLang, pat.role, lineNum, handlerName, lines, sortedSyms)

			for _, method := range methods {
				method = NormalizeHTTPMethod(method)
				if pat.framework == "fetch" && !pat.isFetchFallback {
					explicitFetch[fetchKey(lineNum, normPath)] = struct{}{}
				}
				cid := CanonicalContractID(method, normPath)
				c := HTTPContract{
					ContractID:  cid,
					Method:      method,
					Path:        normPath,
					RawPath:     rawPath,
					ParamNames:  paramNames,
					Role:        pat.role,
					Framework:   pat.framework,
					Lang:        normLang,
					FilePath:    filePath,
					Line:        lineNum,
					SymbolName:  symName,
					HandlerName: handlerName,
					Confidence:  pat.confidence,
					Subtree:     subtree,
				}
				dk := dedupKey{role: c.Role, contractID: c.ContractID, line: c.Line}
				if prev, exists := bestByKey[dk]; !exists || c.Confidence > prev.Confidence {
					bestByKey[dk] = c
				}
			}
		}
	}

	if len(bestByKey) == 0 {
		return nil
	}
	out := make([]HTTPContract, 0, len(bestByKey))
	for _, c := range bestByKey {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Line != out[j].Line {
			return out[i].Line < out[j].Line
		}
		if out[i].Role != out[j].Role {
			return out[i].Role < out[j].Role
		}
		if out[i].ContractID != out[j].ContractID {
			return out[i].ContractID < out[j].ContractID
		}
		return out[i].Framework < out[j].Framework
	})
	return out
}

func extractMethods(text string, m []int, pat httpPattern) []string {
	if pat.multiMethodGrp > 0 {
		args := extractSubmatch(text, m, pat.multiMethodGrp)
		if mm := flaskMethodsRE.FindStringSubmatch(args); len(mm) >= 2 {
			verbs := quotedVerbRE.FindAllStringSubmatch(mm[1], -1)
			if len(verbs) > 0 {
				out := make([]string, 0, len(verbs))
				for _, v := range verbs {
					out = append(out, v[1])
				}
				return out
			}
		}
		return []string{pat.method}
	}
	if pat.methodGrp > 0 {
		if v := extractSubmatch(text, m, pat.methodGrp); v != "" {
			return []string{v}
		}
		// Fallback for Go http.NewRequest where group 2 holds http.MethodXxx.
		if pat.methodGrp == 1 && pat.pathGrp == 3 {
			if v := extractSubmatch(text, m, 2); v != "" {
				return []string{v}
			}
		}
	}
	if pat.method != "" {
		return []string{pat.method}
	}
	return nil
}

func extractSubmatch(text string, m []int, grp int) string {
	if grp <= 0 || grp*2+1 >= len(m) {
		return ""
	}
	start, end := m[grp*2], m[grp*2+1]
	if start < 0 || end <= start || end > len(text) {
		return ""
	}
	return text[start:end]
}

func resolveSymbolName(lang string, role Role, line int, handlerName string, lines []string, sortedSyms []symbols.Symbol) string {
	if role == RoleProvider {
		if handlerName != "" {
			if resolved := findSymbolByName(sortedSyms, handlerName); resolved != "" {
				return resolved
			}
			return handlerName
		}
		// Python decorators (@app.get / @bp.route) precede the def line.
		if lang == "python" {
			if name := findFollowingPythonDef(line, lines, sortedSyms); name != "" {
				return name
			}
		}
	}
	return findEnclosingSymbol(sortedSyms, line)
}

func findFollowingPythonDef(decoratorLine int, lines []string, sortedSyms []symbols.Symbol) string {
	// Look ahead up to 5 lines past stacked decorators to find the handler def.
	maxLine := decoratorLine + 5
	if maxLine > len(lines) {
		maxLine = len(lines)
	}
	for ln := decoratorLine + 1; ln <= maxLine; ln++ {
		trimmed := strings.TrimSpace(lines[ln-1])
		if trimmed == "" || strings.HasPrefix(trimmed, "@") || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if m := pyDefRE.FindStringSubmatch(lines[ln-1]); len(m) >= 2 {
			if resolved := findSymbolByName(sortedSyms, m[1]); resolved != "" {
				return resolved
			}
			return m[1]
		}
		break
	}
	return ""
}

func findSymbolByName(sortedSyms []symbols.Symbol, ident string) string {
	short := ident
	if dot := strings.LastIndexByte(short, '.'); dot >= 0 {
		short = short[dot+1:]
	}
	for _, s := range sortedSyms {
		if s.Kind != "func" && s.Kind != "method" {
			continue
		}
		if s.QualifiedName == ident || s.Name == short {
			if s.QualifiedName != "" {
				return s.QualifiedName
			}
			return s.Name
		}
	}
	return ""
}

func findEnclosingSymbol(sortedSyms []symbols.Symbol, line int) string {
	best := ""
	bestStart := 0
	for _, s := range sortedSyms {
		if s.Kind != "func" && s.Kind != "method" {
			continue
		}
		if s.StartLine <= line && s.EndLine >= line && s.StartLine >= bestStart {
			bestStart = s.StartLine
			if s.QualifiedName != "" {
				best = s.QualifiedName
			} else {
				best = s.Name
			}
		}
	}
	return best
}

func isLikelyHTTPConsumerTarget(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	// Reject obvious non-HTTP schemes.
	if idx := strings.Index(lower, "://"); idx > 0 {
		scheme := lower[:idx]
		if scheme != "http" && scheme != "https" {
			return false
		}
		return true
	}
	// Strip query/fragment for static asset and filesystem path checks.
	pathPart := lower
	if q := strings.IndexAny(pathPart, "?#"); q >= 0 {
		pathPart = pathPart[:q]
	}
	for _, prefix := range []string{"/static/", "/assets/", "/public/", "/etc/", "/tmp/", "/usr/", "/var/"} {
		if strings.HasPrefix(pathPart, prefix) {
			return false
		}
	}
	for _, ext := range []string{".css", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".woff", ".woff2", ".ttf", ".map"} {
		if strings.HasSuffix(pathPart, ext) {
			return false
		}
	}
	return strings.Contains(s, "/")
}

func hasAnyMarker(src []byte, markers [][]byte) bool {
	for _, m := range markers {
		if bytes.Contains(src, m) {
			return true
		}
	}
	return false
}

func patternMatchesLang(langs []string, lang string) bool {
	if len(langs) == 0 {
		return true
	}
	for _, l := range langs {
		if l == lang {
			return true
		}
	}
	return false
}

func buildLineOffsets(lines []string) []int {
	offs := make([]int, len(lines))
	pos := 0
	for i, l := range lines {
		offs[i] = pos
		pos += len(l) + 1
	}
	return offs
}

func lineAtOffset(lineOffsets []int, offset int) int {
	idx := sort.Search(len(lineOffsets), func(i int) bool {
		return lineOffsets[i] > offset
	})
	if idx <= 0 {
		return 1
	}
	return idx
}

func fetchKey(line int, normPath string) string {
	return strconv.Itoa(line) + "\x00" + normPath
}
