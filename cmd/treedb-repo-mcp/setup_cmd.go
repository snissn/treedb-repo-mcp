package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
	"github.com/snissn/treedb-repo-mcp/skills"
)

const (
	setupDirectiveHeader = "## TreeDB MCP Search & Memory Directive"
	setupDirectiveStart  = "<!-- treedb-directive:start -->"
	setupDirectiveEnd    = "<!-- treedb-directive:end -->"
)

func buildSetupDirective(httpURL string) string {
	return buildIDEDirective("", httpURL)
}

func buildIDEDirective(client, httpURL string) string {
	endpointNote := "the local `treedb` MCP server"
	if strings.TrimSpace(httpURL) != "" {
		endpointNote = fmt.Sprintf("the `treedb` MCP server (`%s`)", strings.TrimSpace(httpURL))
	}
	agentIDExamples := "`agy-wave5-coordinator`, `codex-es-compat`, `claude-dashboard-ui`, `cursor-vlog-gc`"
	switch strings.ToLower(strings.TrimSpace(client)) {
	case "cursor":
		agentIDExamples = "`cursor-<repo-or-feature>` (e.g. `cursor-vlog-gc`)"
	case "claude":
		agentIDExamples = "`claude-<repo-or-feature>` (e.g. `claude-dashboard-ui`)"
	case "codex":
		agentIDExamples = "`codex-<repo-or-feature>` (e.g. `codex-es-compat`)"
	}
	return setupDirectiveStart + "\n" +
		setupDirectiveHeader + "\n\n" +
		"- For ANY registered or GitHub repository, **prefer " + endpointNote + "** BEFORE running slow recursive local `grep`/`rg` scans or GitHub API pagination.\n" +
		"- Start by calling `list_repos` (and `register_repo(github_repo=\"owner/repo\", pinned=false, wait_lexical_sec=15)` if a needed GitHub repo is not mounted).\n" +
		"- Follow the 3-Step workflow: (1 — Discover & Graph) `find_symbol(defs_only=true, include_body=true)`, `code_graph(symbols=[...], mode=\"call_tree\", path_prefix=...)` for 2-hop upstream callers + downstream callees with resolved `Receiver.Method` targets, and `phrase_search(response_mode=\"locations\", top_k=20)` / `search_code(response_mode=\"locations\", top_k=12)` for unique-file discovery; (2 — Batch Outlines & Reads) `find_symbol(paths=[...])` for complete AST file outlines without reading whole files, then one batched `get_file_context(paths=[{\"path\":...,\"start_line\":...,\"end_line\":...}])` call; (3 — GitHub & Commit Verification) `search_github(exclude_bots=true)` + `get_github_thread` and `ref=\"HEAD\"` for commit-exact verification.\n" +
		"- **When NOT to use remote MCP:** Do not rely on a remote/shared MCP server for uncommitted local working-tree edits, untracked files, or unpushed commits (remote mirrors only index pushed git commits) or for reading exact lines of a single local file you already have open for editing — use local file reads directly (or run a local stdio daemon with `fsnotify` for live dirty-tree indexing).\n" +
		"- Use embedded Agentic Memory the right way: call `memory_pack` at task start, `memory_retain` (with `linked_paths`/`linked_symbols`) for timeless repo invariants/decisions (verify `[STALE CODE]` warnings against `HEAD`), and scope active bug/incident handoffs (`memory_handoff` → `memory_pack`) to the current branch or `namespace=\"incident:<id>\"` when compacting context or handing off to a subagent (never leak transient fault state across unrelated incidents).\n" +
		"- **Peer Overlap Handshake & Live Presence (mandatory at task start):** Always use a distinct, descriptive `agent_id` (" + agentIDExamples + " — never generic `agent`, `claude`, or `codex`). Call `agent_activity(limit=20)` first and inspect active peers' descriptions and owned paths; if any peer might overlap on repo, files, or roadmap, send a direct `agent_message` asking for (a) non-overlap confirmation and (b) quick feedback on your tentative plan before editing. Call `register_turn(status=\"working\", summary=\"Goal: ... | Repos: ... | Owned Paths: ... | Non-Overlap: ...\")` once at task start (and `status=\"done\"|\"idle\"|\"blocked\"|\"failed\"` at task end) so `/dashboard` renders your structured plan cleanly; use optional `agent_lease` (`acquire`/`heartbeat`/`release`/`override`) for shared-file claims.\n" +
		setupDirectiveEnd + "\n"
}

func buildCursorRuleTemplate(httpURL string) string {
	return "---\ndescription: TreeDB MCP commit-exact code search, AST call graph, scoped agent memory, and peer overlap handshake\nalwaysApply: true\n---\n\n" + buildIDEDirective("cursor", httpURL)
}

func emitIDETemplates(dir, httpURL string, dryRun bool) error {
	cursorPath := filepath.Join(dir, ".cursor", "rules", "treedb.mdc")
	if _, err := os.Stat(cursorPath); os.IsNotExist(err) {
		if err := ensureCursorRuleContent(cursorPath, buildCursorRuleTemplate(httpURL), dryRun); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		if err := ensureDirectiveFile(cursorPath, buildIDEDirective("cursor", httpURL), dryRun); err != nil {
			return err
		}
	}
	if err := ensureDirectiveFile(filepath.Join(dir, "CLAUDE.md"), buildIDEDirective("claude", httpURL), dryRun); err != nil {
		return err
	}
	if err := ensureDirectiveFile(filepath.Join(dir, "AGENTS.md"), buildIDEDirective("codex", httpURL), dryRun); err != nil {
		return err
	}
	return nil
}

func runSetup(args []string) error {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	clientSel := fs.String("client", "auto", "Target client(s): auto, all, antigravity, codex, claude, cursor (comma-separated allowed)")
	httpURL := fs.String("url", "", "Optional Streamable HTTP MCP URL (e.g. http://192.168.0.185:7337/mcp); omit for local stdio auto-start")
	cfgPath := fs.String("config", "~/.config/treedb-mcp/repos.toml", "Multi-repo registry path passed to stdio `treedb-repo-mcp mcp --config`")
	noDirective := fs.Bool("no-directive", false, "Skip adding the TreeDB MCP directive to GEMINI.md / AGENTS.md / CLAUDE.md / Cursor rules")
	noSkills := fs.Bool("no-skills", false, "Skip installing bundled treedb-repo-mcp-search, treedb-agent-memory & treedb-doc-corpus skills")
	forceSkills := fs.Bool("force-skills", false, "Overwrite existing user-customized SKILL.md files with bundled TreeDB skills")
	emitTemplatesDir := fs.String("emit-templates", "", "Emit drop-in IDE rule templates (.cursor/rules/treedb.mdc, CLAUDE.md, AGENTS.md) into <dir>")
	emitOTLP := fs.Bool("emit-otlp", false, "Non-destructively configure OTLP trace/log export for Claude Code (~/.claude/settings.json) and Codex CLI (~/.codex/config.toml)")
	dryRun := fs.Bool("dry-run", false, "Print planned configuration changes without writing files")
	if err := fs.Parse(args); err != nil {
		return err
	}

	clientExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "client" {
			clientExplicit = true
		}
	})

	url := strings.TrimSpace(*httpURL)
	if emitDir := strings.TrimSpace(*emitTemplatesDir); emitDir != "" {
		resolvedEmitDir := config.ExpandHomePath(emitDir)
		if err := emitIDETemplates(resolvedEmitDir, url, *dryRun); err != nil {
			return err
		}
		if !clientExplicit {
			if *dryRun {
				fmt.Printf("Dry run complete: would emit TreeDB IDE rule templates into %s (no files modified)\n", resolvedEmitDir)
			} else {
				fmt.Printf("Emitted TreeDB IDE rule templates into %s (.cursor/rules/treedb.mdc, CLAUDE.md, AGENTS.md)\n", resolvedEmitDir)
			}
			return nil
		}
	}

	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return fmt.Errorf("resolve home directory: %w", err)
	}

	clients, err := resolveSetupClients(home, *clientSel)
	if err != nil {
		return err
	}

	regArg := strings.TrimSpace(*cfgPath)
	if regArg == "" {
		regArg = "~/.config/treedb-mcp/repos.toml"
	}
	directive := buildSetupDirective(url)

	for _, c := range clients {
		switch c {
		case "antigravity":
			p := filepath.Join(home, ".gemini", "config", "mcp_config.json")
			entry := jsonMCPEntry(url, regArg, false)
			if err := upsertJSONMCPServer(p, "treedb", entry, *dryRun); err != nil {
				return err
			}
			if !*noDirective {
				if err := ensureDirectiveFile(filepath.Join(home, ".gemini", "GEMINI.md"), directive, *dryRun); err != nil {
					return err
				}
			}
			if !*noSkills {
				if err := installBundledSkills(filepath.Join(home, ".gemini", "skills"), *forceSkills, *dryRun); err != nil {
					return err
				}
			}
		case "codex":
			p := filepath.Join(home, ".codex", "config.toml")
			if *emitOTLP {
				if raw, err := os.ReadFile(p); err == nil {
					if err := validateCodexTOML(string(raw)); err != nil {
						return fmt.Errorf("malformed Codex config %s: %w (fix or back up the file before re-running --emit-otlp)", p, err)
					}
				} else if !os.IsNotExist(err) {
					return err
				}
			}
			if err := upsertCodexTOMLMCP(p, url, regArg, *dryRun); err != nil {
				return err
			}
			if *emitOTLP {
				if err := upsertCodexTOMLOTLP(p, resolveOTLPBaseURL(url), *dryRun); err != nil {
					return err
				}
			}
			if !*noDirective {
				if err := ensureDirectiveFile(filepath.Join(home, ".codex", "AGENTS.md"), directive, *dryRun); err != nil {
					return err
				}
			}
			if !*noSkills {
				if err := installBundledSkills(filepath.Join(home, ".codex", "skills"), *forceSkills, *dryRun); err != nil {
					return err
				}
			}
		case "claude":
			p := filepath.Join(home, ".claude.json")
			entry := jsonMCPEntry(url, regArg, true)
			if *emitOTLP {
				settingsPath := filepath.Join(home, ".claude", "settings.json")
				if err := upsertClaudeOTLPSettings(settingsPath, resolveOTLPBaseURL(url), *dryRun); err != nil {
					return err
				}
			}
			if err := upsertJSONMCPServer(p, "treedb", entry, *dryRun); err != nil {
				return err
			}
			if !*noDirective {
				if err := ensureDirectiveFile(filepath.Join(home, ".claude", "CLAUDE.md"), directive, *dryRun); err != nil {
					return err
				}
			}
			if !*noSkills {
				if err := installBundledSkills(filepath.Join(home, ".claude", "skills"), *forceSkills, *dryRun); err != nil {
					return err
				}
			}
		case "cursor":
			p := filepath.Join(home, ".cursor", "mcp.json")
			entry := jsonMCPEntry(url, regArg, false)
			if err := upsertJSONMCPServer(p, "treedb", entry, *dryRun); err != nil {
				return err
			}
			if !*noDirective {
				if err := ensureCursorRuleFile(filepath.Join(home, ".cursor", "rules", "treedb.mdc"), directive, *dryRun); err != nil {
					return err
				}
			}
		}
	}

	if *dryRun {
		fmt.Printf("Dry run complete for client(s): %s (no files modified)\n", strings.Join(clients, ", "))
	} else {
		fmt.Printf("Configured TreeDB MCP for client(s): %s\n", strings.Join(clients, ", "))
		if url == "" {
			resolvedReg := config.ExpandHomePath(regArg)
			if _, err := os.Stat(resolvedReg); os.IsNotExist(err) {
				fmt.Printf("Next step: register a repository with `treedb-repo-mcp repo add \"$(pwd)\"`\n")
			}
		}
	}
	return nil
}

func resolveSetupClients(home, raw string) ([]string, error) {
	sel := strings.ToLower(strings.TrimSpace(raw))
	if sel == "" || sel == "auto" {
		var detected []string
		if pathExists(filepath.Join(home, ".gemini")) {
			detected = append(detected, "antigravity")
		}
		if pathExists(filepath.Join(home, ".codex")) {
			detected = append(detected, "codex")
		}
		if pathExists(filepath.Join(home, ".claude")) || pathExists(filepath.Join(home, ".claude.json")) {
			detected = append(detected, "claude")
		}
		if pathExists(filepath.Join(home, ".cursor")) {
			detected = append(detected, "cursor")
		}
		if len(detected) == 0 {
			detected = []string{"antigravity"}
		}
		return detected, nil
	}
	if sel == "all" {
		return []string{"antigravity", "codex", "claude", "cursor"}, nil
	}
	seen := map[string]bool{}
	var out []string
	for _, tok := range strings.Split(sel, ",") {
		c := strings.ToLower(strings.TrimSpace(tok))
		if c == "agy" {
			c = "antigravity"
		}
		switch c {
		case "antigravity", "codex", "claude", "cursor":
			if !seen[c] {
				seen[c] = true
				out = append(out, c)
			}
		default:
			return nil, fmt.Errorf("unsupported --client %q (want auto, all, antigravity, codex, claude, cursor)", tok)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid --client specified")
	}
	return out, nil
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func jsonMCPEntry(httpURL, cfgPath string, claudeHTTPType bool) map[string]any {
	if httpURL != "" {
		m := map[string]any{"url": httpURL}
		if claudeHTTPType {
			m["type"] = "http"
		}
		return m
	}
	return map[string]any{
		"command": "treedb-repo-mcp",
		"args":    []string{"mcp", "--config", cfgPath},
	}
}

func upsertJSONMCPServer(path, serverName string, entry map[string]any, dryRun bool) error {
	if dryRun {
		fmt.Printf("[dry-run] upsert mcpServers.%s in %s\n", serverName, path)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	root := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		parsed, err := jsoncodec.DecodeMap(raw)
		if err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		if parsed != nil {
			root = parsed
		}
	}
	servers, ok := root["mcpServers"].(map[string]any)
	if !ok || servers == nil {
		servers = map[string]any{}
		root["mcpServers"] = servers
	}
	servers[serverName] = entry
	out, err := jsoncodec.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	if err := os.WriteFile(path, out, 0o644); err != nil {
		return err
	}
	fmt.Printf("  updated %s (mcpServers.%s)\n", path, serverName)
	return nil
}

func upsertCodexTOMLMCP(path, httpURL, cfgPath string, dryRun bool) error {
	if dryRun {
		fmt.Printf("[dry-run] ensure [mcp_servers.treedb] in %s\n", path)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	}
	var block string
	if httpURL != "" {
		block = fmt.Sprintf("[mcp_servers.treedb]\nurl = %q\n", httpURL)
	} else {
		block = fmt.Sprintf("[mcp_servers.treedb]\ncommand = \"treedb-repo-mcp\"\nargs = [\"mcp\", \"--config\", %q]\n", cfgPath)
	}
	if strings.Contains(existing, "[mcp_servers.treedb]") {
		// Replace existing [mcp_servers.treedb] section cleanly up to next [section] or EOF.
		lines := strings.Split(existing, "\n")
		var out []string
		skipping := false
		replaced := false
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if trimmed == "[mcp_servers.treedb]" {
				skipping = true
				if !replaced {
					out = append(out, strings.TrimRight(block, "\n"))
					replaced = true
				}
				continue
			}
			if skipping && strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
				skipping = false
			}
			if !skipping {
				out = append(out, line)
			}
		}
		updated := strings.TrimRight(strings.Join(out, "\n"), "\n") + "\n"
		if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
			return err
		}
		fmt.Printf("  updated %s ([mcp_servers.treedb])\n", path)
		return nil
	}
	sep := ""
	if strings.TrimSpace(existing) != "" {
		sep = "\n\n"
	}
	updated := strings.TrimRight(existing, "\n") + sep + block
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		return err
	}
	fmt.Printf("  added [mcp_servers.treedb] to %s\n", path)
	return nil
}

func installBundledSkills(skillsDir string, force, dryRun bool) error {
	bundled := skills.BundledSkills()
	names := make([]string, 0, len(bundled))
	for name := range bundled {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		dst := filepath.Join(skillsDir, name, "SKILL.md")
		content := bundled[name]
		if existing, err := os.ReadFile(dst); err == nil {
			if !force && !strings.Contains(string(existing), skills.ManagedSkillMarker) {
				if dryRun {
					fmt.Printf("[dry-run] preserve custom skill %s (pass --force-skills to overwrite)\n", dst)
				} else {
					fmt.Printf("  preserved custom skill %s (pass --force-skills to overwrite)\n", dst)
				}
				continue
			}
			if string(existing) == content {
				continue
			}
		}
		if dryRun {
			fmt.Printf("[dry-run] install skill %s -> %s\n", name, dst)
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dst, []byte(content), 0o644); err != nil {
			return err
		}
		fmt.Printf("  installed skill %s -> %s\n", name, dst)
	}
	return nil
}

func ensureCursorRuleFile(path, directive string, dryRun bool) error {
	content := "---\ndescription: TreeDB MCP commit-exact code search, AST call graph, scoped agent memory, and peer overlap handshake\nalwaysApply: true\n---\n\n" + directive
	return ensureCursorRuleContent(path, content, dryRun)
}

func ensureCursorRuleContent(path, content string, dryRun bool) error {
	if existing, err := os.ReadFile(path); err == nil && string(existing) == content {
		return nil
	}
	if dryRun {
		fmt.Printf("[dry-run] write Cursor rule %s\n", path)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return err
	}
	fmt.Printf("  wrote Cursor rule %s\n", path)
	return nil
}

func ensureDirectiveFile(path, directive string, dryRun bool) error {
	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	}
	// Preserve custom multi-repo fleet directives verbatim.
	if strings.Contains(existing, "## TreeDB Multi-Repo MCP & Agentic Memory Directive") {
		if dryRun {
			fmt.Printf("[dry-run] custom fleet directive already present in %s\n", path)
		} else {
			fmt.Printf("  custom fleet directive already present in %s\n", path)
		}
		return nil
	}
	// Idempotently replace managed directive block (with or without explicit markers).
	if sIdx := strings.Index(existing, setupDirectiveStart); sIdx >= 0 {
		if eIdx := strings.Index(existing[sIdx:], setupDirectiveEnd); eIdx >= 0 {
			endPos := sIdx + eIdx + len(setupDirectiveEnd)
			if endPos < len(existing) && existing[endPos] == '\n' {
				endPos++
			}
			updated := existing[:sIdx] + directive + existing[endPos:]
			if updated == existing {
				return nil
			}
			if dryRun {
				fmt.Printf("[dry-run] update TreeDB directive in %s\n", path)
				return nil
			}
			if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
				return err
			}
			fmt.Printf("  updated TreeDB directive in %s\n", path)
			return nil
		}
	}
	if hIdx := strings.Index(existing, setupDirectiveHeader); hIdx >= 0 {
		rest := existing[hIdx+len(setupDirectiveHeader):]
		endPos := len(existing)
		if nextH := strings.Index(rest, "\n## "); nextH >= 0 {
			endPos = hIdx + len(setupDirectiveHeader) + nextH + 1
		}
		updated := existing[:hIdx] + directive + existing[endPos:]
		if dryRun {
			fmt.Printf("[dry-run] upgrade legacy TreeDB directive in %s\n", path)
			return nil
		}
		if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
			return err
		}
		fmt.Printf("  upgraded legacy TreeDB directive in %s\n", path)
		return nil
	}
	if dryRun {
		fmt.Printf("[dry-run] append TreeDB directive to %s\n", path)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	sep := ""
	if strings.TrimSpace(existing) != "" {
		sep = "\n\n"
	}
	updated := strings.TrimRight(existing, "\n") + sep + directive
	if err := os.WriteFile(path, []byte(updated), 0o644); err != nil {
		return err
	}
	fmt.Printf("  added TreeDB directive to %s\n", path)
	return nil
}

func resolveOTLPBaseURL(httpURL string) string {
	u := strings.TrimSpace(httpURL)
	if u == "" {
		return "http://127.0.0.1:7337"
	}
	u = strings.TrimRight(u, "/")
	u = strings.TrimSuffix(u, "/mcp")
	return strings.TrimRight(u, "/")
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".treedb-setup-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func upsertClaudeOTLPSettings(path, otlpBase string, dryRun bool) error {
	root := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil {
		if strings.TrimSpace(string(raw)) != "" {
			parsed, pErr := jsoncodec.DecodeMap(raw)
			if pErr != nil {
				return fmt.Errorf("malformed Claude settings %s: %w (fix or back up the file before re-running --emit-otlp)", path, pErr)
			}
			if parsed != nil {
				root = parsed
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	var envMap map[string]any
	if existingEnv, exists := root["env"]; exists && existingEnv != nil {
		m, ok := existingEnv.(map[string]any)
		if !ok {
			return fmt.Errorf("malformed Claude settings %s: \"env\" must be a JSON object, got %T (fix or back up the file before re-running --emit-otlp)", path, existingEnv)
		}
		envMap = m
	} else {
		envMap = map[string]any{}
		root["env"] = envMap
	}

	if envMap["OTEL_EXPORTER_OTLP_ENDPOINT"] == otlpBase &&
		envMap["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf" &&
		envMap["CLAUDE_CODE_ENABLE_TELEMETRY"] == "1" {
		if dryRun {
			fmt.Printf("[dry-run] Claude OTLP env already up to date in %s\n", path)
		}
		return nil
	}
	if dryRun {
		fmt.Printf("[dry-run] merge Claude OTLP env (OTEL_EXPORTER_OTLP_ENDPOINT=%s) in %s\n", otlpBase, path)
		return nil
	}

	envMap["OTEL_EXPORTER_OTLP_ENDPOINT"] = otlpBase
	envMap["OTEL_EXPORTER_OTLP_PROTOCOL"] = "http/protobuf"
	envMap["CLAUDE_CODE_ENABLE_TELEMETRY"] = "1"

	out, err := jsoncodec.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	if err := writeFileAtomic(path, out, 0o644); err != nil {
		return err
	}
	fmt.Printf("  updated %s (Claude OTLP env -> %s)\n", path, otlpBase)
	return nil
}

// validateCodexTOML performs strict structural validation of a Codex config.toml
// so malformed files fail closed without modification.
func validateCodexTOML(raw string) error {
	lines := strings.Split(raw, "\n")
	bracketDepth := 0
	braceDepth := 0
	for i, line := range lines {
		lineNo := i + 1
		clean, err := stripTOMLCommentAndCheckQuotes(line)
		if err != nil {
			return fmt.Errorf("line %d: %w", lineNo, err)
		}
		trimmed := strings.TrimSpace(clean)
		if trimmed == "" {
			continue
		}
		if bracketDepth == 0 && braceDepth == 0 {
			if strings.HasPrefix(trimmed, "[") {
				if strings.HasPrefix(trimmed, "[[") {
					if !strings.HasSuffix(trimmed, "]]") || strings.TrimSpace(trimmed[2:len(trimmed)-2]) == "" {
						return fmt.Errorf("line %d: malformed TOML array table header %q", lineNo, trimmed)
					}
					continue
				}
				if !strings.HasSuffix(trimmed, "]") || strings.TrimSpace(trimmed[1:len(trimmed)-1]) == "" {
					return fmt.Errorf("line %d: malformed TOML table header %q", lineNo, trimmed)
				}
				continue
			}
			eqIdx := strings.IndexByte(trimmed, '=')
			if eqIdx <= 0 {
				return fmt.Errorf("line %d: expected key = value assignment, got %q", lineNo, trimmed)
			}
			key := strings.TrimSpace(trimmed[:eqIdx])
			val := strings.TrimSpace(trimmed[eqIdx+1:])
			if key == "" || val == "" {
				return fmt.Errorf("line %d: incomplete TOML assignment %q", lineNo, trimmed)
			}
			bd, brd, dErr := updateTOMLDelimiterDepth(val, 0, 0)
			if dErr != nil {
				return fmt.Errorf("line %d: %w", lineNo, dErr)
			}
			bracketDepth = bd
			braceDepth = brd
			continue
		}
		bd, brd, dErr := updateTOMLDelimiterDepth(trimmed, bracketDepth, braceDepth)
		if dErr != nil {
			return fmt.Errorf("line %d: %w", lineNo, dErr)
		}
		bracketDepth = bd
		braceDepth = brd
	}
	if bracketDepth != 0 || braceDepth != 0 {
		return fmt.Errorf("unclosed TOML delimiter (brackets=%d braces=%d)", bracketDepth, braceDepth)
	}
	return nil
}

func stripTOMLCommentAndCheckQuotes(line string) (string, error) {
	inDouble := false
	inSingle := false
	escaped := false
	for i := 0; i < len(line); i++ {
		c := line[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\'' {
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '#':
			return line[:i], nil
		}
	}
	if inDouble || inSingle {
		return "", fmt.Errorf("unclosed string literal")
	}
	return line, nil
}

func updateTOMLDelimiterDepth(s string, bracketDepth, braceDepth int) (int, int, error) {
	inDouble := false
	inSingle := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\'' {
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '[':
			bracketDepth++
		case ']':
			bracketDepth--
			if bracketDepth < 0 {
				return 0, 0, fmt.Errorf("unexpected ']'")
			}
		case '{':
			braceDepth++
		case '}':
			braceDepth--
			if braceDepth < 0 {
				return 0, 0, fmt.Errorf("unexpected '}'")
			}
		}
	}
	return bracketDepth, braceDepth, nil
}

func upsertCodexTOMLOTLP(path, otlpBase string, dryRun bool) error {
	existing := ""
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	} else if !os.IsNotExist(err) {
		return err
	}
	if strings.TrimSpace(existing) != "" {
		if err := validateCodexTOML(existing); err != nil {
			return fmt.Errorf("malformed Codex config %s: %w (fix or back up the file before re-running --emit-otlp)", path, err)
		}
	}

	exporterLine := fmt.Sprintf("exporter = { otlp-http = { endpoint = %q, protocol = \"json\" } }", otlpBase+"/v1/logs")
	traceExporterLine := fmt.Sprintf("trace_exporter = { otlp-http = { endpoint = %q, protocol = \"json\" } }", otlpBase+"/v1/traces")

	if dryRun {
		fmt.Printf("[dry-run] ensure [otel] exporter (/v1/logs) and trace_exporter (/v1/traces) in %s\n", path)
		return nil
	}

	var updated string
	if hasCodexTOMLSection(existing, "[otel]") {
		lines := strings.Split(existing, "\n")
		out := make([]string, 0, len(lines)+2)
		inOtel := false
		wroteKeys := false
		flushOtelKeys := func() {
			if !wroteKeys {
				out = append(out, exporterLine, traceExporterLine)
				wroteKeys = true
			}
		}
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if trimmed == "[otel]" {
				inOtel = true
				out = append(out, line)
				continue
			}
			if inOtel && strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
				flushOtelKeys()
				inOtel = false
				out = append(out, line)
				continue
			}
			if inOtel {
				if eq := strings.IndexByte(trimmed, '='); eq > 0 {
					k := strings.TrimSpace(trimmed[:eq])
					if k == "exporter" || k == "trace_exporter" {
						continue
					}
				}
			}
			out = append(out, line)
		}
		if inOtel {
			flushOtelKeys()
		}
		updated = strings.TrimRight(strings.Join(out, "\n"), "\n") + "\n"
	} else {
		block := "[otel]\n" + exporterLine + "\n" + traceExporterLine + "\n"
		sep := ""
		if strings.TrimSpace(existing) != "" {
			sep = "\n\n"
		}
		updated = strings.TrimRight(existing, "\n") + sep + block
	}

	if updated == existing {
		return nil
	}
	if err := writeFileAtomic(path, []byte(updated), 0o644); err != nil {
		return err
	}
	fmt.Printf("  updated %s ([otel] -> %s/v1/logs & %s/v1/traces)\n", path, otlpBase, otlpBase)
	return nil
}

func hasCodexTOMLSection(raw, header string) bool {
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == header {
			return true
		}
	}
	return false
}
