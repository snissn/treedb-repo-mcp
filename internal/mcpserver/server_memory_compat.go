package mcpserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/buger/jsonparser"

	"github.com/snissn/treedb-repo-mcp/internal/coord"
	"github.com/snissn/treedb-repo-mcp/internal/doccodec"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
	"github.com/snissn/treedb-repo-mcp/internal/memory"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

const (
	// MemoryCompatTreeDB is the default native TreeDB memory-serve toolset.
	MemoryCompatTreeDB = "treedb"
	// MemoryCompatServerMemory exposes the 9 standard @modelcontextprotocol/server-memory tools.
	MemoryCompatServerMemory = "server-memory"

	serverMemoryNamespace = "server_memory"
)

// NormalizeMemoryCompat validates and normalizes a memory-serve --compat mode.
// Accepts "", "treedb" (default), and "server-memory".
func NormalizeMemoryCompat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", MemoryCompatTreeDB:
		return MemoryCompatTreeDB, nil
	case MemoryCompatServerMemory:
		return MemoryCompatServerMemory, nil
	default:
		return "", fmt.Errorf("invalid memory-serve --compat mode %q (want \"treedb\" or \"server-memory\")", raw)
	}
}

// SetMemoryCompat configures the compatibility mode on a memory-only Server.
// Returns an error if compat is invalid or if server-memory compat is requested
// on a non-memory-only server.
func (s *Server) SetMemoryCompat(compat string) error {
	norm, err := NormalizeMemoryCompat(compat)
	if err != nil {
		return err
	}
	if s == nil {
		return nil
	}
	if norm == MemoryCompatServerMemory && !s.memoryOnly {
		return errors.New("server-memory compat mode is only supported on memory-serve servers")
	}
	s.memoryCompat = norm
	return nil
}

// NewServerMemoryCompat creates a standalone memory-only MCP server exposing the
// 9 standard @modelcontextprotocol/server-memory tools backed by TreeDB's
// agent_memories and memory_edges collections.
func NewServerMemoryCompat(st *store.Store, svc *memory.Service) *Server {
	return NewServerMemoryCompatWithCoord(st, svc, nil)
}

// NewServerMemoryCompatWithCoord creates a server-memory compatible MCP server
// with an optional coordination service.
func NewServerMemoryCompatWithCoord(st *store.Store, svc *memory.Service, coordSvc *coord.Service) *Server {
	srv := NewMemoryOnlyWithCoord(st, svc, coordSvc)
	srv.memoryCompat = MemoryCompatServerMemory
	return srv
}

func (s *Server) isServerMemoryCompat() bool {
	return s != nil && s.memoryOnly && s.memoryCompat == MemoryCompatServerMemory
}

type serverMemoryEntity struct {
	Name         string   `json:"name"`
	EntityType   string   `json:"entityType"`
	Observations []string `json:"observations"`
}

type serverMemoryRelation struct {
	From         string `json:"from"`
	To           string `json:"to"`
	RelationType string `json:"relationType"`
}

type serverMemoryGraph struct {
	Entities  []serverMemoryEntity   `json:"entities"`
	Relations []serverMemoryRelation `json:"relations"`
}

type serverMemoryObservationAddition struct {
	EntityName string   `json:"entityName"`
	Contents   []string `json:"contents"`
}

type serverMemoryObservationAddedResult struct {
	EntityName        string   `json:"entityName"`
	AddedObservations []string `json:"addedObservations"`
}

type serverMemoryObservationDeletion struct {
	EntityName   string   `json:"entityName"`
	Observations []string `json:"observations"`
}

func serverMemoryEntityID(name string) string {
	sum := sha256.Sum256([]byte("ent\x00" + name))
	return "sm_ent_" + hex.EncodeToString(sum[:12])
}

func serverMemoryRelationID(from, relType, to string) string {
	sum := sha256.Sum256([]byte("rel\x00" + from + "\x00" + relType + "\x00" + to))
	return "sm_rel_" + hex.EncodeToString(sum[:12])
}

func dedupeStringsPreserveOrder(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func serverMemoryCompatToolDefinitions() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "create_entities",
			Description: "Create multiple new entities in the knowledge graph",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entities": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"name":       map[string]any{"type": "string", "description": "The name of the entity"},
								"entityType": map[string]any{"type": "string", "description": "The type of the entity"},
								"observations": map[string]any{
									"type":        "array",
									"items":       map[string]any{"type": "string"},
									"description": "An array of observation contents associated with the entity",
								},
							},
							"required": []string{"name", "entityType", "observations"},
						},
					},
				},
				"required": []string{"entities"},
			},
		},
		{
			Name:        "create_relations",
			Description: "Create multiple new relations between entities in the knowledge graph. Relations should be in active voice",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"relations": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"from":         map[string]any{"type": "string", "description": "The name of the entity where the relation starts"},
								"to":           map[string]any{"type": "string", "description": "The name of the entity where the relation ends"},
								"relationType": map[string]any{"type": "string", "description": "The type of the relation"},
							},
							"required": []string{"from", "to", "relationType"},
						},
					},
				},
				"required": []string{"relations"},
			},
		},
		{
			Name:        "add_observations",
			Description: "Add new observations to existing entities in the knowledge graph",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"observations": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"entityName": map[string]any{"type": "string", "description": "The name of the entity to add the observations to"},
								"contents": map[string]any{
									"type":        "array",
									"items":       map[string]any{"type": "string"},
									"description": "An array of observation contents to add",
								},
							},
							"required": []string{"entityName", "contents"},
						},
					},
				},
				"required": []string{"observations"},
			},
		},
		{
			Name:        "delete_entities",
			Description: "Delete multiple entities and their associated relations from the knowledge graph",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"entityNames": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "string"},
						"description": "An array of entity names to delete",
					},
				},
				"required": []string{"entityNames"},
			},
		},
		{
			Name:        "delete_observations",
			Description: "Delete specific observations from entities in the knowledge graph",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"deletions": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"entityName": map[string]any{"type": "string", "description": "The name of the entity containing the observations"},
								"observations": map[string]any{
									"type":        "array",
									"items":       map[string]any{"type": "string"},
									"description": "An array of observations to delete",
								},
							},
							"required": []string{"entityName", "observations"},
						},
					},
				},
				"required": []string{"deletions"},
			},
		},
		{
			Name:        "delete_relations",
			Description: "Delete multiple relations from the knowledge graph",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"relations": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"from":         map[string]any{"type": "string", "description": "The name of the entity where the relation starts"},
								"to":           map[string]any{"type": "string", "description": "The name of the entity where the relation ends"},
								"relationType": map[string]any{"type": "string", "description": "The type of the relation"},
							},
							"required": []string{"from", "to", "relationType"},
						},
					},
				},
				"required": []string{"relations"},
			},
		},
		{
			Name:        "read_graph",
			Description: "Read the entire knowledge graph",
			InputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			Name:        "search_nodes",
			Description: "Search for nodes in the knowledge graph based on a query",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query": map[string]any{
						"type":        "string",
						"description": "The search query to match against entity names, types, and observation content",
					},
				},
				"required": []string{"query"},
			},
		},
		{
			Name:        "open_nodes",
			Description: "Open specific nodes in the knowledge graph by their names",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"names": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "string"},
						"description": "An array of entity names to retrieve",
					},
				},
				"required": []string{"names"},
			},
		},
	}
}

func textToolResult(msg string) toolCallResult {
	return toolCallResult{
		Content: []toolContent{{Type: "text", Text: msg}},
	}
}

func (s *Server) dispatchServerMemoryCompatTool(ctx context.Context, name string, args jsoncodec.RawMessage) toolCallResult {
	if s.store == nil || s.store.AgentMemories == nil || s.store.MemoryEdges == nil {
		return errToolResult("memory store is unavailable")
	}
	switch name {
	case "create_entities":
		return s.handleSMCreateEntities(ctx, args)
	case "create_relations":
		return s.handleSMCreateRelations(ctx, args)
	case "add_observations":
		return s.handleSMAddObservations(ctx, args)
	case "delete_entities":
		return s.handleSMDeleteEntities(ctx, args)
	case "delete_observations":
		return s.handleSMDeleteObservations(ctx, args)
	case "delete_relations":
		return s.handleSMDeleteRelations(ctx, args)
	case "read_graph":
		return s.handleSMReadGraph()
	case "search_nodes":
		return s.handleSMSearchNodes(args)
	case "open_nodes":
		return s.handleSMOpenNodes(args)
	default:
		return errToolResult(fmt.Sprintf("tool %q is unavailable in memory-serve --compat=server-memory mode", name))
	}
}

func (s *Server) handleSMCreateEntities(ctx context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("create_entities is unavailable in read-only mode")
	}
	entities, err := decodeSMCreateEntitiesArgs(args)
	if err != nil {
		return errToolResult("invalid create_entities arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	nowUnix := time.Now().UTC().Unix()
	created := make([]serverMemoryEntity, 0, len(entities))
	ids := make([][]byte, 0, len(entities))
	docs := make([][]byte, 0, len(entities))
	var embedTexts [][]byte
	hasVectors := s.store.HasMemoryVectors()
	if hasVectors {
		embedTexts = make([][]byte, 0, len(entities))
	}
	seen := make(map[string]struct{}, len(entities))

	for _, ent := range entities {
		if ent.Name == "" {
			continue
		}
		if _, dup := seen[ent.Name]; dup {
			continue
		}
		seen[ent.Name] = struct{}{}

		id := serverMemoryEntityID(ent.Name)
		if existing, found, err := s.loadSMEntityByIDLocked(id); err != nil {
			return errToolResult("read entity: " + err.Error())
		} else if found && existing.Name == ent.Name {
			// Match @modelcontextprotocol/server-memory: ignore existing entity names.
			continue
		}

		ent.Observations = dedupeStringsPreserveOrder(ent.Observations)
		raw, err := encodeSMEntityRecord(id, ent, 1, nowUnix, nowUnix)
		if err != nil {
			return errToolResult("create entity: " + err.Error())
		}
		ids = append(ids, []byte(id))
		docs = append(docs, raw)
		if hasVectors {
			embedText := ent.Name + " " + ent.EntityType + "\n" + strings.Join(ent.Observations, "\n")
			embedTexts = append(embedTexts, []byte(embedText))
		}
		created = append(created, ent)
	}

	if len(created) > 0 {
		if !hasVectors {
			if _, err := doccodec.InsertBatchJSON(s.store.AgentMemories, ids, docs); err != nil {
				s.smIndex = nil
				return errToolResult("insert entities: " + err.Error())
			}
		} else {
			vecs, err := s.store.EmbedTexts(ctx, embedTexts)
			if err != nil {
				return errToolResult("embed entities: " + err.Error())
			}
			if err := s.store.InsertBatchWithVectors(s.store.AgentMemories, ids, docs, vecs); err != nil {
				s.smIndex = nil
				return errToolResult("insert vector entities: " + err.Error())
			}
			if err := s.store.RebuildVectorIndexesContext(ctx, s.store.AgentMemories); err != nil {
				s.smIndex = nil
				return errToolResult("rebuild vector index: " + err.Error())
			}
		}
		if err := s.flushSMWritesLocked(); err != nil {
			s.smIndex = nil
			return errToolResult("flush writes: " + err.Error())
		}
		if s.smIndex != nil {
			for _, ent := range created {
				s.smIndex.upsert(ent)
			}
		}
	}
	return jsonToolResult(created)
}

func (s *Server) handleSMCreateRelations(_ context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("create_relations is unavailable in read-only mode")
	}
	relations, err := decodeSMRelationsArgs(args)
	if err != nil {
		return errToolResult("invalid create_relations arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	nowUnix := time.Now().UTC().Unix()
	created := make([]serverMemoryRelation, 0, len(relations))
	ids := make([][]byte, 0, len(relations))
	docs := make([][]byte, 0, len(relations))
	seen := make(map[string]struct{}, len(relations))

	for _, rel := range relations {
		if rel.From == "" || rel.To == "" || rel.RelationType == "" {
			continue
		}
		if err := memory.ScanSecrets(rel.From, rel.To, rel.RelationType); err != nil {
			return errToolResult(err.Error())
		}
		id := serverMemoryRelationID(rel.From, rel.RelationType, rel.To)
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}

		if raw, err := doccodec.GetJSON(s.store.MemoryEdges, []byte(id)); err == nil && len(raw) > 0 {
			var prev memory.EdgeRecord
			if memory.DecodeEdgeRecord(raw, &prev) == nil && prev.Active {
				// Duplicate relation: ignore.
				continue
			}
			_ = s.store.MemoryEdges.Delete([]byte(id))
		}

		rec := memory.EdgeRecord{
			ID:         id,
			SrcEntity:  strings.ToLower(strings.TrimSpace(rel.From)),
			SrcLabel:   rel.From,
			Relation:   rel.RelationType,
			DstEntity:  strings.ToLower(strings.TrimSpace(rel.To)),
			DstLabel:   rel.To,
			Namespace:  serverMemoryNamespace,
			Confidence: 1.0,
			Active:     true,
			CreatedAt:  nowUnix,
			UpdatedAt:  nowUnix,
		}
		doc, err := jsoncodec.Marshal(rec)
		if err != nil {
			return errToolResult("encode relation: " + err.Error())
		}
		ids = append(ids, []byte(id))
		docs = append(docs, doc)
		created = append(created, rel)
	}

	if len(ids) > 0 {
		if _, err := doccodec.InsertBatchJSON(s.store.MemoryEdges, ids, docs); err != nil {
			return errToolResult("insert relations: " + err.Error())
		}
		if err := s.flushSMWritesLocked(); err != nil {
			return errToolResult("flush writes: " + err.Error())
		}
	}
	return jsonToolResult(created)
}

func (s *Server) handleSMAddObservations(ctx context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("add_observations is unavailable in read-only mode")
	}
	additions, err := decodeSMAddObservationsArgs(args)
	if err != nil {
		return errToolResult("invalid add_observations arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	nowUnix := time.Now().UTC().Unix()
	results := make([]serverMemoryObservationAddedResult, 0, len(additions))
	modified := false
	vectorsTouched := false

	// Validate all referenced entities exist before mutating (atomic semantics).
	type loadedEntity struct {
		id  string
		rec memory.MemoryRecord
		ent serverMemoryEntity
	}
	loaded := make(map[string]*loadedEntity, len(additions))
	for _, add := range additions {
		if _, ok := loaded[add.EntityName]; ok {
			continue
		}
		id := serverMemoryEntityID(add.EntityName)
		rec, ent, found, err := s.loadSMEntityRecordByIDLocked(id)
		if err != nil {
			return errToolResult("read entity: " + err.Error())
		}
		if !found || ent.Name != add.EntityName {
			return errToolResult(fmt.Sprintf("Entity with name %s not found", add.EntityName))
		}
		loaded[add.EntityName] = &loadedEntity{id: id, rec: rec, ent: ent}
	}

	dirty := make(map[string]struct{}, len(loaded))
	for _, add := range additions {
		le := loaded[add.EntityName]
		existingSet := make(map[string]struct{}, len(le.ent.Observations))
		for _, obs := range le.ent.Observations {
			existingSet[obs] = struct{}{}
		}
		added := make([]string, 0, len(add.Contents))
		for _, content := range add.Contents {
			if _, ok := existingSet[content]; ok {
				continue
			}
			existingSet[content] = struct{}{}
			le.ent.Observations = append(le.ent.Observations, content)
			added = append(added, content)
		}
		if len(added) > 0 {
			dirty[add.EntityName] = struct{}{}
		}
		results = append(results, serverMemoryObservationAddedResult{
			EntityName:        add.EntityName,
			AddedObservations: added,
		})
	}

	for name := range dirty {
		le := loaded[name]
		createdAt := le.rec.CreatedAt
		if createdAt <= 0 {
			createdAt = nowUnix
		}
		version := le.rec.Version + 1
		if version < 1 {
			version = 1
		}
		if err := s.persistSMEntityLocked(ctx, le.id, le.ent, version, createdAt, nowUnix, true); err != nil {
			s.smIndex = nil
			return errToolResult("update entity observations: " + err.Error())
		}
		modified = true
		if s.store.HasMemoryVectors() {
			vectorsTouched = true
		}
	}

	if modified {
		if vectorsTouched {
			if err := s.store.RebuildVectorIndexesContext(ctx, s.store.AgentMemories); err != nil {
				s.smIndex = nil
				return errToolResult("rebuild vector index: " + err.Error())
			}
		}
		if err := s.flushSMWritesLocked(); err != nil {
			s.smIndex = nil
			return errToolResult("flush writes: " + err.Error())
		}
		if s.smIndex != nil {
			for name := range dirty {
				s.smIndex.upsert(loaded[name].ent)
			}
		}
	}
	return jsonToolResult(results)
}

func (s *Server) handleSMDeleteEntities(ctx context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("delete_entities is unavailable in read-only mode")
	}
	names, err := decodeSMStringArrayArg(args, "entityNames")
	if err != nil {
		return errToolResult("invalid delete_entities arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	if len(names) == 0 {
		return textToolResult("Entities deleted successfully")
	}
	nameSet := make(map[string]struct{}, len(names))
	deletedEntities := false
	for _, n := range names {
		if n == "" {
			continue
		}
		nameSet[n] = struct{}{}
		id := serverMemoryEntityID(n)
		if _, found, err := s.loadSMEntityByIDLocked(id); err == nil && found {
			if err := s.store.AgentMemories.Delete([]byte(id)); err != nil {
				s.smIndex = nil
				return errToolResult("delete entity: " + err.Error())
			}
			deletedEntities = true
		}
	}

	// Cascade-delete any relations referencing deleted entities.
	deletedEdges := false
	edgeIDs, err := s.store.MemoryEdges.FindByIndexValue("namespace", serverMemoryNamespace)
	if err == nil && len(edgeIDs) > 0 {
		reader, rErr := doccodec.NewReader(s.store.MemoryEdges)
		if rErr != nil {
			return errToolResult("read relations: " + rErr.Error())
		}
		var rawBuf []byte
		for _, eid := range edgeIDs {
			raw, nextBuf, found, gErr := reader.GetIntoJSON(eid, rawBuf)
			rawBuf = nextBuf
			if gErr != nil || !found || len(raw) == 0 {
				continue
			}
			var rec memory.EdgeRecord
			if memory.DecodeEdgeRecord(raw, &rec) != nil {
				continue
			}
			_, fromDel := nameSet[rec.SrcLabel]
			_, toDel := nameSet[rec.DstLabel]
			if fromDel || toDel {
				if err := s.store.MemoryEdges.Delete(eid); err != nil {
					return errToolResult("delete relation: " + err.Error())
				}
				deletedEdges = true
			}
		}
	}

	if deletedEntities && s.store.HasMemoryVectors() {
		if err := s.store.RebuildVectorIndexesContext(ctx, s.store.AgentMemories); err != nil {
			s.smIndex = nil
			return errToolResult("rebuild vector index: " + err.Error())
		}
	}
	if deletedEntities || deletedEdges {
		if err := s.flushSMWritesLocked(); err != nil {
			s.smIndex = nil
			return errToolResult("flush writes: " + err.Error())
		}
		if deletedEntities && s.smIndex != nil {
			for n := range nameSet {
				s.smIndex.remove(n)
			}
		}
	}
	return textToolResult("Entities deleted successfully")
}

func (s *Server) handleSMDeleteObservations(ctx context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("delete_observations is unavailable in read-only mode")
	}
	deletions, err := decodeSMDeleteObservationsArgs(args)
	if err != nil {
		return errToolResult("invalid delete_observations arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	nowUnix := time.Now().UTC().Unix()
	modified := false
	vectorsTouched := false

	for _, del := range deletions {
		if del.EntityName == "" || len(del.Observations) == 0 {
			continue
		}
		id := serverMemoryEntityID(del.EntityName)
		rec, ent, found, err := s.loadSMEntityRecordByIDLocked(id)
		if err != nil {
			return errToolResult("read entity: " + err.Error())
		}
		if !found || ent.Name != del.EntityName {
			continue
		}
		removeSet := make(map[string]struct{}, len(del.Observations))
		for _, o := range del.Observations {
			removeSet[o] = struct{}{}
		}
		filtered := make([]string, 0, len(ent.Observations))
		removedAny := false
		for _, o := range ent.Observations {
			if _, drop := removeSet[o]; drop {
				removedAny = true
				continue
			}
			filtered = append(filtered, o)
		}
		if !removedAny {
			continue
		}
		ent.Observations = filtered
		createdAt := rec.CreatedAt
		if createdAt <= 0 {
			createdAt = nowUnix
		}
		version := rec.Version + 1
		if version < 1 {
			version = 1
		}
		if err := s.persistSMEntityLocked(ctx, id, ent, version, createdAt, nowUnix, true); err != nil {
			s.smIndex = nil
			return errToolResult("update entity: " + err.Error())
		}
		if s.smIndex != nil {
			s.smIndex.upsert(ent)
		}
		modified = true
		if s.store.HasMemoryVectors() {
			vectorsTouched = true
		}
	}

	if modified {
		if vectorsTouched {
			if err := s.store.RebuildVectorIndexesContext(ctx, s.store.AgentMemories); err != nil {
				return errToolResult("rebuild vector index: " + err.Error())
			}
		}
		if err := s.flushSMWritesLocked(); err != nil {
			s.smIndex = nil
			return errToolResult("flush writes: " + err.Error())
		}
	}
	return textToolResult("Observations deleted successfully")
}

func (s *Server) handleSMDeleteRelations(_ context.Context, args jsoncodec.RawMessage) toolCallResult {
	if s.store.ReadOnly() {
		return errToolResult("delete_relations is unavailable in read-only mode")
	}
	relations, err := decodeSMRelationsArgs(args)
	if err != nil {
		return errToolResult("invalid delete_relations arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	deleted := false
	for _, rel := range relations {
		if rel.From == "" || rel.To == "" || rel.RelationType == "" {
			continue
		}
		id := serverMemoryRelationID(rel.From, rel.RelationType, rel.To)
		if raw, err := doccodec.GetJSON(s.store.MemoryEdges, []byte(id)); err == nil && len(raw) > 0 {
			if err := s.store.MemoryEdges.Delete([]byte(id)); err != nil {
				return errToolResult("delete relation: " + err.Error())
			}
			deleted = true
		}
	}
	if deleted {
		if err := s.flushSMWritesLocked(); err != nil {
			return errToolResult("flush writes: " + err.Error())
		}
	}
	return textToolResult("Relations deleted successfully")
}

func (s *Server) handleSMReadGraph() toolCallResult {
	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	graph, err := s.loadFullSMGraphLocked()
	if err != nil {
		return errToolResult("read graph: " + err.Error())
	}
	return jsonToolResult(graph)
}

func (s *Server) handleSMSearchNodes(args jsoncodec.RawMessage) toolCallResult {
	query, err := decodeSMStringArg(args, "query")
	if err != nil {
		return errToolResult("invalid search_nodes arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	q := strings.ToLower(query)
	var matchedEntities []serverMemoryEntity
	matchedNames := make(map[string]struct{})

	if !s.store.ReadOnly() {
		idx, err := s.ensureSMSearchIndexLocked()
		if err != nil {
			return errToolResult("search nodes: " + err.Error())
		}
		matchedEntities = idx.search(q)
		for _, ent := range matchedEntities {
			matchedNames[ent.Name] = struct{}{}
		}
	} else {
		allEntities, err := s.loadAllSMEntitiesLocked()
		if err != nil {
			return errToolResult("search nodes: " + err.Error())
		}
		matchedEntities = make([]serverMemoryEntity, 0)
		for _, ent := range allEntities {
			if smEntityMatchesQuery(ent, q) {
				matchedEntities = append(matchedEntities, ent)
				matchedNames[ent.Name] = struct{}{}
			}
		}
	}

	matchedRelations, err := s.loadSMRelationsBetweenLocked(matchedNames)
	if err != nil {
		return errToolResult("load relations: " + err.Error())
	}
	return jsonToolResult(serverMemoryGraph{
		Entities:  matchedEntities,
		Relations: matchedRelations,
	})
}

func (s *Server) handleSMOpenNodes(args jsoncodec.RawMessage) toolCallResult {
	names, err := decodeSMStringArrayArg(args, "names")
	if err != nil {
		return errToolResult("invalid open_nodes arguments: " + err.Error())
	}

	s.compatMu.Lock()
	defer s.compatMu.Unlock()

	want := make(map[string]struct{}, len(names))
	for _, n := range names {
		want[n] = struct{}{}
	}
	matchedEntities := make([]serverMemoryEntity, 0, len(want))
	matchedNames := make(map[string]struct{}, len(want))
	for n := range want {
		ent, found, err := s.loadSMEntityByIDLocked(serverMemoryEntityID(n))
		if err != nil {
			return errToolResult("open node: " + err.Error())
		}
		if found && ent.Name == n {
			matchedEntities = append(matchedEntities, ent)
			matchedNames[ent.Name] = struct{}{}
		}
	}
	sort.Slice(matchedEntities, func(i, j int) bool {
		return matchedEntities[i].Name < matchedEntities[j].Name
	})

	matchedRelations, err := s.loadSMRelationsBetweenLocked(matchedNames)
	if err != nil {
		return errToolResult("load relations: " + err.Error())
	}
	return jsonToolResult(serverMemoryGraph{
		Entities:  matchedEntities,
		Relations: matchedRelations,
	})
}

// smSearchIndex maintains an in-memory lowercase UTF-8 byte-trigram inverted
// index over server-memory entities for exact, non-truncating, sub-millisecond
// case-insensitive substring search. All access is serialized under s.compatMu.
type smSearchIndex struct {
	entities map[string]serverMemoryEntity
	trigrams map[[3]byte]map[string]struct{}
	entGrams map[string][][3]byte
}

func newSMSearchIndex(capHint int) *smSearchIndex {
	return &smSearchIndex{
		entities: make(map[string]serverMemoryEntity, capHint),
		trigrams: make(map[[3]byte]map[string]struct{}, capHint*4),
		entGrams: make(map[string][][3]byte, capHint),
	}
}

func cloneSMEntity(ent serverMemoryEntity) serverMemoryEntity {
	obs := make([]string, len(ent.Observations))
	copy(obs, ent.Observations)
	ent.Observations = obs
	return ent
}

func extractSMEntityTrigrams(ent serverMemoryEntity) [][3]byte {
	seen := make(map[[3]byte]struct{}, 32)
	addField := func(s string) {
		low := strings.ToLower(s)
		for i := 0; i+3 <= len(low); i++ {
			g := [3]byte{low[i], low[i+1], low[i+2]}
			seen[g] = struct{}{}
		}
	}
	addField(ent.Name)
	addField(ent.EntityType)
	for _, obs := range ent.Observations {
		addField(obs)
	}
	out := make([][3]byte, 0, len(seen))
	for g := range seen {
		out = append(out, g)
	}
	return out
}

func (idx *smSearchIndex) remove(name string) {
	if oldGrams, ok := idx.entGrams[name]; ok {
		for _, g := range oldGrams {
			if post := idx.trigrams[g]; post != nil {
				delete(post, name)
				if len(post) == 0 {
					delete(idx.trigrams, g)
				}
			}
		}
		delete(idx.entGrams, name)
	}
	delete(idx.entities, name)
}

func (idx *smSearchIndex) upsert(ent serverMemoryEntity) {
	idx.remove(ent.Name)
	cp := cloneSMEntity(ent)
	idx.entities[cp.Name] = cp
	grams := extractSMEntityTrigrams(cp)
	idx.entGrams[cp.Name] = grams
	for _, g := range grams {
		post := idx.trigrams[g]
		if post == nil {
			post = make(map[string]struct{}, 4)
			idx.trigrams[g] = post
		}
		post[cp.Name] = struct{}{}
	}
}

func (idx *smSearchIndex) search(lowerQuery string) []serverMemoryEntity {
	out := make([]serverMemoryEntity, 0)
	if len(lowerQuery) < 3 {
		for _, ent := range idx.entities {
			if smEntityMatchesQuery(ent, lowerQuery) {
				out = append(out, cloneSMEntity(ent))
			}
		}
		sort.Slice(out, func(i, j int) bool {
			return out[i].Name < out[j].Name
		})
		return out
	}

	// Extract unique query trigrams and start from the smallest posting list.
	seen := make(map[[3]byte]struct{}, len(lowerQuery))
	var lists []map[string]struct{}
	for i := 0; i+3 <= len(lowerQuery); i++ {
		g := [3]byte{lowerQuery[i], lowerQuery[i+1], lowerQuery[i+2]}
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		post := idx.trigrams[g]
		if len(post) == 0 {
			return out
		}
		lists = append(lists, post)
	}
	if len(lists) == 0 {
		return out
	}
	sort.Slice(lists, func(i, j int) bool {
		return len(lists[i]) < len(lists[j])
	})

	smallest := lists[0]
	rest := lists[1:]
	for name := range smallest {
		ok := true
		for _, post := range rest {
			if _, exists := post[name]; !exists {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		ent := idx.entities[name]
		if smEntityMatchesQuery(ent, lowerQuery) {
			out = append(out, cloneSMEntity(ent))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func (s *Server) ensureSMSearchIndexLocked() (*smSearchIndex, error) {
	if s.smIndex != nil {
		return s.smIndex, nil
	}
	allEntities, err := s.loadAllSMEntitiesLocked()
	if err != nil {
		return nil, err
	}
	idx := newSMSearchIndex(len(allEntities))
	for _, ent := range allEntities {
		idx.upsert(ent)
	}
	s.smIndex = idx
	return idx, nil
}

func smEntityMatchesQuery(ent serverMemoryEntity, lowerQuery string) bool {
	if lowerQuery == "" {
		return true
	}
	if strings.Contains(strings.ToLower(ent.Name), lowerQuery) ||
		strings.Contains(strings.ToLower(ent.EntityType), lowerQuery) {
		return true
	}
	for _, obs := range ent.Observations {
		if strings.Contains(strings.ToLower(obs), lowerQuery) {
			return true
		}
	}
	return false
}

func (s *Server) flushSMWritesLocked() error {
	if s.store.ReadOnly() {
		return nil
	}
	return s.store.SyncDurable()
}

func (s *Server) loadAllSMEntitiesLocked() ([]serverMemoryEntity, error) {
	entities := make([]serverMemoryEntity, 0)
	ids, err := s.store.AgentMemories.FindByIndexValue("namespace", serverMemoryNamespace)
	if err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		reader, err := doccodec.NewReader(s.store.AgentMemories)
		if err != nil {
			return nil, err
		}
		var rawBuf []byte
		for _, id := range ids {
			raw, nextBuf, found, err := reader.GetIntoJSON(id, rawBuf)
			rawBuf = nextBuf
			if err != nil || !found || len(raw) == 0 {
				continue
			}
			var rec memory.MemoryRecord
			if memory.DecodeMemoryRecord(raw, &rec) != nil || !rec.Active {
				continue
			}
			ent, ok := decodeSMEntityPayload(rec)
			if !ok {
				continue
			}
			entities = append(entities, ent)
		}
	}
	sort.Slice(entities, func(i, j int) bool {
		return entities[i].Name < entities[j].Name
	})
	return entities, nil
}

func (s *Server) loadSMRelationsBetweenLocked(allowed map[string]struct{}) ([]serverMemoryRelation, error) {
	relations := make([]serverMemoryRelation, 0)
	if len(allowed) == 0 {
		return relations, nil
	}
	srcKeys := make(map[string]struct{}, len(allowed))
	for name := range allowed {
		srcKeys[strings.ToLower(strings.TrimSpace(name))] = struct{}{}
	}
	reader, err := doccodec.NewReader(s.store.MemoryEdges)
	if err != nil {
		return nil, err
	}
	var rawBuf []byte
	seenEdges := make(map[string]struct{})
	for srcKey := range srcKeys {
		edgeIDs, err := s.store.MemoryEdges.FindByIndexValue("src_entity", srcKey)
		if err != nil {
			return nil, err
		}
		for _, eid := range edgeIDs {
			eidStr := string(eid)
			if _, dup := seenEdges[eidStr]; dup {
				continue
			}
			seenEdges[eidStr] = struct{}{}
			raw, nextBuf, found, err := reader.GetIntoJSON(eid, rawBuf)
			rawBuf = nextBuf
			if err != nil || !found || len(raw) == 0 {
				continue
			}
			var rec memory.EdgeRecord
			if memory.DecodeEdgeRecord(raw, &rec) != nil || !rec.Active || rec.Namespace != serverMemoryNamespace {
				continue
			}
			if _, okFrom := allowed[rec.SrcLabel]; !okFrom {
				continue
			}
			if _, okTo := allowed[rec.DstLabel]; !okTo {
				continue
			}
			relations = append(relations, serverMemoryRelation{
				From:         rec.SrcLabel,
				To:           rec.DstLabel,
				RelationType: rec.Relation,
			})
		}
	}
	sort.Slice(relations, func(i, j int) bool {
		if relations[i].From != relations[j].From {
			return relations[i].From < relations[j].From
		}
		if relations[i].RelationType != relations[j].RelationType {
			return relations[i].RelationType < relations[j].RelationType
		}
		return relations[i].To < relations[j].To
	})
	return relations, nil
}

func (s *Server) loadFullSMGraphLocked() (serverMemoryGraph, error) {
	entities, err := s.loadAllSMEntitiesLocked()
	if err != nil {
		return serverMemoryGraph{}, err
	}
	relations, err := s.loadAllSMRelationsLocked()
	if err != nil {
		return serverMemoryGraph{}, err
	}
	return serverMemoryGraph{
		Entities:  entities,
		Relations: relations,
	}, nil
}

func (s *Server) loadAllSMRelationsLocked() ([]serverMemoryRelation, error) {
	relations := make([]serverMemoryRelation, 0)
	edgeIDs, err := s.store.MemoryEdges.FindByIndexValue("namespace", serverMemoryNamespace)
	if err != nil {
		return nil, err
	}
	if len(edgeIDs) > 0 {
		reader, err := doccodec.NewReader(s.store.MemoryEdges)
		if err != nil {
			return nil, err
		}
		var rawBuf []byte
		for _, eid := range edgeIDs {
			raw, nextBuf, found, err := reader.GetIntoJSON(eid, rawBuf)
			rawBuf = nextBuf
			if err != nil || !found || len(raw) == 0 {
				continue
			}
			var rec memory.EdgeRecord
			if memory.DecodeEdgeRecord(raw, &rec) != nil || !rec.Active {
				continue
			}
			relations = append(relations, serverMemoryRelation{
				From:         rec.SrcLabel,
				To:           rec.DstLabel,
				RelationType: rec.Relation,
			})
		}
	}
	sort.Slice(relations, func(i, j int) bool {
		if relations[i].From != relations[j].From {
			return relations[i].From < relations[j].From
		}
		if relations[i].RelationType != relations[j].RelationType {
			return relations[i].RelationType < relations[j].RelationType
		}
		return relations[i].To < relations[j].To
	})
	return relations, nil
}

func (s *Server) loadSMEntityByIDLocked(id string) (serverMemoryEntity, bool, error) {
	_, ent, found, err := s.loadSMEntityRecordByIDLocked(id)
	return ent, found, err
}

func (s *Server) loadSMEntityRecordByIDLocked(id string) (memory.MemoryRecord, serverMemoryEntity, bool, error) {
	raw, err := doccodec.GetJSON(s.store.AgentMemories, []byte(id))
	if err != nil {
		return memory.MemoryRecord{}, serverMemoryEntity{}, false, nil
	}
	if len(raw) == 0 {
		return memory.MemoryRecord{}, serverMemoryEntity{}, false, nil
	}
	var rec memory.MemoryRecord
	if err := memory.DecodeMemoryRecord(raw, &rec); err != nil {
		return memory.MemoryRecord{}, serverMemoryEntity{}, false, err
	}
	if !rec.Active || rec.Namespace != serverMemoryNamespace {
		return memory.MemoryRecord{}, serverMemoryEntity{}, false, nil
	}
	ent, ok := decodeSMEntityPayload(rec)
	if !ok {
		return memory.MemoryRecord{}, serverMemoryEntity{}, false, nil
	}
	return rec, ent, true, nil
}

func encodeSMEntityRecord(id string, ent serverMemoryEntity, version int, createdAt, updatedAt int64) ([]byte, error) {
	if ent.Observations == nil {
		ent.Observations = []string{}
	}
	scanFields := make([]string, 0, 2+len(ent.Observations))
	scanFields = append(scanFields, ent.Name, ent.EntityType)
	scanFields = append(scanFields, ent.Observations...)
	if err := memory.ScanSecrets(scanFields...); err != nil {
		return nil, err
	}
	bodyBytes, err := jsoncodec.Marshal(ent)
	if err != nil {
		return nil, fmt.Errorf("encode entity payload: %w", err)
	}
	tags := []string{}
	if ent.EntityType != "" {
		tags = []string{ent.EntityType}
	}
	rec := memory.MemoryRecord{
		ID:                 id,
		Namespace:          serverMemoryNamespace,
		Kind:               "fact",
		Tier:               "semantic",
		VerificationStatus: "unverified",
		Confidence:         1.0,
		Title:              ent.Name,
		Body:               string(bodyBytes),
		Tags:               tags,
		TagsText:           ent.EntityType,
		Entities:           []string{ent.Name},
		LinkedText:         strings.TrimSpace(ent.Name + " " + ent.EntityType),
		Version:            version,
		Active:             true,
		CreatedAt:          createdAt,
		UpdatedAt:          updatedAt,
	}
	raw, err := jsoncodec.Marshal(&rec)
	if err != nil {
		return nil, fmt.Errorf("encode memory record: %w", err)
	}
	return raw, nil
}

func (s *Server) persistSMEntityLocked(ctx context.Context, id string, ent serverMemoryEntity, version int, createdAt, updatedAt int64, isReplace bool) error {
	raw, err := encodeSMEntityRecord(id, ent, version, createdAt, updatedAt)
	if err != nil {
		return err
	}
	idBytes := []byte(id)
	if !s.store.HasMemoryVectors() {
		if !isReplace {
			if _, err := doccodec.InsertJSON(s.store.AgentMemories, idBytes, raw); err != nil {
				return fmt.Errorf("insert entity: %w", err)
			}
			return nil
		}
		if _, _, err := doccodec.UpdateJSON(s.store.AgentMemories, idBytes, raw); err != nil {
			return fmt.Errorf("update entity: %w", err)
		}
		return nil
	}

	embedText := ent.Name + " " + ent.EntityType + "\n" + strings.Join(ent.Observations, "\n")
	vecs, err := s.store.EmbedTexts(ctx, [][]byte{[]byte(embedText)})
	if err != nil {
		return fmt.Errorf("embed entity: %w", err)
	}
	if isReplace {
		if err := s.store.AgentMemories.Delete(idBytes); err != nil {
			return fmt.Errorf("delete prior entity: %w", err)
		}
	}
	if err := s.store.InsertBatchWithVectors(s.store.AgentMemories, [][]byte{idBytes}, [][]byte{raw}, vecs); err != nil {
		return fmt.Errorf("insert vector entity: %w", err)
	}
	return nil
}

func decodeSMEntityPayload(rec memory.MemoryRecord) (serverMemoryEntity, bool) {
	var ent serverMemoryEntity
	var scratch []byte
	err := jsoncodec.DecodeObject([]byte(rec.Body), func(key, val []byte, dt jsonparser.ValueType) error {
		var fErr error
		switch string(key) {
		case "name":
			ent.Name, fErr = jsoncodec.String(val, dt, &scratch)
		case "entityType":
			ent.EntityType, fErr = jsoncodec.String(val, dt, &scratch)
		case "observations":
			ent.Observations, fErr = jsoncodec.StringSlice(val, dt, &scratch)
		}
		return fErr
	})
	if err != nil || ent.Name == "" {
		return serverMemoryEntity{}, false
	}
	if ent.Observations == nil {
		ent.Observations = []string{}
	}
	return ent, true
}

func decodeSMCreateEntitiesArgs(data []byte) ([]serverMemoryEntity, error) {
	var out []serverMemoryEntity
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != "entities" {
			return nil
		}
		if dt == jsonparser.Null {
			return nil
		}
		if dt != jsonparser.Array {
			return errors.New("entities must be an array")
		}
		return jsoncodec.DecodeArray(val, func(item []byte, idt jsonparser.ValueType) error {
			if idt != jsonparser.Object {
				return errors.New("entity item must be an object")
			}
			var ent serverMemoryEntity
			if err := jsoncodec.DecodeObjectStrict(item, func(k, v []byte, vdt jsonparser.ValueType) error {
				var fErr error
				switch string(k) {
				case "name":
					ent.Name, fErr = jsoncodec.String(v, vdt, &scratch)
				case "entityType":
					ent.EntityType, fErr = jsoncodec.String(v, vdt, &scratch)
				case "observations":
					ent.Observations, fErr = jsoncodec.StringSlice(v, vdt, &scratch)
				}
				return fErr
			}); err != nil {
				return err
			}
			if ent.Observations == nil {
				ent.Observations = []string{}
			}
			out = append(out, ent)
			return nil
		})
	})
	return out, err
}

func decodeSMRelationsArgs(data []byte) ([]serverMemoryRelation, error) {
	var out []serverMemoryRelation
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != "relations" {
			return nil
		}
		if dt == jsonparser.Null {
			return nil
		}
		if dt != jsonparser.Array {
			return errors.New("relations must be an array")
		}
		return jsoncodec.DecodeArray(val, func(item []byte, idt jsonparser.ValueType) error {
			if idt != jsonparser.Object {
				return errors.New("relation item must be an object")
			}
			var rel serverMemoryRelation
			if err := jsoncodec.DecodeObjectStrict(item, func(k, v []byte, vdt jsonparser.ValueType) error {
				var fErr error
				switch string(k) {
				case "from":
					rel.From, fErr = jsoncodec.String(v, vdt, &scratch)
				case "to":
					rel.To, fErr = jsoncodec.String(v, vdt, &scratch)
				case "relationType":
					rel.RelationType, fErr = jsoncodec.String(v, vdt, &scratch)
				}
				return fErr
			}); err != nil {
				return err
			}
			out = append(out, rel)
			return nil
		})
	})
	return out, err
}

func decodeSMAddObservationsArgs(data []byte) ([]serverMemoryObservationAddition, error) {
	var out []serverMemoryObservationAddition
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != "observations" {
			return nil
		}
		if dt == jsonparser.Null {
			return nil
		}
		if dt != jsonparser.Array {
			return errors.New("observations must be an array")
		}
		return jsoncodec.DecodeArray(val, func(item []byte, idt jsonparser.ValueType) error {
			if idt != jsonparser.Object {
				return errors.New("observation item must be an object")
			}
			var add serverMemoryObservationAddition
			if err := jsoncodec.DecodeObjectStrict(item, func(k, v []byte, vdt jsonparser.ValueType) error {
				var fErr error
				switch string(k) {
				case "entityName":
					add.EntityName, fErr = jsoncodec.String(v, vdt, &scratch)
				case "contents":
					add.Contents, fErr = jsoncodec.StringSlice(v, vdt, &scratch)
				}
				return fErr
			}); err != nil {
				return err
			}
			out = append(out, add)
			return nil
		})
	})
	return out, err
}

func decodeSMDeleteObservationsArgs(data []byte) ([]serverMemoryObservationDeletion, error) {
	var out []serverMemoryObservationDeletion
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != "deletions" {
			return nil
		}
		if dt == jsonparser.Null {
			return nil
		}
		if dt != jsonparser.Array {
			return errors.New("deletions must be an array")
		}
		return jsoncodec.DecodeArray(val, func(item []byte, idt jsonparser.ValueType) error {
			if idt != jsonparser.Object {
				return errors.New("deletion item must be an object")
			}
			var del serverMemoryObservationDeletion
			if err := jsoncodec.DecodeObjectStrict(item, func(k, v []byte, vdt jsonparser.ValueType) error {
				var fErr error
				switch string(k) {
				case "entityName":
					del.EntityName, fErr = jsoncodec.String(v, vdt, &scratch)
				case "observations":
					del.Observations, fErr = jsoncodec.StringSlice(v, vdt, &scratch)
				}
				return fErr
			}); err != nil {
				return err
			}
			out = append(out, del)
			return nil
		})
	})
	return out, err
}

func decodeSMStringArg(data []byte, field string) (string, error) {
	var out string
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != field {
			return nil
		}
		var fErr error
		out, fErr = jsoncodec.String(val, dt, &scratch)
		return fErr
	})
	return out, err
}

func decodeSMStringArrayArg(data []byte, field string) ([]string, error) {
	var out []string
	var scratch []byte
	err := jsoncodec.DecodeObjectStrict(data, func(key, val []byte, dt jsonparser.ValueType) error {
		if string(key) != field {
			return nil
		}
		var fErr error
		out, fErr = jsoncodec.StringSlice(val, dt, &scratch)
		return fErr
	})
	return out, err
}
