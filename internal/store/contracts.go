package store

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"

	"github.com/buger/jsonparser"
	"github.com/snissn/gomap/TreeDB/collections"

	ingestcontracts "github.com/snissn/treedb-repo-mcp/internal/ingest/contracts"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
)

// ColHTTPContracts is the native TreeDB BSON collection storing extracted HTTP
// API provider and consumer contracts with file-keyed manifests and secondary
// indexes by canonical ContractID and normalized path.
const ColHTTPContracts = "http_contracts"

const (
	contractKeySep     byte = 0x1f // ASCII unit separator (< 0x20, escaped in tokens)
	contractKeySepPrev byte = 0x1e // Immediate lexicographic predecessor of contractKeySep
	contractRoleProv   byte = 'p'
	contractRoleCons   byte = 'c'
)

// HTTPContract aliases the canonical extracted HTTP contract record so store
// and search share one zero-copy type.
type HTTPContract = ingestcontracts.HTTPContract

// contractFileManifest is persisted at key `f\x1f<filePath>` so replacing or
// deleting a file's contracts knows the exact secondary keys to clean up in O(K).
type contractFileManifest struct {
	FilePath      string         `json:"file_path"`
	Contracts     []HTTPContract `json:"contracts"`
	SecondaryKeys [][]byte       `json:"secondary_keys,omitempty"`
}

// Sharded per-Store mutexes keep internal/store/contracts.go completely
// decoupled from internal/store/store.go struct layout with zero memory leaks.
var contractsMuShards [64]sync.RWMutex

func (s *Store) contractsLock() *sync.RWMutex {
	if s == nil {
		return &contractsMuShards[0]
	}
	ptr := reflect.ValueOf(s).Pointer()
	return &contractsMuShards[(ptr>>4)%uintptr(len(contractsMuShards))]
}

// ensureContractsCollection lazily opens (or creates on writable stores) the
// index-free BSON `http_contracts` collection. On read-only stores where the
// collection has not been created yet, it returns (nil, nil).
func (s *Store) ensureContractsCollection(create bool) (*collections.Collection, error) {
	if s == nil || s.manager == nil {
		return nil, errors.New("store: uninitialized store")
	}
	col, err := s.manager.OpenCollection(ColHTTPContracts)
	if err == nil {
		return col, nil
	}
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, fmt.Errorf("store: open %s: %w", ColHTTPContracts, err)
	}
	if !create || s.readOnly {
		return nil, nil
	}
	meta := &collections.CollectionMeta{
		Name: ColHTTPContracts,
		Options: collections.CollectionOptions{
			DocumentFormat:          collections.DocumentFormatBSON,
			DataRootStoragePolicy:   collections.RootStorageDefault,
			IndexStateStoragePolicy: collections.RootStorageDefault,
		},
	}
	if _, err = s.manager.CreateCollection(meta); err != nil {
		// Handle concurrent creation race cleanly.
		if opened, openErr := s.manager.OpenCollection(ColHTTPContracts); openErr == nil {
			return opened, nil
		}
		return nil, fmt.Errorf("store: create %s: %w", ColHTTPContracts, err)
	}
	col, err = s.manager.OpenCollection(ColHTTPContracts)
	if err != nil {
		return nil, fmt.Errorf("store: open created %s: %w", ColHTTPContracts, err)
	}
	return col, nil
}

// ReplaceFileContracts atomically replaces all stored HTTP contracts for
// filePath, updating the primary file manifest and both secondary indexes
// (ContractID and normalized path) and deleting any stale secondary keys.
// Passing an empty slice evicts filePath from the store.
func (s *Store) ReplaceFileContracts(filePath string, records []HTTPContract) error {
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return nil
	}
	return s.ReplaceFileContractsBatch(map[string][]HTTPContract{filePath: records})
}

// DeleteFileContracts removes all stored HTTP contracts and secondary index
// entries owned by filePath.
func (s *Store) DeleteFileContracts(filePath string) error {
	return s.ReplaceFileContracts(filePath, nil)
}

// ReplaceFileContractsBatch replaces or evicts HTTP contracts for a batch of
// files in one locked pass over TreeDB's `http_contracts` collection.
func (s *Store) ReplaceFileContractsBatch(updates map[string][]HTTPContract) error {
	if s == nil || len(updates) == 0 {
		return nil
	}
	if s.readOnly {
		return errors.New("store: cannot write http_contracts on read-only store")
	}

	mu := s.contractsLock()
	mu.Lock()
	defer mu.Unlock()

	// If every update is an eviction and the collection doesn't exist yet, nothing to do.
	hasNonEmpty := false
	for _, recs := range updates {
		if len(recs) > 0 {
			hasNonEmpty = true
			break
		}
	}
	col, err := s.ensureContractsCollection(hasNonEmpty)
	if err != nil || col == nil {
		return err
	}

	type kvItem struct {
		id  []byte
		doc []byte
	}
	var upserts []kvItem
	staleSet := make(map[string][]byte)
	newKeySet := make(map[string]struct{})

	// Process files in deterministic order.
	paths := make([]string, 0, len(updates))
	for fp := range updates {
		if strings.TrimSpace(fp) != "" {
			paths = append(paths, fp)
		}
	}
	sort.Strings(paths)

	for _, fp := range paths {
		recs := updates[fp]
		fKey := contractFileKey(fp)

		// Read previous manifest (if any) to collect stale secondary keys.
		if oldRaw, found, gErr := contractGetInto(col, fKey); gErr != nil {
			return fmt.Errorf("store: read old contract manifest for %q: %w", fp, gErr)
		} else if found {
			if payload, uErr := contractUnwrapBSON(oldRaw); uErr == nil {
				var oldManifest contractFileManifest
				if jErr := decodeContractFileManifest(payload, &oldManifest); jErr == nil {
					for _, sk := range oldManifest.SecondaryKeys {
						staleSet[string(sk)] = sk
					}
				}
			}
			if len(recs) == 0 {
				staleSet[string(fKey)] = fKey
			}
		}

		if len(recs) == 0 {
			continue
		}

		// Normalize file path & canonical IDs on copies before indexing.
		normRecs := make([]HTTPContract, len(recs))
		byIDRole := make(map[string][]HTTPContract)
		byPathMethodRole := make(map[string][]HTTPContract)

		for i, r := range recs {
			if r.FilePath == "" {
				r.FilePath = fp
			}
			r.Method = ingestcontracts.NormalizeHTTPMethod(r.Method)
			if r.Path == "" {
				r.Path = "/"
			}
			if r.ContractID == "" {
				r.ContractID = ingestcontracts.CanonicalContractID(r.Method, r.Path)
			}
			normRecs[i] = r

			rb := roleToByte(r.Role)
			cKey := string(contractIDIndexKey(r.ContractID, rb, fp))
			byIDRole[cKey] = append(byIDRole[cKey], r)

			pKey := string(contractPathIndexKey(r.Path, r.Method, rb, fp))
			byPathMethodRole[pKey] = append(byPathMethodRole[pKey], r)
		}

		secondaryKeys := make([][]byte, 0, len(byIDRole)+len(byPathMethodRole))

		for kStr, group := range byIDRole {
			kBytes := []byte(kStr)
			secondaryKeys = append(secondaryKeys, kBytes)
			newKeySet[kStr] = struct{}{}
			rawJSON, mErr := jsoncodec.Marshal(group)
			if mErr != nil {
				return fmt.Errorf("store: marshal contract id index: %w", mErr)
			}
			upserts = append(upserts, kvItem{id: kBytes, doc: contractWrapBSON(rawJSON)})
		}

		for kStr, group := range byPathMethodRole {
			kBytes := []byte(kStr)
			secondaryKeys = append(secondaryKeys, kBytes)
			newKeySet[kStr] = struct{}{}
			rawJSON, mErr := jsoncodec.Marshal(group)
			if mErr != nil {
				return fmt.Errorf("store: marshal contract path index: %w", mErr)
			}
			upserts = append(upserts, kvItem{id: kBytes, doc: contractWrapBSON(rawJSON)})
		}

		manifest := contractFileManifest{
			FilePath:      fp,
			Contracts:     normRecs,
			SecondaryKeys: secondaryKeys,
		}
		manifestJSON, mErr := jsoncodec.Marshal(manifest)
		if mErr != nil {
			return fmt.Errorf("store: marshal contract file manifest: %w", mErr)
		}
		newKeySet[string(fKey)] = struct{}{}
		upserts = append(upserts, kvItem{id: fKey, doc: contractWrapBSON(manifestJSON)})
	}

	// Upsert all new/updated keys in sorted key order.
	if len(upserts) > 0 {
		sort.Slice(upserts, func(i, j int) bool {
			return bytes.Compare(upserts[i].id, upserts[j].id) < 0
		})
		updateItems := make([]collections.UpdateBatchItem, len(upserts))
		for i := range upserts {
			docCopy := upserts[i].doc
			updateItems[i] = collections.UpdateBatchItem{
				DocumentID: upserts[i].id,
				Update: func([]byte) ([]byte, bool, error) {
					return docCopy, true, nil
				},
			}
		}
		results, uErr := col.UpdateBatch(updateItems)
		if uErr != nil {
			return fmt.Errorf("store: update http_contracts batch: %w", uErr)
		}
		var insertIDs, insertDocs [][]byte
		for i, res := range results {
			if !res.Matched {
				insertIDs = append(insertIDs, upserts[i].id)
				insertDocs = append(insertDocs, upserts[i].doc)
			}
		}
		if len(insertIDs) > 0 {
			if iErr := col.InsertBatchValidatedBSONNoResultIDs(insertIDs, insertDocs); iErr != nil {
				return fmt.Errorf("store: insert http_contracts batch: %w", iErr)
			}
		}
	}

	// Delete stale keys not present in the new set.
	if len(staleSet) > 0 {
		var toDelete [][]byte
		for kStr, kBytes := range staleSet {
			if _, kept := newKeySet[kStr]; !kept {
				toDelete = append(toDelete, kBytes)
			}
		}
		if len(toDelete) > 0 {
			sort.Slice(toDelete, func(i, j int) bool {
				return bytes.Compare(toDelete[i], toDelete[j]) < 0
			})
			if _, dErr := col.DeleteBatch(toDelete); dErr != nil {
				return fmt.Errorf("store: delete stale http_contracts keys: %w", dErr)
			}
		}
	}

	return nil
}

// ListFileContracts returns all stored HTTP contracts for filePath.
func (s *Store) ListFileContracts(filePath string) ([]HTTPContract, error) {
	if s == nil || strings.TrimSpace(filePath) == "" {
		return nil, nil
	}
	mu := s.contractsLock()
	mu.RLock()
	defer mu.RUnlock()

	col, err := s.ensureContractsCollection(false)
	if err != nil || col == nil {
		return nil, err
	}
	raw, found, err := contractGetInto(col, contractFileKey(filePath))
	if err != nil || !found {
		return nil, err
	}
	payload, err := contractUnwrapBSON(raw)
	if err != nil {
		return nil, err
	}
	var manifest contractFileManifest
	if err := decodeContractFileManifest(payload, &manifest); err != nil {
		return nil, err
	}
	return manifest.Contracts, nil
}

// LookupContractsByID performs an O(1) B+Tree prefix seek on the ContractID
// secondary index. When role is empty, both providers and consumers are returned.
func (s *Store) LookupContractsByID(contractID string, role ingestcontracts.Role) ([]HTTPContract, error) {
	if s == nil || strings.TrimSpace(contractID) == "" {
		return nil, nil
	}
	mu := s.contractsLock()
	mu.RLock()
	defer mu.RUnlock()

	col, err := s.ensureContractsCollection(false)
	if err != nil || col == nil {
		return nil, err
	}
	prefix := contractIDIndexPrefix(contractID, role)
	return scanContractGroupsByPrefix(col, prefix, 0, nil)
}

// LookupContractsByPath performs an O(1) B+Tree prefix seek on the normalized
// path secondary index, returning all matching contracts across all HTTP methods
// (including ANY). When role is empty, both providers and consumers are returned.
func (s *Store) LookupContractsByPath(normPath string, role ingestcontracts.Role) ([]HTTPContract, error) {
	if s == nil || strings.TrimSpace(normPath) == "" {
		return nil, nil
	}
	mu := s.contractsLock()
	mu.RLock()
	defer mu.RUnlock()

	col, err := s.ensureContractsCollection(false)
	if err != nil || col == nil {
		return nil, err
	}
	prefix := contractPathExactPrefix(normPath)
	return scanContractGroupsByPrefix(col, prefix, 0, func(c HTTPContract) bool {
		if role != "" && c.Role != role {
			return false
		}
		return true
	})
}

// ScanContractsByPathPrefix scans the normalized path secondary index for all
// contracts whose normalized path equals pathPrefix or sits beneath pathPrefix/.
// Pass limit <= 0 for unlimited results.
func (s *Store) ScanContractsByPathPrefix(pathPrefix string, role ingestcontracts.Role, limit int) ([]HTTPContract, error) {
	if s == nil {
		return nil, nil
	}
	mu := s.contractsLock()
	mu.RLock()
	defer mu.RUnlock()

	col, err := s.ensureContractsCollection(false)
	if err != nil || col == nil {
		return nil, err
	}
	normPrefix, _ := ingestcontracts.NormalizeHTTPPath(pathPrefix)
	if normPrefix == "/" {
		return s.scanAllContractsLocked(col, role, limit)
	}
	prefix := make([]byte, 0, 2+len(normPrefix))
	prefix = append(prefix, 'p', contractKeySep)
	prefix = append(prefix, contractEscapeToken(normPrefix)...)

	return scanContractGroupsByPrefix(col, prefix, limit, func(c HTTPContract) bool {
		if role != "" && c.Role != role {
			return false
		}
		return c.Path == normPrefix || strings.HasPrefix(c.Path, normPrefix+"/")
	})
}

// ScanAllContracts returns all stored HTTP contracts (optionally filtered by
// role) by scanning the primary file manifests once per file.
func (s *Store) ScanAllContracts(role ingestcontracts.Role, limit int) ([]HTTPContract, error) {
	if s == nil {
		return nil, nil
	}
	mu := s.contractsLock()
	mu.RLock()
	defer mu.RUnlock()

	col, err := s.ensureContractsCollection(false)
	if err != nil || col == nil {
		return nil, err
	}
	return s.scanAllContractsLocked(col, role, limit)
}

func (s *Store) scanAllContractsLocked(col *collections.Collection, role ingestcontracts.Role, limit int) ([]HTTPContract, error) {
	prefix := []byte{'f', contractKeySep}
	afterID := []byte{'f', contractKeySepPrev}

	for attempt := 0; attempt < 4; attempt++ {
		var out []HTTPContract
		_, err := col.ScanDocumentsAfterFunc(afterID, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if !bytes.HasPrefix(rec.ID, prefix) {
				return false, nil
			}
			payload, uErr := contractUnwrapBSON(rec.Document)
			if uErr != nil {
				return true, nil
			}
			var manifest contractFileManifest
			if jErr := decodeContractFileManifest(payload, &manifest); jErr != nil {
				return true, nil
			}
			for _, c := range manifest.Contracts {
				if role != "" && c.Role != role {
					continue
				}
				out = append(out, c)
				if limit > 0 && len(out) >= limit {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil && len(out) == 0 && isContractTransientScanErr(err) && attempt < 3 {
			continue
		}
		return out, err
	}
	return nil, nil
}

func scanContractGroupsByPrefix(
	col *collections.Collection,
	prefix []byte,
	limit int,
	filter func(HTTPContract) bool,
) ([]HTTPContract, error) {
	afterID := prefixPredecessor(prefix)
	for attempt := 0; attempt < 4; attempt++ {
		var out []HTTPContract
		_, err := col.ScanDocumentsAfterFunc(afterID, math.MaxInt, func(rec collections.DocumentRecord) (bool, error) {
			if bytes.Compare(rec.ID, prefix) < 0 {
				return true, nil
			}
			if !bytes.HasPrefix(rec.ID, prefix) {
				return false, nil
			}
			payload, uErr := contractUnwrapBSON(rec.Document)
			if uErr != nil {
				return true, nil
			}
			var group []HTTPContract
			if jErr := decodeHTTPContracts(payload, &group); jErr != nil {
				return true, nil
			}
			for _, c := range group {
				if filter != nil && !filter(c) {
					continue
				}
				out = append(out, c)
				if limit > 0 && len(out) >= limit {
					return false, nil
				}
			}
			return true, nil
		})
		if err != nil && len(out) == 0 && isContractTransientScanErr(err) && attempt < 3 {
			continue
		}
		return out, err
	}
	return nil, nil
}

func prefixPredecessor(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	if prefix[len(prefix)-1] == contractKeySep {
		after := make([]byte, len(prefix))
		copy(after, prefix)
		after[len(after)-1] = contractKeySepPrev
		return after
	}
	after := make([]byte, len(prefix)+4)
	copy(after, prefix)
	if after[len(prefix)-1] > 0 {
		after[len(prefix)-1]--
	}
	after[len(prefix)] = 0xff
	after[len(prefix)+1] = 0xff
	after[len(prefix)+2] = 0xff
	after[len(prefix)+3] = 0xff
	return after
}

func roleToByte(r ingestcontracts.Role) byte {
	if r == ingestcontracts.RoleProvider {
		return contractRoleProv
	}
	return contractRoleCons
}

func contractFileKey(filePath string) []byte {
	esc := contractEscapeToken(filePath)
	key := make([]byte, 0, 2+len(esc))
	key = append(key, 'f', contractKeySep)
	key = append(key, esc...)
	return key
}

func contractIDIndexPrefix(contractID string, role ingestcontracts.Role) []byte {
	esc := contractEscapeToken(contractID)
	key := make([]byte, 0, 5+len(esc))
	key = append(key, 'c', contractKeySep)
	key = append(key, esc...)
	key = append(key, contractKeySep)
	if role != "" {
		key = append(key, roleToByte(role), contractKeySep)
	}
	return key
}

func contractIDIndexKey(contractID string, roleByte byte, filePath string) []byte {
	escID := contractEscapeToken(contractID)
	escFile := contractEscapeToken(filePath)
	key := make([]byte, 0, 5+len(escID)+len(escFile))
	key = append(key, 'c', contractKeySep)
	key = append(key, escID...)
	key = append(key, contractKeySep, roleByte, contractKeySep)
	key = append(key, escFile...)
	return key
}

func contractPathExactPrefix(normPath string) []byte {
	esc := contractEscapeToken(normPath)
	key := make([]byte, 0, 3+len(esc))
	key = append(key, 'p', contractKeySep)
	key = append(key, esc...)
	key = append(key, contractKeySep)
	return key
}

func contractPathIndexKey(normPath, method string, roleByte byte, filePath string) []byte {
	escPath := contractEscapeToken(normPath)
	escMethod := contractEscapeToken(method)
	escFile := contractEscapeToken(filePath)
	key := make([]byte, 0, 6+len(escPath)+len(escMethod)+len(escFile))
	key = append(key, 'p', contractKeySep)
	key = append(key, escPath...)
	key = append(key, contractKeySep)
	key = append(key, escMethod...)
	key = append(key, contractKeySep, roleByte, contractKeySep)
	key = append(key, escFile...)
	return key
}

func contractEscapeToken(s string) string {
	needsEscape := false
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == '~' {
			needsEscape = true
			break
		}
	}
	if !needsEscape {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == '~' {
			fmt.Fprintf(&b, "~%02x", s[i])
		} else {
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

func contractGetInto(col *collections.Collection, id []byte) ([]byte, bool, error) {
	for attempt := 0; attempt < 4; attempt++ {
		doc, found, err := col.GetInto(id, nil)
		if err != nil && isContractTransientScanErr(err) && attempt < 3 {
			continue
		}
		return doc, found, err
	}
	return nil, false, nil
}

func isContractTransientScanErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "concurrent modification")
}

// contractWrapBSON wraps a raw payload in a minimal 13-byte standard BSON
// binary document so it passes TreeDB's BSON validation in O(1).
func contractWrapBSON(payload []byte) []byte {
	total := len(payload) + 13
	doc := make([]byte, total)
	binary.LittleEndian.PutUint32(doc[0:4], uint32(total))
	doc[4] = 0x05 // bson.TypeBinary
	doc[5] = 'd'
	doc[6] = 0x00
	binary.LittleEndian.PutUint32(doc[7:11], uint32(len(payload)))
	doc[11] = 0x00 // generic binary subtype
	copy(doc[12:], payload)
	doc[total-1] = 0x00
	return doc
}

func contractUnwrapBSON(doc []byte) ([]byte, error) {
	if len(doc) < 13 || doc[4] != 0x05 || doc[5] != 'd' || doc[6] != 0x00 || doc[len(doc)-1] != 0x00 {
		return nil, errors.New("store: malformed http_contracts BSON envelope")
	}
	declaredLen := int(int32(binary.LittleEndian.Uint32(doc[0:4])))
	if declaredLen != len(doc) {
		return nil, errors.New("store: http_contracts BSON length mismatch")
	}
	pLen := int(int32(binary.LittleEndian.Uint32(doc[7:11])))
	if pLen < 0 || 12+pLen != len(doc)-1 {
		return nil, errors.New("store: http_contracts BSON payload length mismatch")
	}
	return doc[12 : 12+pLen], nil
}

func decodeHTTPContract(data []byte, out *HTTPContract, scratch *[]byte) error {
	*out = HTTPContract{}
	return jsoncodec.DecodeObject(data, func(key, val []byte, dt jsonparser.ValueType) error {
		var err error
		switch string(key) {
		case "contract_id":
			out.ContractID, err = jsoncodec.String(val, dt, scratch)
		case "method":
			out.Method, err = jsoncodec.String(val, dt, scratch)
		case "path":
			out.Path, err = jsoncodec.String(val, dt, scratch)
		case "raw_path":
			out.RawPath, err = jsoncodec.String(val, dt, scratch)
		case "param_names":
			out.ParamNames, err = jsoncodec.StringSlice(val, dt, scratch)
		case "role":
			var roleStr string
			roleStr, err = jsoncodec.String(val, dt, scratch)
			out.Role = ingestcontracts.Role(roleStr)
		case "framework":
			out.Framework, err = jsoncodec.String(val, dt, scratch)
		case "lang":
			out.Lang, err = jsoncodec.String(val, dt, scratch)
		case "file_path":
			out.FilePath, err = jsoncodec.String(val, dt, scratch)
		case "line":
			out.Line, err = jsoncodec.Int(val, dt)
		case "symbol_name":
			out.SymbolName, err = jsoncodec.String(val, dt, scratch)
		case "handler_name":
			out.HandlerName, err = jsoncodec.String(val, dt, scratch)
		case "confidence":
			out.Confidence, err = jsoncodec.Float64(val, dt)
		case "subtree":
			out.Subtree, err = jsoncodec.Bool(val, dt)
		}
		return err
	})
}

func decodeHTTPContracts(data []byte, out *[]HTTPContract) error {
	*out = nil
	var scratch []byte
	return jsoncodec.DecodeArray(data, func(val []byte, dt jsonparser.ValueType) error {
		if dt == jsonparser.Null {
			return nil
		}
		var rec HTTPContract
		if err := decodeHTTPContract(val, &rec, &scratch); err != nil {
			return err
		}
		*out = append(*out, rec)
		return nil
	})
}

func decodeContractFileManifest(data []byte, out *contractFileManifest) error {
	*out = contractFileManifest{}
	var scratch []byte
	return jsoncodec.DecodeObject(data, func(key, val []byte, dt jsonparser.ValueType) error {
		var err error
		switch string(key) {
		case "file_path":
			out.FilePath, err = jsoncodec.String(val, dt, &scratch)
		case "contracts":
			if dt != jsonparser.Null {
				err = decodeHTTPContracts(val, &out.Contracts)
			}
		case "secondary_keys":
			if dt != jsonparser.Null {
				err = jsoncodec.DecodeArray(val, func(ev []byte, edt jsonparser.ValueType) error {
					if edt == jsonparser.Null {
						return nil
					}
					b64, sErr := jsoncodec.String(ev, edt, &scratch)
					if sErr != nil {
						return sErr
					}
					raw, dErr := base64.StdEncoding.DecodeString(b64)
					if dErr != nil {
						return dErr
					}
					out.SecondaryKeys = append(out.SecondaryKeys, raw)
					return nil
				})
			}
		}
		return err
	})
}
