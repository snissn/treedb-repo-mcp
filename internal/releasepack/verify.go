package releasepack

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/snissn/compress/zstd"
	backenddb "github.com/snissn/gomap/TreeDB/db"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

// ExtractOptions configures safe, streaming verification and extraction of a
// physical TreeDB release-pack archive.
type ExtractOptions struct {
	// ArchivePath is the path to the .tar.zst archive (required).
	ArchivePath string
	// DestDir is the destination directory where treedb/ and treedb-index-manifest.json
	// will be extracted (required).
	DestDir string
	// ExpectedManifest, if non-nil, enforces archive_name, archive_sha256,
	// archive_bytes, and full field/file-list parity with the embedded manifest.
	ExpectedManifest *Manifest
	// ExpectedSHA256 optionally checks the archive SHA-256 hex digest.
	ExpectedSHA256 string
	// ExpectedBytes optionally checks the exact archive byte length (> 0).
	ExpectedBytes int64
	// ChecksumPath optionally verifies treedb-index.sha256 when non-empty.
	ChecksumPath string
	// MaxUnpackedBytes bounds total decompressed bytes extracted (defaults to DefaultMaxUnpackedBytes).
	MaxUnpackedBytes int64
}

// ExtractResult describes a verified extraction.
type ExtractResult struct {
	Manifest         Manifest `json:"manifest"`
	EmbeddedManifest Manifest `json:"embedded_manifest"`
	DestDir          string   `json:"dest_dir"`
	DBDir            string   `json:"db_dir"`
	ArchiveSHA256    string   `json:"archive_sha256"`
	ArchiveBytes     int64    `json:"archive_bytes"`
	ExtractedFiles   int      `json:"extracted_files"`
	ExtractedBytes   int64    `json:"extracted_bytes"`
}

// VerifyOptions configures end-to-end verification of a physical release pack.
type VerifyOptions struct {
	// Dir is the directory holding treedb-index-manifest.json, archive, and optional treedb-index.sha256.
	Dir string
	// ManifestPath is an explicit path to treedb-index-manifest.json (defaults to filepath.Join(Dir, ManifestFileName)).
	ManifestPath string
	// MaxUnpackedBytes overrides DefaultMaxUnpackedBytes when > 0.
	MaxUnpackedBytes int64
	// SmokeQuery overrides the default smoke lexical query ("func") when non-empty.
	SmokeQuery string
}

// VerifyResult reports the verified pack metadata and read-only store smoke-check results.
type VerifyResult struct {
	OK               bool     `json:"ok"`
	Manifest         Manifest `json:"manifest"`
	ArchivePath      string   `json:"archive_path"`
	ChecksumVerified bool     `json:"checksum_verified"`
	FilesVerified    int      `json:"files_verified"`
	UnpackedBytes    int64    `json:"unpacked_bytes"`
	SyncStateFound   bool     `json:"sync_state_found"`
	SyncStateHeadSHA string   `json:"sync_state_head_sha,omitempty"`
	SmokeQuery       string   `json:"smoke_query"`
	SmokeHits        int      `json:"smoke_hits"`
}

// ExtractVerified streams and verifies a physical TreeDB release-pack archive
// into opts.DestDir with fail-closed zip-slip, symlink, zip-bomb, archive hash,
// embedded-vs-outer manifest parity, and per-file SHA-256 verification.
func ExtractVerified(ctx context.Context, opts ExtractOptions) (ExtractResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExtractResult{}, err
	}

	archivePath := strings.TrimSpace(opts.ArchivePath)
	if archivePath == "" {
		return ExtractResult{}, errors.New("releasepack: ArchivePath is required")
	}
	destDir := strings.TrimSpace(opts.DestDir)
	if destDir == "" {
		return ExtractResult{}, errors.New("releasepack: DestDir is required")
	}

	maxBytes := opts.MaxUnpackedBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxUnpackedBytes
	}

	expectedSHA := strings.ToLower(strings.TrimSpace(opts.ExpectedSHA256))
	expectedBytes := opts.ExpectedBytes
	if opts.ExpectedManifest != nil {
		if err := validateOuterManifest(*opts.ExpectedManifest); err != nil {
			return ExtractResult{}, err
		}
		if expectedSHA == "" {
			expectedSHA = strings.ToLower(strings.TrimSpace(opts.ExpectedManifest.ArchiveSHA256))
		}
		if expectedBytes <= 0 {
			expectedBytes = opts.ExpectedManifest.ArchiveBytes
		}
	}

	f, err := os.Open(archivePath)
	if err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: open archive %q: %w", archivePath, err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: stat archive %q: %w", archivePath, err)
	}
	if !fi.Mode().IsRegular() {
		return ExtractResult{}, fmt.Errorf("releasepack: archive %q is not a regular file", archivePath)
	}
	if expectedBytes > 0 && fi.Size() != expectedBytes {
		return ExtractResult{}, fmt.Errorf("releasepack: archive size mismatch: got %d want %d", fi.Size(), expectedBytes)
	}

	destClean := filepath.Clean(destDir)
	if err := os.MkdirAll(destClean, 0o755); err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: create dest dir %q: %w", destClean, err)
	}

	archiveHasher := sha256.New()
	archiveCounter := &countingReader{r: io.TeeReader(f, archiveHasher)}
	br := bufio.NewReaderSize(archiveCounter, 256<<10)

	zr, err := zstd.NewReader(br, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: open zstd decoder: %w", err)
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	copyBuf := make([]byte, 64<<10)
	fileHasher := sha256.New()

	var totalExtracted int64
	extracted := make(map[string]FileEntry)
	sawManifest := false
	var embeddedRaw []byte

	for {
		if err := ctx.Err(); err != nil {
			return ExtractResult{}, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return ExtractResult{}, fmt.Errorf("releasepack: read tar entry: %w", err)
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			cleanSlash, err := validateTarEntryPath(hdr.Name, true)
			if err != nil {
				return ExtractResult{}, err
			}
			target, err := safeJoinUnder(destClean, cleanSlash)
			if err != nil {
				return ExtractResult{}, err
			}
			if err := os.MkdirAll(target, 0o755); err != nil {
				return ExtractResult{}, fmt.Errorf("releasepack: mkdir %q: %w", cleanSlash, err)
			}

		case tar.TypeReg, tar.TypeRegA:
			cleanSlash, err := validateTarEntryPath(hdr.Name, false)
			if err != nil {
				return ExtractResult{}, err
			}
			if hdr.Size < 0 {
				return ExtractResult{}, fmt.Errorf("releasepack: negative file size for %q", hdr.Name)
			}
			if _, dup := extracted[cleanSlash]; dup || (cleanSlash == ManifestFileName && sawManifest) {
				return ExtractResult{}, fmt.Errorf("releasepack: duplicate archive entry %q", cleanSlash)
			}
			remaining := maxBytes - totalExtracted
			if hdr.Size > remaining {
				return ExtractResult{}, fmt.Errorf("releasepack: unpacked size exceeds max limit of %d bytes at %q", maxBytes, cleanSlash)
			}

			target, err := safeJoinUnder(destClean, cleanSlash)
			if err != nil {
				return ExtractResult{}, err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return ExtractResult{}, fmt.Errorf("releasepack: mkdir parent for %q: %w", cleanSlash, err)
			}

			out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return ExtractResult{}, fmt.Errorf("releasepack: create %q: %w", cleanSlash, err)
			}
			fileHasher.Reset()
			var dst io.Writer = io.MultiWriter(out, fileHasher)
			var manifestBuf bytes.Buffer
			if cleanSlash == ManifestFileName {
				if hdr.Size > maxManifestReadBytes {
					_ = out.Close()
					_ = os.Remove(target)
					return ExtractResult{}, fmt.Errorf("releasepack: embedded manifest exceeds %d bytes limit", maxManifestReadBytes)
				}
				dst = io.MultiWriter(out, fileHasher, &manifestBuf)
			}

			n, copyErr := io.CopyBuffer(dst, io.LimitReader(tr, remaining+1), copyBuf)
			closeErr := out.Close()
			if copyErr != nil {
				_ = os.Remove(target)
				return ExtractResult{}, fmt.Errorf("releasepack: extract %q: %w", cleanSlash, copyErr)
			}
			if closeErr != nil {
				_ = os.Remove(target)
				return ExtractResult{}, fmt.Errorf("releasepack: close %q: %w", cleanSlash, closeErr)
			}
			if n > remaining {
				_ = os.Remove(target)
				return ExtractResult{}, fmt.Errorf("releasepack: unpacked size exceeds max limit of %d bytes at %q", maxBytes, cleanSlash)
			}
			if n != hdr.Size {
				_ = os.Remove(target)
				return ExtractResult{}, fmt.Errorf("releasepack: size mismatch extracting %q: got %d want %d", cleanSlash, n, hdr.Size)
			}
			totalExtracted += n

			if cleanSlash == ManifestFileName {
				embeddedRaw = manifestBuf.Bytes()
				sawManifest = true
			} else {
				extracted[cleanSlash] = FileEntry{
					Path:   cleanSlash,
					Bytes:  n,
					SHA256: hex.EncodeToString(fileHasher.Sum(nil)),
				}
			}

		case tar.TypeSymlink, tar.TypeLink:
			return ExtractResult{}, fmt.Errorf("releasepack: archive contains forbidden link entry %q", hdr.Name)
		default:
			return ExtractResult{}, fmt.Errorf("releasepack: archive contains unsupported entry type %q for %q", string(hdr.Typeflag), hdr.Name)
		}
	}

	// Drain any remaining bytes from the underlying file so archiveHasher covers
	// the entire archive file on disk (catching trailing garbage or truncation).
	if _, err := io.CopyBuffer(io.Discard, br, copyBuf); err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: drain archive stream: %w", err)
	}

	gotArchiveSHA := hex.EncodeToString(archiveHasher.Sum(nil))
	gotArchiveBytes := archiveCounter.n

	if expectedBytes > 0 && gotArchiveBytes != expectedBytes {
		return ExtractResult{}, fmt.Errorf("releasepack: archive byte count mismatch: got %d want %d", gotArchiveBytes, expectedBytes)
	}
	if expectedSHA != "" && gotArchiveSHA != expectedSHA {
		return ExtractResult{}, fmt.Errorf("releasepack: archive sha256 mismatch: got %s want %s", gotArchiveSHA, expectedSHA)
	}
	if csPath := strings.TrimSpace(opts.ChecksumPath); csPath != "" {
		wantName := filepath.Base(archivePath)
		if opts.ExpectedManifest != nil && opts.ExpectedManifest.ArchiveName != "" {
			wantName = opts.ExpectedManifest.ArchiveName
		}
		if err := VerifyChecksumFile(csPath, wantName, gotArchiveSHA); err != nil {
			return ExtractResult{}, err
		}
	}

	if !sawManifest {
		return ExtractResult{}, fmt.Errorf("releasepack: archive missing embedded %s", ManifestFileName)
	}
	embedded, err := ParseManifestJSON(embeddedRaw)
	if err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: parse embedded manifest: %w", err)
	}
	if err := validateEmbeddedManifest(embedded); err != nil {
		return ExtractResult{}, err
	}

	if err := verifyExtractedFilesAgainstManifest(embedded, extracted); err != nil {
		return ExtractResult{}, err
	}

	effectiveManifest := embedded
	effectiveManifest.ArchiveSHA256 = gotArchiveSHA
	effectiveManifest.ArchiveBytes = gotArchiveBytes

	if opts.ExpectedManifest != nil {
		if err := verifyManifestParity(*opts.ExpectedManifest, embedded); err != nil {
			return ExtractResult{}, err
		}
		effectiveManifest = *opts.ExpectedManifest
	}

	dbDir := filepath.Join(destClean, "treedb")
	// Rebind durable-root dependency manifests in the extracted index.db to the
	// newly materialized local file/directory physical identities (dev+ino) after
	// all archive and per-file SHA-256 checks have passed.
	if err := backenddb.RebindDurableRootSnapshotLayoutWithContextV1(ctx, dbDir, ""); err != nil {
		return ExtractResult{}, fmt.Errorf("releasepack: rebind extracted durable root snapshot: %w", err)
	}

	return ExtractResult{
		Manifest:         effectiveManifest,
		EmbeddedManifest: embedded,
		DestDir:          destClean,
		DBDir:            dbDir,
		ArchiveSHA256:    gotArchiveSHA,
		ArchiveBytes:     gotArchiveBytes,
		ExtractedFiles:   len(extracted),
		ExtractedBytes:   embedded.UnpackedBytes,
	}, nil
}

// VerifyPack validates a physical release-pack directory (outer manifest,
// optional treedb-index.sha256, streaming archive hash & safe extraction,
// embedded-vs-outer manifest parity, per-file SHA-256), then opens the
// extracted treedb/ read-only via store.Open(cfg, true), verifies sync_state is
// readable, and runs a smoke lexical query without error.
func VerifyPack(ctx context.Context, opts VerifyOptions) (VerifyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return VerifyResult{}, err
	}

	manifestPath := strings.TrimSpace(opts.ManifestPath)
	packDir := strings.TrimSpace(opts.Dir)
	if manifestPath == "" {
		if packDir == "" {
			return VerifyResult{}, errors.New("releasepack: Dir or ManifestPath is required")
		}
		manifestPath = filepath.Join(packDir, ManifestFileName)
	} else if packDir == "" {
		packDir = filepath.Dir(manifestPath)
	}

	outer, err := ReadManifestFile(manifestPath)
	if err != nil {
		return VerifyResult{}, err
	}
	if err := validateOuterManifest(outer); err != nil {
		return VerifyResult{}, err
	}

	archivePath := filepath.Join(packDir, outer.ArchiveName)

	checksumPath := filepath.Join(packDir, ChecksumFileName)
	checksumVerified := false
	if _, statErr := os.Stat(checksumPath); statErr == nil {
		checksumVerified = true
	} else if os.IsNotExist(statErr) {
		checksumPath = ""
	} else {
		return VerifyResult{}, fmt.Errorf("releasepack: stat checksum file %q: %w", checksumPath, statErr)
	}

	tmpDir, err := os.MkdirTemp("", "treedb-verify-pack-*")
	if err != nil {
		return VerifyResult{}, fmt.Errorf("releasepack: create verify temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	extractRes, err := ExtractVerified(ctx, ExtractOptions{
		ArchivePath:      archivePath,
		DestDir:          tmpDir,
		ExpectedManifest: &outer,
		ChecksumPath:     checksumPath,
		MaxUnpackedBytes: opts.MaxUnpackedBytes,
	})
	if err != nil {
		return VerifyResult{}, err
	}

	cfg := config.Config{
		DataDir:       tmpDir,
		DisableGitHub: true,
		DisableWatch:  true,
	}
	st, err := store.Open(cfg, true)
	if err != nil {
		return VerifyResult{}, fmt.Errorf("releasepack: open extracted store read-only: %w", err)
	}

	rec, syncFound, err := st.GetSyncState("repo")
	if err != nil {
		_ = st.Close()
		return VerifyResult{}, fmt.Errorf("releasepack: read sync_state: %w", err)
	}

	smokeQuery := strings.TrimSpace(opts.SmokeQuery)
	if smokeQuery == "" {
		smokeQuery = "func"
	}
	eng := search.NewEngine(st)
	resp, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: smokeQuery,
		Mode:  "lexical",
		TopK:  3,
	})
	if err != nil {
		_ = st.Close()
		return VerifyResult{}, fmt.Errorf("releasepack: smoke lexical search failed: %w", err)
	}

	if err := st.Close(); err != nil {
		return VerifyResult{}, fmt.Errorf("releasepack: close read-only store: %w", err)
	}

	return VerifyResult{
		OK:               true,
		Manifest:         outer,
		ArchivePath:      archivePath,
		ChecksumVerified: checksumVerified,
		FilesVerified:    extractRes.ExtractedFiles,
		UnpackedBytes:    extractRes.ExtractedBytes,
		SyncStateFound:   syncFound,
		SyncStateHeadSHA: strings.TrimSpace(rec.HeadSHA),
		SmokeQuery:       smokeQuery,
		SmokeHits:        len(resp.Hits),
	}, nil
}

func validateCommonManifest(m Manifest) error {
	if m.FormatVersion != FormatVersion {
		return fmt.Errorf("releasepack: unsupported format_version %d (want %d)", m.FormatVersion, FormatVersion)
	}
	if m.PackKind != PackKindPhysical {
		return fmt.Errorf("releasepack: unsupported pack_kind %q (want %q)", m.PackKind, PackKindPhysical)
	}
	if !m.WALExcluded {
		return errors.New("releasepack: manifest must have wal_excluded=true")
	}
	if err := ValidateArchiveBaseName(m.ArchiveName); err != nil {
		return err
	}
	if m.UnpackedBytes < 0 {
		return fmt.Errorf("releasepack: negative unpacked_bytes %d", m.UnpackedBytes)
	}
	if len(m.Files) == 0 {
		return errors.New("releasepack: manifest files list is empty")
	}
	return nil
}

func validateOuterManifest(m Manifest) error {
	if err := validateCommonManifest(m); err != nil {
		return err
	}
	if !isSHA256Hex(m.ArchiveSHA256) {
		return fmt.Errorf("releasepack: outer manifest has invalid archive_sha256 %q", m.ArchiveSHA256)
	}
	if m.ArchiveBytes <= 0 {
		return fmt.Errorf("releasepack: outer manifest has non-positive archive_bytes %d", m.ArchiveBytes)
	}
	return nil
}

func validateEmbeddedManifest(m Manifest) error {
	if err := validateCommonManifest(m); err != nil {
		return err
	}
	if m.ArchiveSHA256 != "" || m.ArchiveBytes != 0 {
		return errors.New("releasepack: embedded manifest must not set archive_sha256 or archive_bytes")
	}
	return nil
}

func verifyExtractedFilesAgainstManifest(m Manifest, extracted map[string]FileEntry) error {
	if len(m.Files) != len(extracted) {
		return fmt.Errorf("releasepack: extracted file count mismatch: got %d want %d", len(extracted), len(m.Files))
	}
	var sumBytes int64
	seen := make(map[string]struct{}, len(m.Files))
	hasIndexDB := false
	for _, want := range m.Files {
		if _, err := validateTarEntryPath(want.Path, false); err != nil {
			return fmt.Errorf("releasepack: invalid file entry path %q: %w", want.Path, err)
		}
		if want.Path == ManifestFileName {
			return fmt.Errorf("releasepack: manifest files list must not include %s", ManifestFileName)
		}
		if _, dup := seen[want.Path]; dup {
			return fmt.Errorf("releasepack: duplicate manifest file entry %q", want.Path)
		}
		seen[want.Path] = struct{}{}
		if !isSHA256Hex(want.SHA256) {
			return fmt.Errorf("releasepack: invalid sha256 for %q", want.Path)
		}
		got, ok := extracted[want.Path]
		if !ok {
			return fmt.Errorf("releasepack: expected file %q missing from archive", want.Path)
		}
		if got.Bytes != want.Bytes {
			return fmt.Errorf("releasepack: size mismatch for %q: got %d want %d", want.Path, got.Bytes, want.Bytes)
		}
		if !strings.EqualFold(got.SHA256, want.SHA256) {
			return fmt.Errorf("releasepack: sha256 mismatch for %q: got %s want %s", want.Path, got.SHA256, want.SHA256)
		}
		sumBytes += got.Bytes
		if want.Path == "treedb/index.db" {
			hasIndexDB = true
		}
	}
	if !hasIndexDB {
		return errors.New("releasepack: extracted archive missing treedb/index.db")
	}
	if sumBytes != m.UnpackedBytes {
		return fmt.Errorf("releasepack: unpacked_bytes mismatch: sum=%d manifest=%d", sumBytes, m.UnpackedBytes)
	}
	return nil
}

func verifyManifestParity(outer, embedded Manifest) error {
	if outer.FormatVersion != embedded.FormatVersion {
		return fmt.Errorf("releasepack: manifest format_version mismatch: outer=%d embedded=%d", outer.FormatVersion, embedded.FormatVersion)
	}
	if outer.PackKind != embedded.PackKind {
		return fmt.Errorf("releasepack: manifest pack_kind mismatch: outer=%q embedded=%q", outer.PackKind, embedded.PackKind)
	}
	if outer.SchemaVersion != embedded.SchemaVersion {
		return fmt.Errorf("releasepack: manifest schema_version mismatch: outer=%d embedded=%d", outer.SchemaVersion, embedded.SchemaVersion)
	}
	if outer.TreeDBRepoMCPVersion != embedded.TreeDBRepoMCPVersion {
		return fmt.Errorf("releasepack: manifest treedb_repo_mcp_version mismatch: outer=%q embedded=%q", outer.TreeDBRepoMCPVersion, embedded.TreeDBRepoMCPVersion)
	}
	if outer.GoMapModuleVersion != embedded.GoMapModuleVersion {
		return fmt.Errorf("releasepack: manifest gomap_module_version mismatch: outer=%q embedded=%q", outer.GoMapModuleVersion, embedded.GoMapModuleVersion)
	}
	if outer.Repo != embedded.Repo {
		return fmt.Errorf("releasepack: manifest repo mismatch: outer=%q embedded=%q", outer.Repo, embedded.Repo)
	}
	if outer.GitRef != embedded.GitRef {
		return fmt.Errorf("releasepack: manifest git_ref mismatch: outer=%q embedded=%q", outer.GitRef, embedded.GitRef)
	}
	if outer.Tag != embedded.Tag {
		return fmt.Errorf("releasepack: manifest tag mismatch: outer=%q embedded=%q", outer.Tag, embedded.Tag)
	}
	if outer.IndexedSHA != embedded.IndexedSHA {
		return fmt.Errorf("releasepack: manifest indexed_sha mismatch: outer=%q embedded=%q", outer.IndexedSHA, embedded.IndexedSHA)
	}
	if outer.BuiltAt != embedded.BuiltAt {
		return fmt.Errorf("releasepack: manifest built_at mismatch: outer=%q embedded=%q", outer.BuiltAt, embedded.BuiltAt)
	}
	if outer.DurabilityProfile != embedded.DurabilityProfile {
		return fmt.Errorf("releasepack: manifest durability_profile mismatch: outer=%q embedded=%q", outer.DurabilityProfile, embedded.DurabilityProfile)
	}
	if outer.WALExcluded != embedded.WALExcluded || !embedded.WALExcluded {
		return fmt.Errorf("releasepack: manifest wal_excluded mismatch: outer=%v embedded=%v", outer.WALExcluded, embedded.WALExcluded)
	}
	if outer.IndexOuterLeavesInVLog != embedded.IndexOuterLeavesInVLog {
		return fmt.Errorf("releasepack: manifest index_outer_leaves_in_vlog mismatch: outer=%v embedded=%v", outer.IndexOuterLeavesInVLog, embedded.IndexOuterLeavesInVLog)
	}
	if outer.FilesIndexed != embedded.FilesIndexed || outer.ChunksIndexed != embedded.ChunksIndexed || outer.SymbolsIndexed != embedded.SymbolsIndexed {
		return errors.New("releasepack: manifest index counts mismatch between outer and embedded")
	}
	if outer.EmbedPreset != embedded.EmbedPreset ||
		outer.EmbedProvider != embedded.EmbedProvider ||
		outer.EmbedModel != embedded.EmbedModel ||
		outer.EmbedDims != embedded.EmbedDims ||
		outer.EmbedFingerprint != embedded.EmbedFingerprint {
		return errors.New("releasepack: manifest embedding metadata mismatch between outer and embedded")
	}
	if outer.ArchiveName != embedded.ArchiveName {
		return fmt.Errorf("releasepack: manifest archive_name mismatch: outer=%q embedded=%q", outer.ArchiveName, embedded.ArchiveName)
	}
	if outer.UnpackedBytes != embedded.UnpackedBytes {
		return fmt.Errorf("releasepack: manifest unpacked_bytes mismatch: outer=%d embedded=%d", outer.UnpackedBytes, embedded.UnpackedBytes)
	}
	if len(outer.Files) != len(embedded.Files) {
		return fmt.Errorf("releasepack: manifest files length mismatch: outer=%d embedded=%d", len(outer.Files), len(embedded.Files))
	}
	for i := range outer.Files {
		if outer.Files[i] != embedded.Files[i] {
			return fmt.Errorf("releasepack: manifest files[%d] mismatch: outer=%+v embedded=%+v", i, outer.Files[i], embedded.Files[i])
		}
	}
	return nil
}

func validateTarEntryPath(rawName string, isDir bool) (string, error) {
	if rawName == "" {
		return "", errors.New("releasepack: empty tar entry path")
	}
	if strings.ContainsRune(rawName, 0) || strings.ContainsRune(rawName, '\\') {
		return "", fmt.Errorf("releasepack: unsafe tar entry path %q", rawName)
	}
	if strings.HasPrefix(rawName, "/") {
		return "", fmt.Errorf("releasepack: absolute tar entry path %q", rawName)
	}
	if len(rawName) >= 2 && rawName[1] == ':' {
		return "", fmt.Errorf("releasepack: drive-letter tar entry path %q", rawName)
	}
	trimmed := rawName
	if isDir {
		trimmed = strings.TrimSuffix(trimmed, "/")
	} else if strings.HasSuffix(rawName, "/") {
		return "", fmt.Errorf("releasepack: regular file entry %q ends with '/'", rawName)
	}
	if trimmed == "" {
		return "", fmt.Errorf("releasepack: unsafe tar entry path %q", rawName)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("releasepack: unsafe tar entry path %q", rawName)
		}
	}
	if path.Clean(trimmed) != trimmed {
		return "", fmt.Errorf("releasepack: non-canonical tar entry path %q", rawName)
	}

	if trimmed == ManifestFileName {
		if isDir {
			return "", fmt.Errorf("releasepack: %s must not be a directory", ManifestFileName)
		}
		return trimmed, nil
	}
	if trimmed == "treedb" {
		if !isDir {
			return "", errors.New("releasepack: treedb entry must be a directory")
		}
		return trimmed, nil
	}
	if strings.HasPrefix(trimmed, "treedb/") {
		relDB := strings.TrimPrefix(trimmed, "treedb/")
		if isExcludedDBPath(relDB, isDir) {
			return "", fmt.Errorf("releasepack: archive contains forbidden ephemeral entry %q", rawName)
		}
		return trimmed, nil
	}
	return "", fmt.Errorf("releasepack: tar entry %q outside allowed paths", rawName)
}

func safeJoinUnder(destClean, relSlash string) (string, error) {
	target := filepath.Join(destClean, filepath.FromSlash(relSlash))
	prefix := destClean + string(filepath.Separator)
	if !strings.HasPrefix(target, prefix) {
		return "", fmt.Errorf("releasepack: archive entry %q escapes destination", relSlash)
	}
	return target, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
