package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/jsoncodec"
)

type optionalBoolFlag struct {
	set bool
	val bool
}

func (f *optionalBoolFlag) String() string {
	if !f.set {
		return "auto"
	}
	return strconv.FormatBool(f.val)
}

func (f *optionalBoolFlag) Set(s string) error {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return err
	}
	f.val = v
	f.set = true
	return nil
}

func (f *optionalBoolFlag) IsBoolFlag() bool { return true }

func (f *optionalBoolFlag) ptr() *bool {
	if !f.set {
		return nil
	}
	v := f.val
	return &v
}

type formatOverrideFlag struct {
	overrides map[string]collections.DocumentFormat
}

func (f *formatOverrideFlag) String() string {
	if len(f.overrides) == 0 {
		return ""
	}
	keys := make([]string, 0, len(f.overrides))
	for k := range f.overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, f.overrides[k]))
	}
	return strings.Join(parts, ",")
}

func (f *formatOverrideFlag) Set(raw string) error {
	if f.overrides == nil {
		f.overrides = make(map[string]collections.DocumentFormat)
	}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		col, fmtStr, ok := strings.Cut(item, "=")
		col = strings.TrimSpace(col)
		fmtStr = strings.TrimSpace(fmtStr)
		if !ok || col == "" || fmtStr == "" {
			return fmt.Errorf("expected col=format, got %q", item)
		}
		f.overrides[col] = collections.DocumentFormat(fmtStr)
	}
	return nil
}

type dbExportSummary struct {
	DBDir            string           `json:"db_dir"`
	Out              string           `json:"out"`
	Compression      string           `json:"compression"`
	Collections      int              `json:"collections"`
	Documents        int64            `json:"documents"`
	BytesWritten     int64            `json:"bytes_written"`
	SHA256           string           `json:"sha256"`
	DurationMs       float64          `json:"duration_ms"`
	CollectionCounts map[string]int64 `json:"collection_counts,omitempty"`
}

type dbImportSummary struct {
	DBDir             string            `json:"db_dir"`
	In                string            `json:"in"`
	DurabilityProfile string            `json:"durability_profile"`
	Collections       int               `json:"collections"`
	Documents         int64             `json:"documents"`
	BytesRead         int64             `json:"bytes_read"`
	SHA256            string            `json:"sha256"`
	DurationMs        float64           `json:"duration_ms"`
	CollectionCounts  map[string]int64  `json:"collection_counts,omitempty"`
	CollectionFormats map[string]string `json:"collection_formats,omitempty"`
}

type dbMigrateSummary struct {
	DBDir                   string            `json:"db_dir"`
	BackupDir               string            `json:"backup_dir"`
	KeptJSONL               string            `json:"kept_jsonl,omitempty"`
	TargetFormat            string            `json:"target_format"`
	DurabilityProfile       string            `json:"durability_profile"`
	Collections             int               `json:"collections"`
	Documents               int64             `json:"documents"`
	SHA256                  string            `json:"sha256"`
	BeforeBytes             int64             `json:"before_bytes"`
	AfterBytes              int64             `json:"after_bytes"`
	SavedBytes              int64             `json:"saved_bytes"`
	SavedPct                float64           `json:"saved_pct"`
	ExportDurationMs        float64           `json:"export_duration_ms"`
	ImportDurationMs        float64           `json:"import_duration_ms"`
	TotalDurationMs         float64           `json:"total_duration_ms"`
	CollectionCounts        map[string]int64  `json:"collection_counts,omitempty"`
	CollectionFormatsBefore map[string]string `json:"collection_formats_before,omitempty"`
	CollectionFormatsAfter  map[string]string `json:"collection_formats_after,omitempty"`
}

func runDBCommand(args []string) error {
	if len(args) == 0 {
		dbUsage(os.Stderr)
		return errors.New("db subcommand required (export-jsonl, import-jsonl, migrate-format)")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "export-jsonl":
		return execDBExportJSONL(subArgs, os.Stdout, os.Stderr)
	case "import-jsonl":
		return execDBImportJSONL(subArgs, os.Stdin, os.Stdout, os.Stderr)
	case "migrate-format":
		return execDBMigrateFormat(subArgs, os.Stdout, os.Stderr)
	case "-h", "--help", "help":
		dbUsage(os.Stderr)
		return nil
	default:
		dbUsage(os.Stderr)
		return fmt.Errorf("unknown db subcommand %q (want export-jsonl, import-jsonl, or migrate-format)", sub)
	}
}

func dbUsage(w io.Writer) {
	fmt.Fprintf(w, `Usage:
  treedb-repo-mcp db <subcommand> [flags]

Subcommands:
  export-jsonl    Export TreeDB collections to a checksummed JSONL stream (.zst/.gz/.jsonl)
  import-jsonl    Import a JSONL stream into a TreeDB database (optionally converting document format)
  migrate-format  Safely export, stage-import, verify, and atomically swap a TreeDB database in place

Examples:
  treedb-repo-mcp db export-jsonl --db /path/to/control.db --out /tmp/control.jsonl.zst --compression zstd
  treedb-repo-mcp db import-jsonl --db /path/to/new.db --in /tmp/control.jsonl.zst --target-format template-v1
  treedb-repo-mcp db migrate-format --db /path/to/control.db --target-format template-v1
`)
}

func looksLikeTreeDBDir(dir string) bool {
	for _, marker := range []string{"maindb", "index.db", "durability_profile.json", "value_vlog", "leaf_vlog"} {
		if _, err := os.Stat(filepath.Join(dir, marker)); err == nil {
			return true
		}
	}
	return false
}

func resolveTreeDBDir(raw string, mustExist bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("--db directory is required")
	}
	cleaned := filepath.Clean(config.ExpandHomePath(trimmed))
	abs, err := filepath.Abs(cleaned)
	if err == nil {
		cleaned = abs
	}
	info, statErr := os.Stat(cleaned)
	if statErr != nil {
		if mustExist {
			return "", fmt.Errorf("stat db dir %q: %w", cleaned, statErr)
		}
		return cleaned, nil
	}
	if !info.IsDir() {
		return "", fmt.Errorf("db path %q is not a directory", cleaned)
	}
	if looksLikeTreeDBDir(cleaned) {
		return cleaned, nil
	}
	for _, sub := range []string{"treedb", "db"} {
		nested := filepath.Join(cleaned, sub)
		if nestedInfo, err := os.Stat(nested); err == nil && nestedInfo.IsDir() && looksLikeTreeDBDir(nested) {
			return nested, nil
		}
	}
	return cleaned, nil
}

func buildMigrationRWOptions(profile treedb.Profile, dbDir string) treedb.Options {
	opts := treedb.OptionsForSemantic(profile, dbDir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 512
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.ValueLog.Generational.Policy = treedb.ValueLogGenerationOff
	opts.LeafPageReadCacheEntries = 8192
	opts.ValueLog.GroupedFrameCacheEntries = 512
	opts.ValueLog.GroupedFrameCacheMaxBytes = 16 << 20
	return opts
}

func openTreeDBRO(dbDir string) (*backenddb.DB, func() error, error) {
	opts := treedb.Options{
		Dir:                      dbDir,
		ReadOnly:                 true,
		DisableBackgroundPrune:   true,
		LeafPageReadCacheEntries: 8192,
	}
	opts.ValueLog.GroupedFrameCacheEntries = 512
	opts.ValueLog.GroupedFrameCacheMaxBytes = 16 << 20
	return treedb.OpenBackendWithCachedLeafLog(opts)
}

func openTreeDBRW(dbDir string, profile treedb.Profile) (*backenddb.DB, func() error, error) {
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create db dir %q: %w", dbDir, err)
	}
	opts := buildMigrationRWOptions(profile, dbDir)
	return treedb.OpenBackendWithCachedLeafLog(opts)
}

func parseDurabilityProfile(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", config.DurabilityProfileAuto:
		return config.DurabilityProfileAuto, nil
	case config.DurabilityProfileCommandWALDurable:
		return config.DurabilityProfileCommandWALDurable, nil
	case config.DurabilityProfileNoWALFast:
		return config.DurabilityProfileNoWALFast, nil
	default:
		return "", fmt.Errorf("unsupported --durability-profile %q (want auto, command_wal_durable, or no_wal_fast)", raw)
	}
}

func inferExportCompression(explicit, outPath string) collections.JSONLCompression {
	c := strings.ToLower(strings.TrimSpace(explicit))
	if c != "" {
		return collections.JSONLCompression(c)
	}
	low := strings.ToLower(strings.TrimSpace(outPath))
	switch {
	case strings.HasSuffix(low, ".zst"), strings.HasSuffix(low, ".zstd"):
		return collections.JSONLCompressionZstd
	case strings.HasSuffix(low, ".gz"):
		return collections.JSONLCompressionGzip
	default:
		return collections.JSONLCompressionNone
	}
}

func execDBExportJSONL(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("db export-jsonl", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dbPath := fs.String("db", "", "TreeDB directory (or parent store/control dir containing db/)")
	var outPath string
	fs.StringVar(&outPath, "out", "-", "Output JSONL path ('-' for stdout)")
	fs.StringVar(&outPath, "output", "-", "Alias for --out")
	compression := fs.String("compression", "", "Stream compression: zstd|gzip|none (default: inferred from --out extension, else none)")
	collectionsCSV := fs.String("collections", "", "Comma-separated collection names to export (empty = all)")
	bufferSize := fs.Int("buffer-size", 256*1024, "Buffered output size in bytes")
	rw := fs.Bool("rw", false, "Open source DB read-write (needed only if WAL replay/recovery is required)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	srcDir, err := resolveTreeDBDir(*dbPath, true)
	if err != nil {
		return err
	}

	var selectedCols []string
	if strings.TrimSpace(*collectionsCSV) != "" {
		for _, part := range strings.Split(*collectionsCSV, ",") {
			if name := strings.TrimSpace(part); name != "" {
				selectedCols = append(selectedCols, name)
			}
		}
	}

	var backend *backenddb.DB
	var cleanup func() error
	if *rw {
		profile := detectPersistedProfile(srcDir)
		backend, cleanup, err = openTreeDBRW(srcDir, profile)
	} else {
		backend, cleanup, err = openTreeDBRO(srcDir)
	}
	if err != nil {
		return fmt.Errorf("open db %q: %w", srcDir, err)
	}
	defer func() { _ = cleanup() }()

	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	comp := inferExportCompression(*compression, outPath)
	var writer io.Writer = stdout
	var outFile *os.File
	if outPath != "-" {
		cleanOut := config.ExpandHomePath(outPath)
		if parent := filepath.Dir(cleanOut); parent != "" && parent != "." {
			if mkErr := os.MkdirAll(parent, 0o755); mkErr != nil {
				return fmt.Errorf("create output dir %q: %w", parent, mkErr)
			}
		}
		f, err := os.Create(cleanOut)
		if err != nil {
			return fmt.Errorf("create output %q: %w", cleanOut, err)
		}
		outFile = f
		writer = f
	}

	stats, exportErr := collections.ExportManagerJSONL(mgr, writer, collections.ExportJSONLOptions{
		Collections: selectedCols,
		Compression: comp,
		BufferSize:  *bufferSize,
	})
	if outFile != nil {
		if closeErr := outFile.Close(); closeErr != nil && exportErr == nil {
			exportErr = closeErr
		}
	}
	if exportErr != nil {
		return exportErr
	}

	summary := dbExportSummary{
		DBDir:            srcDir,
		Out:              outPath,
		Compression:      string(comp),
		Collections:      stats.Collections,
		Documents:        stats.Documents,
		BytesWritten:     stats.BytesWritten,
		SHA256:           stats.SHA256,
		DurationMs:       float64(stats.Duration.Microseconds()) / 1000.0,
		CollectionCounts: stats.CollectionCounts,
	}
	if outPath == "-" {
		fmt.Fprintf(stderr, "exported collections=%d documents=%d bytes=%d sha256=%s duration=%s\n",
			stats.Collections, stats.Documents, stats.BytesWritten, stats.SHA256, stats.Duration)
		return nil
	}
	b, err := jsoncodec.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, string(b))
	return err
}

func detectPersistedProfile(dbDir string) treedb.Profile {
	persisted, hasPersisted, err := backenddb.LoadPersistedDurabilityProfile(dbDir)
	if err == nil && hasPersisted && string(persisted) == string(treedb.ProfileCommandWALDurable) {
		return treedb.ProfileCommandWALDurable
	}
	return treedb.ProfileNoWALFast
}

func isCommandWALRequiredErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "command wal") || strings.Contains(msg, "commandwal") || strings.Contains(msg, "command_wal")
}

func isDirEmptyOrMissing(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return os.IsNotExist(err)
	}
	return len(entries) == 0
}

func execDBImportJSONL(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("db import-jsonl", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dbPath := fs.String("db", "", "Target TreeDB directory")
	var inPath string
	fs.StringVar(&inPath, "in", "-", "Input JSONL path ('-' for stdin)")
	fs.StringVar(&inPath, "input", "-", "Alias for --in")
	compression := fs.String("compression", "", "Input compression override: auto(empty)|zstd|gzip|none")
	targetFormat := fs.String("target-format", "", "Target document format: template-v1|json|bson (empty = preserve source)")
	var formatOverrides formatOverrideFlag
	fs.Var(&formatOverrides, "format-override", "Per-collection format override col=fmt (repeatable or comma-separated)")
	var preserveBSON optionalBoolFlag
	fs.Var(&preserveBSON, "preserve-bson", "Keep BSON collections in BSON format when --target-format is set (default true)")
	var preserveTypedStorage optionalBoolFlag
	fs.Var(&preserveTypedStorage, "preserve-typed-storage", "Keep typed-storage/ColumnStore collections on source format when --target-format=template-v1 (default true)")
	fs.Var(&preserveTypedStorage, "preserve-column-store", "Alias for --preserve-typed-storage")
	batchSize := fs.Int("batch-size", 2048, "Insert batch size per collection")
	allowOverwrite := fs.Bool("allow-overwrite", false, "Allow importing into existing non-empty target collections")
	var rebuildVectorIndexes optionalBoolFlag
	fs.Var(&rebuildVectorIndexes, "rebuild-vector-indexes", "Rebuild declared vector indexes after import (default true)")
	var flushAndCheckpoint optionalBoolFlag
	fs.Var(&flushAndCheckpoint, "flush-and-checkpoint", "Flush all collections and checkpoint storage before returning (default true)")
	durabilityFlag := fs.String("durability-profile", config.DurabilityProfileAuto, "TreeDB durability profile: auto|command_wal_durable|no_wal_fast")
	if err := fs.Parse(args); err != nil {
		return err
	}

	dstDir, err := resolveTreeDBDir(*dbPath, false)
	if err != nil {
		return err
	}
	durMode, err := parseDurabilityProfile(*durabilityFlag)
	if err != nil {
		return err
	}

	wasFresh := isDirEmptyOrMissing(dstDir)
	profile := treedb.ProfileNoWALFast
	switch durMode {
	case config.DurabilityProfileCommandWALDurable:
		profile = treedb.ProfileCommandWALDurable
	case config.DurabilityProfileNoWALFast:
		profile = treedb.ProfileNoWALFast
	default:
		profile = detectPersistedProfile(dstDir)
	}

	importOpts := collections.ImportJSONLOptions{
		TargetDocumentFormat:      collections.DocumentFormat(strings.TrimSpace(*targetFormat)),
		CollectionFormatOverrides: formatOverrides.overrides,
		PreserveBSON:              preserveBSON.ptr(),
		PreserveTypedStorage:      preserveTypedStorage.ptr(),
		Compression:               collections.JSONLCompression(strings.ToLower(strings.TrimSpace(*compression))),
		BatchSize:                 *batchSize,
		AllowOverwrite:            *allowOverwrite,
		RebuildVectorIndexes:      rebuildVectorIndexes.ptr(),
		FlushAndCheckpoint:        flushAndCheckpoint.ptr(),
	}

	runOnce := func(p treedb.Profile) (collections.ImportJSONLStats, error) {
		var reader io.Reader = stdin
		var inFile *os.File
		if inPath != "-" {
			f, err := os.Open(config.ExpandHomePath(inPath))
			if err != nil {
				return collections.ImportJSONLStats{}, fmt.Errorf("open input %q: %w", inPath, err)
			}
			inFile = f
			reader = f
			defer func() { _ = inFile.Close() }()
		}
		backend, cleanup, err := openTreeDBRW(dstDir, p)
		if err != nil {
			return collections.ImportJSONLStats{}, fmt.Errorf("open target db %q: %w", dstDir, err)
		}
		mgr := collections.NewCollectionManager(backend)
		stats, impErr := collections.ImportManagerJSONL(mgr, reader, importOpts)
		closeErr := errors.Join(mgr.Close(), cleanup())
		if impErr != nil {
			return stats, impErr
		}
		if closeErr != nil {
			return stats, closeErr
		}
		return stats, nil
	}

	stats, err := runOnce(profile)
	// When importing a file into a fresh directory with --durability-profile=auto,
	// automatically promote to ProfileCommandWALDurable if the stream contains a
	// typed-storage (ColumnStore) collection that requires CommandWAL.
	if err != nil && durMode == config.DurabilityProfileAuto && wasFresh && inPath != "-" && profile != treedb.ProfileCommandWALDurable && isCommandWALRequiredErr(err) {
		if rmErr := os.RemoveAll(dstDir); rmErr == nil {
			profile = treedb.ProfileCommandWALDurable
			stats, err = runOnce(profile)
		}
	}
	if err != nil {
		return err
	}

	formats := make(map[string]string, len(stats.CollectionFormats))
	for k, v := range stats.CollectionFormats {
		formats[k] = string(v)
	}
	summary := dbImportSummary{
		DBDir:             dstDir,
		In:                inPath,
		DurabilityProfile: string(profile),
		Collections:       stats.Collections,
		Documents:         stats.Documents,
		BytesRead:         stats.BytesRead,
		SHA256:            stats.SHA256,
		DurationMs:        float64(stats.Duration.Microseconds()) / 1000.0,
		CollectionCounts:  stats.CollectionCounts,
		CollectionFormats: formats,
	}
	b, err := jsoncodec.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, string(b))
	return err
}

func execDBMigrateFormat(args []string, stdout, stderr io.Writer) error {
	totalStart := time.Now()

	fs := flag.NewFlagSet("db migrate-format", flag.ContinueOnError)
	fs.SetOutput(stderr)

	dbPath := fs.String("db", "", "TreeDB directory (or parent store/control dir containing db/)")
	targetFormatRaw := fs.String("target-format", string(collections.DocumentFormatTemplateV1), "Target document format: template-v1|json")
	compressionRaw := fs.String("compression", string(collections.JSONLCompressionZstd), "Intermediate JSONL stream compression: zstd|gzip|none")
	var formatOverrides formatOverrideFlag
	fs.Var(&formatOverrides, "format-override", "Per-collection format override col=fmt (repeatable or comma-separated)")
	var preserveBSON optionalBoolFlag
	fs.Var(&preserveBSON, "preserve-bson", "Keep BSON collections in BSON format (default true)")
	var preserveTypedStorage optionalBoolFlag
	fs.Var(&preserveTypedStorage, "preserve-typed-storage", "Keep typed-storage/ColumnStore collections on source format when --target-format=template-v1 (default true)")
	fs.Var(&preserveTypedStorage, "preserve-column-store", "Alias for --preserve-typed-storage")
	batchSize := fs.Int("batch-size", 2048, "Insert batch size per collection")
	backupDirFlag := fs.String("backup-dir", "", "Optional directory in which to place the timestamped pre-migration backup (default: sibling <db>.bak.<timestamp>)")
	keepJSONLFlag := fs.String("keep-jsonl", "", "Optional path to retain the exported JSONL file after migration")
	durabilityFlag := fs.String("durability-profile", config.DurabilityProfileAuto, "Target TreeDB durability profile: auto|command_wal_durable|no_wal_fast")
	rwSource := fs.Bool("rw-source", false, "Open source DB read-write before export (needed only if WAL replay/recovery is required)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	targetFormat := collections.DocumentFormat(strings.TrimSpace(*targetFormatRaw))
	switch targetFormat {
	case collections.DocumentFormatTemplateV1, collections.DocumentFormatJSON:
	default:
		return fmt.Errorf("unsupported --target-format %q (want %q or %q)", targetFormat, collections.DocumentFormatTemplateV1, collections.DocumentFormatJSON)
	}
	comp := collections.JSONLCompression(strings.ToLower(strings.TrimSpace(*compressionRaw)))
	switch comp {
	case collections.JSONLCompressionZstd, collections.JSONLCompressionGzip, collections.JSONLCompressionNone:
	default:
		return fmt.Errorf("unsupported --compression %q (want zstd, gzip, or none)", comp)
	}
	durMode, err := parseDurabilityProfile(*durabilityFlag)
	if err != nil {
		return err
	}

	srcDir, err := resolveTreeDBDir(*dbPath, true)
	if err != nil {
		return err
	}
	parentDir := filepath.Dir(srcDir)
	baseName := filepath.Base(srcDir)
	ts := time.Now().UTC().Format("20060102T150405.000000000Z")

	beforeBytes := dirSizeBytes(srcDir)
	srcProfile := detectPersistedProfile(srcDir)

	// Step 1: Open source DB cleanly, inspect source collection schemas, export
	// to JSONL, and close source DB before staging.
	jsonlPath := strings.TrimSpace(*keepJSONLFlag)
	deleteJSONLOnReturn := false
	if jsonlPath == "" {
		ext := ".jsonl"
		switch comp {
		case collections.JSONLCompressionZstd:
			ext = ".jsonl.zst"
		case collections.JSONLCompressionGzip:
			ext = ".jsonl.gz"
		}
		jsonlPath = filepath.Join(parentDir, fmt.Sprintf(".%s.migrate.%s%s", baseName, ts, ext))
		deleteJSONLOnReturn = true
	} else {
		jsonlPath = config.ExpandHomePath(jsonlPath)
		if dir := filepath.Dir(jsonlPath); dir != "" && dir != "." {
			if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
				return fmt.Errorf("create --keep-jsonl dir %q: %w", dir, mkErr)
			}
		}
	}
	if deleteJSONLOnReturn {
		defer func() { _ = os.Remove(jsonlPath) }()
	}

	srcFormats := make(map[string]collections.DocumentFormat)
	srcHasTypedStorage := make(map[string]bool)
	anyTypedStorage := false

	var expStats collections.ExportJSONLStats
	if err := func() error {
		var backend *backenddb.DB
		var cleanup func() error
		var openErr error
		if *rwSource {
			backend, cleanup, openErr = openTreeDBRW(srcDir, srcProfile)
		} else {
			backend, cleanup, openErr = openTreeDBRO(srcDir)
		}
		if openErr != nil {
			return fmt.Errorf("open source db %q: %w", srcDir, openErr)
		}
		mgr := collections.NewCollectionManager(backend)
		defer func() {
			_ = mgr.Close()
			_ = cleanup()
		}()

		metas, lErr := mgr.ListCollections()
		if lErr != nil {
			return fmt.Errorf("list source collections: %w", lErr)
		}
		for _, meta := range metas {
			name := meta.Name
			fmtVal := meta.Options.DocumentFormat
			if fmtVal == "" {
				fmtVal = collections.DocumentFormatJSON
			}
			srcFormats[name] = fmtVal
			if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
				srcHasTypedStorage[name] = true
				anyTypedStorage = true
			}
		}

		outFile, cErr := os.Create(jsonlPath)
		if cErr != nil {
			return fmt.Errorf("create temp jsonl %q: %w", jsonlPath, cErr)
		}
		var exportErr error
		expStats, exportErr = collections.ExportManagerJSONL(mgr, outFile, collections.ExportJSONLOptions{
			Compression: comp,
		})
		if closeErr := outFile.Close(); closeErr != nil && exportErr == nil {
			exportErr = closeErr
		}
		if exportErr != nil {
			return fmt.Errorf("export source db: %w", exportErr)
		}
		return nil
	}(); err != nil {
		return err
	}

	// Select staging durability profile (preserving CommandWAL if source used it
	// or if any collection has typed storage / ColumnStore).
	targetProfile := srcProfile
	switch durMode {
	case config.DurabilityProfileCommandWALDurable:
		targetProfile = treedb.ProfileCommandWALDurable
	case config.DurabilityProfileNoWALFast:
		if anyTypedStorage {
			return errors.New("cannot use --durability-profile=no_wal_fast when source contains typed-storage/ColumnStore collections")
		}
		targetProfile = treedb.ProfileNoWALFast
	default:
		if anyTypedStorage {
			targetProfile = treedb.ProfileCommandWALDurable
		}
	}

	// Step 2: Create fresh staging DB dir on the SAME filesystem and import.
	stagingDir := filepath.Join(parentDir, fmt.Sprintf("%s.migrating.%s", baseName, ts))
	keepStaging := false
	defer func() {
		if !keepStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	trueVal := true
	preserveBSONPtr := preserveBSON.ptr()
	if preserveBSONPtr == nil {
		preserveBSONPtr = &trueVal
	}
	preserveTypedPtr := preserveTypedStorage.ptr()
	if preserveTypedPtr == nil {
		preserveTypedPtr = &trueVal
	}

	var impStats collections.ImportJSONLStats
	if err := func() error {
		inFile, oErr := os.Open(jsonlPath)
		if oErr != nil {
			return fmt.Errorf("open temp jsonl %q: %w", jsonlPath, oErr)
		}
		defer func() { _ = inFile.Close() }()

		backend, cleanup, openErr := openTreeDBRW(stagingDir, targetProfile)
		if openErr != nil {
			return fmt.Errorf("open staging db %q: %w", stagingDir, openErr)
		}
		mgr := collections.NewCollectionManager(backend)
		var impErr error
		impStats, impErr = collections.ImportManagerJSONL(mgr, inFile, collections.ImportJSONLOptions{
			TargetDocumentFormat:      targetFormat,
			CollectionFormatOverrides: formatOverrides.overrides,
			PreserveBSON:              preserveBSONPtr,
			PreserveTypedStorage:      preserveTypedPtr,
			Compression:               comp,
			BatchSize:                 *batchSize,
			AllowOverwrite:            false,
			RebuildVectorIndexes:      &trueVal,
			FlushAndCheckpoint:        &trueVal,
		})
		closeErr := errors.Join(mgr.Close(), cleanup())
		if impErr != nil {
			return fmt.Errorf("import into staging db: %w", impErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close staging db: %w", closeErr)
		}
		return nil
	}(); err != nil {
		return err
	}

	if impStats.SHA256 != expStats.SHA256 {
		return fmt.Errorf("sha256 mismatch between export (%s) and import (%s)", expStats.SHA256, impStats.SHA256)
	}
	if impStats.Collections != expStats.Collections || impStats.Documents != expStats.Documents {
		return fmt.Errorf("count mismatch between export (cols=%d docs=%d) and import (cols=%d docs=%d)",
			expStats.Collections, expStats.Documents, impStats.Collections, impStats.Documents)
	}

	// Step 3: Reopen staging DB fresh read-only and verify EVERY collection's
	// exact document count and persisted DocumentFormat.
	verifiedFormats := make(map[string]string, len(srcFormats))
	if err := func() error {
		backend, cleanup, openErr := openTreeDBRO(stagingDir)
		if openErr != nil {
			return fmt.Errorf("reopen staging db %q for verification: %w", stagingDir, openErr)
		}
		mgr := collections.NewCollectionManager(backend)
		defer func() {
			_ = mgr.Close()
			_ = cleanup()
		}()

		reopenedNames, lErr := mgr.ListCollections()
		if lErr != nil {
			return fmt.Errorf("list staging collections: %w", lErr)
		}
		if len(reopenedNames) != len(srcFormats) {
			return fmt.Errorf("staging collection count %d != source collection count %d", len(reopenedNames), len(srcFormats))
		}
		for name, srcFmt := range srcFormats {
			col, oErr := mgr.OpenCollection(name)
			if oErr != nil {
				return fmt.Errorf("verify staging collection %q: %w", name, oErr)
			}
			gotCount, cErr := countCollectionDocsExact(col)
			if cErr != nil {
				return fmt.Errorf("count staging collection %q: %w", name, cErr)
			}
			wantCount := expStats.CollectionCounts[name]
			if gotCount != wantCount {
				return fmt.Errorf("collection %q doc count mismatch after reopen: got %d, want %d", name, gotCount, wantCount)
			}
			meta := col.Meta()
			gotFmt := meta.Options.DocumentFormat
			if gotFmt == "" {
				gotFmt = collections.DocumentFormatJSON
			}
			wantFmt := expectedMigratedFormat(name, srcFmt, srcHasTypedStorage[name], targetFormat, formatOverrides.overrides, *preserveBSONPtr, *preserveTypedPtr)
			if gotFmt != wantFmt {
				return fmt.Errorf("collection %q format mismatch after reopen: got %q, want %q", name, gotFmt, wantFmt)
			}
			verifiedFormats[name] = string(gotFmt)
		}
		return nil
	}(); err != nil {
		return err
	}

	afterBytes := dirSizeBytes(stagingDir)

	// Step 4: Move original <db> -> timestamped backup and atomically rename
	// staging dir -> <db>. Roll back immediately if the second rename fails.
	backupPath := filepath.Join(parentDir, fmt.Sprintf("%s.bak.%s", baseName, ts))
	if bd := strings.TrimSpace(*backupDirFlag); bd != "" {
		cleanBackupRoot := config.ExpandHomePath(bd)
		if mkErr := os.MkdirAll(cleanBackupRoot, 0o755); mkErr != nil {
			return fmt.Errorf("create --backup-dir %q: %w", cleanBackupRoot, mkErr)
		}
		backupPath = filepath.Join(cleanBackupRoot, fmt.Sprintf("%s.bak.%s", baseName, ts))
	}

	if err := os.Rename(srcDir, backupPath); err != nil {
		return fmt.Errorf("move original db %q to backup %q: %w", srcDir, backupPath, err)
	}
	if err := os.Rename(stagingDir, srcDir); err != nil {
		rollbackErr := os.Rename(backupPath, srcDir)
		if rollbackErr != nil {
			return fmt.Errorf("swap staging db %q -> %q failed (%v) AND rollback %q -> %q failed (%v)", stagingDir, srcDir, err, backupPath, srcDir, rollbackErr)
		}
		return fmt.Errorf("swap staging db %q -> %q failed (original db restored): %w", stagingDir, srcDir, err)
	}
	keepStaging = true

	beforeFormats := make(map[string]string, len(srcFormats))
	for k, v := range srcFormats {
		beforeFormats[k] = string(v)
	}
	savedBytes := beforeBytes - afterBytes
	var savedPct float64
	if beforeBytes > 0 {
		savedPct = float64(savedBytes) * 100.0 / float64(beforeBytes)
	}
	summary := dbMigrateSummary{
		DBDir:                   srcDir,
		BackupDir:               backupPath,
		TargetFormat:            string(targetFormat),
		DurabilityProfile:       string(targetProfile),
		Collections:             impStats.Collections,
		Documents:               impStats.Documents,
		SHA256:                  impStats.SHA256,
		BeforeBytes:             beforeBytes,
		AfterBytes:              afterBytes,
		SavedBytes:              savedBytes,
		SavedPct:                savedPct,
		ExportDurationMs:        float64(expStats.Duration.Microseconds()) / 1000.0,
		ImportDurationMs:        float64(impStats.Duration.Microseconds()) / 1000.0,
		TotalDurationMs:         float64(time.Since(totalStart).Microseconds()) / 1000.0,
		CollectionCounts:        impStats.CollectionCounts,
		CollectionFormatsBefore: beforeFormats,
		CollectionFormatsAfter:  verifiedFormats,
	}
	if !deleteJSONLOnReturn {
		summary.KeptJSONL = jsonlPath
	}

	b, err := jsoncodec.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, string(b))
	return err
}

func expectedMigratedFormat(
	name string,
	srcFmt collections.DocumentFormat,
	hasTypedStorage bool,
	targetFmt collections.DocumentFormat,
	overrides map[string]collections.DocumentFormat,
	preserveBSON bool,
	preserveTypedStorage bool,
) collections.DocumentFormat {
	if ov, ok := overrides[name]; ok && ov != "" {
		return ov
	}
	if srcFmt == collections.DocumentFormatBSON && preserveBSON {
		return collections.DocumentFormatBSON
	}
	if hasTypedStorage && targetFmt == collections.DocumentFormatTemplateV1 && preserveTypedStorage {
		return srcFmt
	}
	if targetFmt != "" {
		return targetFmt
	}
	return srcFmt
}

func countCollectionDocsExact(col *collections.Collection) (int64, error) {
	var total int64
	var afterID []byte
	const pageSize = 4096
	for {
		var lastID []byte
		more, err := col.ScanDocumentsAfterFunc(afterID, pageSize, func(rec collections.DocumentRecord) (bool, error) {
			lastID = append(lastID[:0], rec.ID...)
			total++
			return true, nil
		})
		if err != nil {
			return 0, err
		}
		if !more || len(lastID) == 0 {
			return total, nil
		}
		afterID = append(afterID[:0], lastID...)
	}
}

func dirSizeBytes(dir string) int64 {
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}
