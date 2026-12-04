package extract

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	// RichDocExtractorVersion identifies the built-in pure-Go rich document
	// extractor version persisted on RepoFileMeta.ExtractorVersion.
	RichDocExtractorVersion = "richdoc-v1"

	// DefaultRichDocMaxInputBytes caps input file size (128 MiB).
	DefaultRichDocMaxInputBytes int64 = 128 << 20
	// DefaultRichDocMaxZipEntries caps the number of entries inside a ZIP archive.
	DefaultRichDocMaxZipEntries = 4096
	// DefaultRichDocMaxZipEntryBytes caps decompressed bytes per ZIP entry (16 MiB).
	DefaultRichDocMaxZipEntryBytes int64 = 16 << 20
	// DefaultRichDocMaxZipTotalBytes caps cumulative decompressed bytes per archive (32 MiB).
	DefaultRichDocMaxZipTotalBytes int64 = 32 << 20
)

var (
	ole2MagicHeader       = []byte{0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1}
	utf16EncryptedPackage = []byte("E\x00n\x00c\x00r\x00y\x00p\x00t\x00e\x00d\x00P\x00a\x00c\x00k\x00a\x00g\x00e\x00")
	utf16EncryptionInfo   = []byte("E\x00n\x00c\x00r\x00y\x00p\x00t\x00i\x00o\x00n\x00I\x00n\x00f\x00o\x00")
)

// RichDocExtractor implements PDFExtractor for pure-Go extraction of non-PDF
// rich documents (.docx, .xlsx, .pptx, .html/.htm, .epub) using only the Go
// standard library with strict zip-bomb and memory caps.
type RichDocExtractor struct {
	MaxInputBytes    int64
	MaxZipEntries    int
	MaxZipEntryBytes int64
	MaxZipTotalBytes int64
}

// NewRichDocExtractor returns a RichDocExtractor with default security caps.
func NewRichDocExtractor() *RichDocExtractor {
	return &RichDocExtractor{}
}

func (e *RichDocExtractor) Name() string    { return "richdoc" }
func (e *RichDocExtractor) Version() string { return RichDocExtractorVersion }

func (e *RichDocExtractor) effectiveMaxInputBytes() int64 {
	if e != nil && e.MaxInputBytes > 0 {
		return e.MaxInputBytes
	}
	return DefaultRichDocMaxInputBytes
}

func (e *RichDocExtractor) effectiveMaxZipEntries() int {
	if e != nil && e.MaxZipEntries > 0 {
		return e.MaxZipEntries
	}
	return DefaultRichDocMaxZipEntries
}

func (e *RichDocExtractor) effectiveMaxZipEntryBytes() int64 {
	if e != nil && e.MaxZipEntryBytes > 0 {
		return e.MaxZipEntryBytes
	}
	return DefaultRichDocMaxZipEntryBytes
}

func (e *RichDocExtractor) effectiveMaxZipTotalBytes() int64 {
	if e != nil && e.MaxZipTotalBytes > 0 {
		return e.MaxZipTotalBytes
	}
	return DefaultRichDocMaxZipTotalBytes
}

// Extract inspects docPath by extension and extracts normalized pages and
// outline metadata into an ExtractedDoc.
func (e *RichDocExtractor) Extract(ctx context.Context, docPath string, opts ExtractOptions) (doc *ExtractedDoc, err error) {
	defer func() {
		if r := recover(); r != nil {
			doc = nil
			err = fmt.Errorf("%w: panic during rich document extraction: %v", ErrCorruptRichDoc, r)
		}
	}()

	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	info, err := os.Stat(docPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: path is not a regular file", ErrCorruptRichDoc)
	}
	if info.Size() == 0 {
		return nil, ErrEmptyRichDoc
	}
	maxInput := e.effectiveMaxInputBytes()
	if info.Size() > maxInput {
		return nil, fmt.Errorf("%w: input size %d exceeds cap %d", ErrRichDocLimitExceeded, info.Size(), maxInput)
	}

	ext := strings.ToLower(filepath.Ext(docPath))
	switch ext {
	case ".docx":
		doc, err = e.extractDOCX(ctx, docPath, opts)
	case ".xlsx":
		doc, err = e.extractXLSX(ctx, docPath, opts)
	case ".pptx":
		doc, err = e.extractPPTX(ctx, docPath, opts)
	case ".html", ".htm":
		doc, err = e.extractHTMLFile(ctx, docPath, opts)
	case ".epub":
		doc, err = e.extractEPUB(ctx, docPath, opts)
	default:
		return nil, fmt.Errorf("%w: unsupported rich document extension %q", ErrCorruptRichDoc, ext)
	}
	if err != nil {
		return nil, err
	}
	if doc == nil || len(doc.Pages) == 0 {
		return nil, ErrEmptyRichDoc
	}

	// Normalize each page individually without PDF running-header stripping
	// so multi-sheet spreadsheets and slide decks retain repeated headers.
	for i := range doc.Pages {
		doc.Pages[i].Text = NormalizePageText(doc.Pages[i].Text)
		if doc.Pages[i].PageNum <= 0 {
			doc.Pages[i].PageNum = i + 1
		}
	}
	EnforceExtractCaps(doc, opts)

	hasText := false
	for _, p := range doc.Pages {
		if strings.TrimSpace(p.Text) != "" {
			hasText = true
			break
		}
	}
	if !hasText {
		return nil, ErrEmptyRichDoc
	}

	doc.Title = strings.TrimSpace(doc.Title)
	doc.Author = strings.TrimSpace(doc.Author)
	doc.PageCount = len(doc.Pages)
	if len(doc.Outline) > 0 {
		pruned := doc.Outline[:0]
		for _, node := range doc.Outline {
			if node.Page >= 1 && node.Page <= doc.PageCount {
				pruned = append(pruned, node)
			}
		}
		doc.Outline = pruned
	}
	doc.ExtractorVersion = e.Version()
	doc.ExtractionQuality = "richdoc_ok"
	return doc, nil
}

// boundedZipReader wraps archive/zip.ReadCloser with strict entry-count,
// per-entry decompressed size, cumulative decompressed size, and encryption
// enforcement.
type boundedZipReader struct {
	rc            *zip.ReadCloser
	entries       map[string]*zip.File
	entriesLower  map[string]*zip.File
	maxEntryBytes int64
	maxTotalBytes int64
	totalRead     int64
}

func openBoundedZip(docPath string, maxEntries int, maxEntryBytes, maxTotalBytes int64) (*boundedZipReader, error) {
	if err := checkEncryptedOLE2(docPath); err != nil {
		return nil, err
	}
	rc, err := zip.OpenReader(docPath)
	if err != nil {
		return nil, fmt.Errorf("%w: open zip archive: %v", ErrCorruptRichDoc, err)
	}
	if len(rc.File) > maxEntries {
		_ = rc.Close()
		return nil, fmt.Errorf("%w: zip entry count %d exceeds cap %d", ErrRichDocLimitExceeded, len(rc.File), maxEntries)
	}

	entries := make(map[string]*zip.File, len(rc.File))
	entriesLower := make(map[string]*zip.File, len(rc.File))
	for _, f := range rc.File {
		if f.Flags&0x1 != 0 {
			_ = rc.Close()
			return nil, fmt.Errorf("%w: encrypted zip entry %q", ErrEncryptedRichDoc, f.Name)
		}
		clean := cleanZipEntryName(f.Name)
		if clean == "" {
			continue
		}
		entries[clean] = f
		entriesLower[strings.ToLower(clean)] = f
	}
	return &boundedZipReader{
		rc:            rc,
		entries:       entries,
		entriesLower:  entriesLower,
		maxEntryBytes: maxEntryBytes,
		maxTotalBytes: maxTotalBytes,
	}, nil
}

func (z *boundedZipReader) Close() error {
	if z == nil || z.rc == nil {
		return nil
	}
	return z.rc.Close()
}

func (z *boundedZipReader) lookup(name string) *zip.File {
	clean := cleanZipEntryName(name)
	if clean == "" {
		return nil
	}
	if f, ok := z.entries[clean]; ok {
		return f
	}
	return z.entriesLower[strings.ToLower(clean)]
}

func (z *boundedZipReader) has(name string) bool {
	return z.lookup(name) != nil
}

func (z *boundedZipReader) readEntry(ctx context.Context, name string) ([]byte, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	f := z.lookup(name)
	if f == nil {
		return nil, false, nil
	}
	if f.Flags&0x1 != 0 {
		return nil, true, fmt.Errorf("%w: encrypted zip entry %q", ErrEncryptedRichDoc, f.Name)
	}
	remTotal := z.maxTotalBytes - z.totalRead
	if remTotal <= 0 {
		return nil, true, fmt.Errorf("%w: cumulative zip decompressed bytes exceed cap %d", ErrRichDocLimitExceeded, z.maxTotalBytes)
	}
	limit := z.maxEntryBytes
	if remTotal < limit {
		limit = remTotal
	}
	r, err := f.Open()
	if err != nil {
		if errors.Is(err, zip.ErrAlgorithm) {
			return nil, true, fmt.Errorf("%w: unsupported compression in %q: %v", ErrCorruptRichDoc, f.Name, err)
		}
		return nil, true, fmt.Errorf("%w: open zip entry %q: %v", ErrCorruptRichDoc, f.Name, err)
	}
	defer func() { _ = r.Close() }()

	data, readErr := io.ReadAll(io.LimitReader(r, limit+1))
	if readErr != nil {
		return nil, true, fmt.Errorf("%w: read zip entry %q: %v", ErrCorruptRichDoc, f.Name, readErr)
	}
	if int64(len(data)) > limit {
		return nil, true, fmt.Errorf("%w: zip entry %q decompressed size exceeds limit (%d bytes)", ErrRichDocLimitExceeded, f.Name, limit)
	}
	z.totalRead += int64(len(data))
	return data, true, nil
}

func checkEncryptedOLE2(docPath string) error {
	f, err := os.Open(docPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	var buf [64 * 1024]byte
	n, err := io.ReadFull(f, buf[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	head := buf[:n]
	if len(head) >= len(ole2MagicHeader) && bytes.Equal(head[:len(ole2MagicHeader)], ole2MagicHeader) {
		if bytes.Contains(head, utf16EncryptedPackage) ||
			bytes.Contains(head, utf16EncryptionInfo) ||
			bytes.Contains(head, []byte("EncryptedPackage")) ||
			bytes.Contains(head, []byte("EncryptionInfo")) {
			return fmt.Errorf("%w: password-protected OLE2 Office container", ErrEncryptedRichDoc)
		}
		return fmt.Errorf("%w: unsupported legacy OLE2 binary container", ErrCorruptRichDoc)
	}
	return nil
}

func cleanZipEntryName(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	s = strings.TrimPrefix(s, "/")
	if s == "" {
		return ""
	}
	cleaned := path.Clean("/" + s)
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "." || cleaned == "" {
		return ""
	}
	return cleaned
}

func resolveZipRelativePath(baseDir, target string) string {
	t := strings.ReplaceAll(strings.TrimSpace(target), "\\", "/")
	if t == "" {
		return ""
	}
	if strings.HasPrefix(t, "/") {
		return cleanZipEntryName(t)
	}
	joined := path.Clean("/" + path.Join(baseDir, t))
	return strings.TrimPrefix(joined, "/")
}

func newSafeXMLDecoder(data []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(data))
	dec.Entity = xml.HTMLEntity
	return dec
}

// formatMarkdownTable formats rows as a clean Markdown pipe table while
// pruning completely empty rows and escaping pipe/newline characters in cells.
func formatMarkdownTable(rows [][]string) string {
	s, _ := formatMarkdownTableBounded(rows, 0)
	return s
}

// formatMarkdownTableBounded formats rows as a Markdown pipe table while
// respecting an optional maxBytes output cap (> 0) BEFORE materializing
// arbitrarily large tables.
func formatMarkdownTableBounded(rows [][]string, maxBytes int64) (string, bool) {
	if len(rows) == 0 {
		return "", false
	}
	var cleanRows [][]string
	maxCols := 0
	var estBytes int64
	truncated := false
	for _, r := range rows {
		nonEmpty := false
		cleaned := make([]string, len(r))
		var rowBytes int64 = 2 // leading '|' + trailing '\n'
		for i, c := range r {
			cell := sanitizeMarkdownCell(c)
			if maxBytes > 0 && int64(len(cell)) > maxBytes {
				cell = string(truncateValidUTF8([]byte(cell[:maxBytes])))
				truncated = true
			}
			cleaned[i] = cell
			if cell != "" {
				nonEmpty = true
			}
			rowBytes += int64(len(cell)) + 3
		}
		if !nonEmpty {
			continue
		}
		if maxBytes > 0 && len(cleanRows) > 0 && estBytes+rowBytes > maxBytes {
			truncated = true
			break
		}
		if len(cleaned) > maxCols {
			maxCols = len(cleaned)
		}
		cleanRows = append(cleanRows, cleaned)
		estBytes += rowBytes
	}
	if len(cleanRows) == 0 || maxCols == 0 {
		return "", truncated
	}

	var b strings.Builder
	writeRow := func(cells []string) bool {
		if maxBytes > 0 && b.Len() > 0 && int64(b.Len()) >= maxBytes {
			truncated = true
			return false
		}
		b.WriteByte('|')
		for i := 0; i < maxCols; i++ {
			b.WriteByte(' ')
			if i < len(cells) {
				b.WriteString(cells[i])
			}
			b.WriteString(" |")
		}
		b.WriteByte('\n')
		return true
	}

	writeRow(cleanRows[0])
	b.WriteByte('|')
	for i := 0; i < maxCols; i++ {
		b.WriteString(" --- |")
	}
	b.WriteByte('\n')
	for _, r := range cleanRows[1:] {
		if !writeRow(r) {
			break
		}
	}
	out := strings.TrimRight(b.String(), "\n")
	if maxBytes > 0 && int64(len(out)) > maxBytes {
		out = string(truncateValidUTF8([]byte(out[:maxBytes])))
		truncated = true
	}
	return out, truncated
}

func sanitizeMarkdownCell(s string) string {
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	s = strings.ReplaceAll(s, "|", `\|`)
	return strings.Join(strings.Fields(s), " ")
}
