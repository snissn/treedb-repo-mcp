package search

import (
	"bytes"
	"context"
	"unicode/utf8"
)

func hasContiguousFileContext(req FileContextRequest, totalLines int, chunks []FileChunkView) bool {
	covered := req.StartLine - 1
	wantEnd := min(req.EndLine, totalLines)
	for _, chunk := range chunks {
		if chunk.StartLine <= 0 || chunk.EndLine < chunk.StartLine || chunk.StartLine-1 > covered {
			return false
		}
		covered = max(covered, chunk.EndLine)
	}
	return covered >= wantEnd
}

func fillExactSourceRanges(ctx context.Context, repoDir string, sha string, reqs []FileContextRequest, files []FileContextItem) {
	var paths []string
	for _, item := range files {
		if item.sourceNeedsBlob {
			paths = append(paths, item.Path)
		}
	}
	if len(paths) == 0 {
		return
	}
	blobs := readExactSourceBlobs(ctx, repoDir, sha, paths)
	for i := range files {
		item := &files[i]
		if !item.sourceNeedsBlob {
			continue
		}
		item.sourceNeedsBlob = false
		source := blobs[item.Path]
		if len(source) == 0 || !utf8.Valid(source) {
			item.Error = "could not verify whole source lines from the commit blob; try a narrower path batch"
			continue
		}
		source = bytes.TrimSuffix(source, []byte{'\n'})
		item.TotalLines = bytes.Count(source, []byte{'\n'}) + 1
		req := reqs[i]
		if req.StartLine > item.TotalLines {
			item.Error = "source range starts beyond EOF"
			continue
		}
		item.StartLine = req.StartLine
		item.EndLine = min(req.EndLine, item.TotalLines)
		for line := 1; line < item.StartLine; line++ {
			source = source[bytes.IndexByte(source, '\n')+1:]
		}
		end := 0
		for line := item.StartLine; line < item.EndLine; line++ {
			end += bytes.IndexByte(source[end:], '\n') + 1
		}
		if n := bytes.IndexByte(source[end:], '\n'); n >= 0 {
			end += n
		} else {
			end = len(source)
		}
		item.Content = string(source[:end])
	}
}

func readExactSourceBlobs(ctx context.Context, repoDir, sha string, paths []string) map[string][]byte {
	prefix, err := gitRepoSubdirPrefix(ctx, repoDir)
	if err != nil {
		return nil
	}
	oidsByPath, err := gitBatchListBlobOIDsAtCommit(ctx, repoDir, prefix, sha, paths)
	if err != nil || len(oidsByPath) == 0 {
		return nil
	}
	oids := make([]string, 0, len(oidsByPath))
	for _, oid := range oidsByPath {
		oids = append(oids, oid)
	}
	sizes, err := gitBatchCheckBlobSizes(ctx, repoDir, oids)
	if err != nil {
		return nil
	}
	// Match the existing aggregate bound for commit overlay blob reads.
	var total int64
	oids = oids[:0]
	for oid, size := range sizes {
		if size > defaultMaxOverlayTotalBytes-total {
			return nil
		}
		total += size
		oids = append(oids, oid)
	}
	if len(oids) == 0 {
		return nil
	}
	blobs, err := gitBatchReadBlobsByOID(ctx, repoDir, oids)
	if err != nil {
		return nil
	}
	byPath := make(map[string][]byte, len(blobs))
	for path, oid := range oidsByPath {
		byPath[path] = blobs[oid]
	}
	return byPath
}
