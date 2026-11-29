package ingest

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestLstatSafeRegularRepoFileWithDirCache(t *testing.T) {
	repoDir := t.TempDir()
	outsideDir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(repoDir, "a", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "a", "b", "ok1.txt"), []byte("one"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "a", "b", "ok2.txt"), []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(repoDir, "a", "dirlink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outsideDir, "secret.txt"), filepath.Join(repoDir, "a", "b", "filelink.txt")); err != nil {
		t.Fatal(err)
	}

	root, err := openRepoRoot(repoDir)
	if err != nil {
		t.Fatalf("openRepoRoot: %v", err)
	}
	defer func() { _ = root.Close() }()

	var cache sync.Map
	if info, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/b/ok1.txt", &cache); !ok || info == nil {
		t.Fatalf("expected a/b/ok1.txt to pass")
	}
	if info, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/b/ok2.txt", &cache); !ok || info == nil {
		t.Fatalf("expected a/b/ok2.txt to pass via cached dirs")
	}
	if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/b/filelink.txt", &cache); ok {
		t.Fatalf("expected symlinked file inside cached dir to be rejected")
	}
	if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/dirlink/secret.txt", &cache); ok {
		t.Fatalf("expected symlinked dir to be rejected")
	}
	if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/dirlink/secret.txt", &cache); ok {
		t.Fatalf("expected cached symlinked dir to remain rejected")
	}
	if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "../outside/secret.txt", &cache); ok {
		t.Fatalf("expected parent traversal to be rejected")
	}

	// Concurrent verification under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/b/ok1.txt", &cache); !ok {
					t.Errorf("concurrent ok1 failed")
				}
				if _, ok := lstatSafeRegularRepoFileWithDirCache(root, "a/dirlink/secret.txt", &cache); ok {
					t.Errorf("concurrent dirlink unexpectedly succeeded")
				}
			}
		}()
	}
	wg.Wait()
}
