//go:build !unix

package releasepack

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const generationPinPrefix = ".pin-"

var (
	inProcLocksMu sync.Mutex
	inProcLocks   = make(map[string]chan struct{})

	genPinsMu    sync.Mutex
	genPinCounts = make(map[string]int)
	genPinSeq    atomic.Uint64
)

func getInProcSem(key string) chan struct{} {
	inProcLocksMu.Lock()
	defer inProcLocksMu.Unlock()
	sem, ok := inProcLocks[key]
	if !ok {
		sem = make(chan struct{}, 1)
		inProcLocks[key] = sem
	}
	return sem
}

func acquireInProcSem(ctx context.Context, key string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sem := getInProcSem(key)
	select {
	case sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-sem
			return nil, err
		}
		var once sync.Once
		return func() {
			once.Do(func() { <-sem })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// acquireTargetLock serializes concurrent fetches and prunes for the same cache
// target across both goroutines (context-cancellable semaphore) and processes
// (atomic OS O_CREATE|O_EXCL lockfile) on non-Unix builds.
func acquireTargetLock(ctx context.Context, lockPath string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o755); err != nil {
		return nil, fmt.Errorf("releasepack: create lock dir: %w", err)
	}
	releaseSem, err := acquireInProcSem(ctx, filepath.Clean(lockPath))
	if err != nil {
		return nil, err
	}

	backoff := 5 * time.Millisecond
	var f *os.File
	for {
		f, err = os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err == nil {
			_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
			_ = f.Close()
			break
		}
		if !errors.Is(err, os.ErrExist) {
			releaseSem()
			return nil, fmt.Errorf("releasepack: create lockfile %q: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			releaseSem()
			return nil, ctx.Err()
		case <-time.After(backoff):
			if backoff < 50*time.Millisecond {
				backoff *= 2
			}
		}
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			_ = os.Remove(lockPath)
			releaseSem()
		})
	}, nil
}

// PinGeneration acquires an in-process refcount and creates a per-lease pin
// marker file inside genDir on non-Unix builds so concurrent prunes skip the
// active generation until released.
func PinGeneration(genDir string) (func(), error) {
	clean := filepath.Clean(genDir)
	pinName := fmt.Sprintf("%s%d-%d.lock", generationPinPrefix, os.Getpid(), genPinSeq.Add(1))
	pinPath := filepath.Join(clean, pinName)
	f, err := os.OpenFile(pinPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("releasepack: create generation pin %q: %w", pinPath, err)
	}
	_ = f.Close()

	genPinsMu.Lock()
	genPinCounts[clean]++
	genPinsMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			genPinsMu.Lock()
			if genPinCounts[clean] <= 1 {
				delete(genPinCounts, clean)
			} else {
				genPinCounts[clean]--
			}
			genPinsMu.Unlock()
			_ = os.Remove(pinPath)
		})
	}, nil
}

func isGenerationPinned(genDir string) bool {
	clean := filepath.Clean(genDir)
	genPinsMu.Lock()
	inProc := genPinCounts[clean]
	genPinsMu.Unlock()
	if inProc > 0 {
		return true
	}
	entries, err := os.ReadDir(clean)
	if err != nil {
		return !os.IsNotExist(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), generationPinPrefix) && strings.HasSuffix(e.Name(), ".lock") {
			return true
		}
	}
	return false
}
