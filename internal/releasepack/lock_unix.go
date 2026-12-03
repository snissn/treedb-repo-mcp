//go:build unix

package releasepack

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

const generationPinFileName = ".pin.lock"

var (
	inProcLocksMu sync.Mutex
	inProcLocks   = make(map[string]chan struct{})

	genPinsMu    sync.Mutex
	genPinCounts = make(map[string]int)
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
// target across both goroutines (context-cancellable channel semaphore) and
// processes (POSIX flock).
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

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		releaseSem()
		return nil, fmt.Errorf("releasepack: open lockfile %q: %w", lockPath, err)
	}

	backoff := 10 * time.Millisecond
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			releaseSem()
			return nil, fmt.Errorf("releasepack: lock %q: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			releaseSem()
			return nil, ctx.Err()
		case <-time.After(backoff):
			if backoff < 50*time.Millisecond {
				backoff += 10 * time.Millisecond
			}
		}
	}

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
			releaseSem()
		})
	}
	return unlock, nil
}

// PinGeneration acquires an in-process refcount and a shared POSIX flock lease
// on <genDir>/.pin.lock so concurrent PruneTargetSuperseded / CachePrune calls
// (in this process or another process) never delete an active consumer's
// generation directory before it finishes opening and closing TreeDB.
// The OS automatically releases LOCK_SH if the holding process exits or crashes.
func PinGeneration(genDir string) (func(), error) {
	clean := filepath.Clean(genDir)
	pinPath := filepath.Join(clean, generationPinFileName)
	f, err := os.OpenFile(pinPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("releasepack: open generation pin %q: %w", pinPath, err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH)
		if err == nil {
			break
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = f.Close()
		return nil, fmt.Errorf("releasepack: lock generation pin %q: %w", pinPath, err)
	}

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
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, nil
}

// isGenerationPinned reports whether any goroutine in this process or any other
// live OS process currently holds a generation pin lease on genDir.
func isGenerationPinned(genDir string) bool {
	clean := filepath.Clean(genDir)
	genPinsMu.Lock()
	inProc := genPinCounts[clean]
	genPinsMu.Unlock()
	if inProc > 0 {
		return true
	}

	pinPath := filepath.Join(clean, generationPinFileName)
	f, err := os.OpenFile(pinPath, os.O_RDWR, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return false
		}
		// Fail safe: if we cannot inspect an existing pin file, assume pinned.
		return true
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		return true
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false
}
