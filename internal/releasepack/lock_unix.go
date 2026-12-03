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

var (
	inProcLocksMu sync.Mutex
	inProcLocks   = make(map[string]*sync.Mutex)
)

func getInProcLock(key string) *sync.Mutex {
	inProcLocksMu.Lock()
	defer inProcLocksMu.Unlock()
	mu, ok := inProcLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		inProcLocks[key] = mu
	}
	return mu
}

// acquireTargetLock serializes concurrent fetches for the same cache target
// across both goroutines (in-process mutex) and processes (POSIX flock).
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

	mu := getInProcLock(filepath.Clean(lockPath))
	mu.Lock()
	if err := ctx.Err(); err != nil {
		mu.Unlock()
		return nil, err
	}

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		mu.Unlock()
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
			mu.Unlock()
			return nil, fmt.Errorf("releasepack: lock %q: %w", lockPath, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			mu.Unlock()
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
			mu.Unlock()
		})
	}
	return unlock, nil
}
