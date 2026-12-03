//go:build !unix

package releasepack

import (
	"context"
	"path/filepath"
	"sync"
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

func acquireTargetLock(ctx context.Context, lockPath string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mu := getInProcLock(filepath.Clean(lockPath))
	mu.Lock()
	var once sync.Once
	return func() {
		once.Do(mu.Unlock)
	}, nil
}
