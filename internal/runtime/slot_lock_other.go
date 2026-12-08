//go:build windows

package runtime

import "context"

func acquireSlotFileLock(ctx context.Context, lockPath string) (func(), error) {
	_ = ctx
	_ = lockPath
	return func() {}, nil
}
