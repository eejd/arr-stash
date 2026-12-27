package fsutil

import (
	"context"
	"sync"
	"testing"
)

func TestReadLockUntilCancelWaits(t *testing.T) {
	m := NewReadLockManager()
	finished := make(chan struct{})
	lock := m.ReadLockUntil(t.Context(), "file", finished)
	other := m.ReadLock(t.Context(), "other")

	returned := make(chan struct{})
	go func() {
		m.Cancel("file")
		close(returned)
	}()

	<-lock.Done()
	select {
	case <-returned:
		t.Fatal("Cancel returned while the file was in use")
	default:
	}
	// the manager stays usable while Cancel waits
	m.ReadLock(t.Context(), "file").Cancel()

	close(finished)
	<-returned
	if other.Err() != nil {
		t.Error("Cancel affected another file")
	}
}

func TestReadLockCancelDuringRelease(t *testing.T) {
	m := NewReadLockManager()
	var wg sync.WaitGroup
	for range 50 {
		finished := make(chan struct{})
		lock := m.ReadLockUntil(context.Background(), "file", finished)
		wg.Go(func() {
			lock.Cancel()
			close(finished)
		})
		wg.Go(func() { m.Cancel("file") })
	}
	wg.Wait()
}
