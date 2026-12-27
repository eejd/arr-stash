package manager

import (
	"sync"
	"testing"

	"github.com/stashapp/stash/internal/manager/config"
	"github.com/stashapp/stash/pkg/fsutil"
)

func TestStreamManagerReplacement(t *testing.T) {
	cfg := config.InitializeEmpty()
	cfg.SetString(config.Cache, t.TempDir())
	cfg.SetString(config.LiveTranscodeFFMpegPath, "/nonexistent/ffmpeg")
	if path := cfg.GetLiveTranscodeFFMpegPath(); path != "/nonexistent/ffmpeg" {
		t.Errorf("live encoder path is %q", path)
	}

	m := &Manager{Config: cfg, ReadLockManager: fsutil.NewReadLockManager()}
	m.RefreshStreamManager()
	first := m.GetStreamManager()

	// readers never see a gap while the manager is replaced
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 100 {
				if m.GetStreamManager() == nil {
					t.Error("no stream manager during replacement")
				}
			}
		})
	}
	for range 5 {
		m.RefreshStreamManager()
	}
	wg.Wait()

	if m.GetStreamManager() == first {
		t.Error("the stream manager was not replaced")
	}
	m.streamManagerMutex.Lock()
	m.shutdownStreamManager()
	m.streamManagerMutex.Unlock()
	if m.GetStreamManager() != nil {
		t.Error("the stream manager is still set after shutdown")
	}
}
