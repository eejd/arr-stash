//go:build !windows

package ffmpeg

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stashapp/stash/pkg/fsutil"
	"github.com/stashapp/stash/pkg/models"
)

// fakeFFMpeg stands in for the encoder. Files in its directory control it:
//   - calls: one line of arguments for every call
//   - broken: every call fails, naming a secret
//   - nohw: hardware codecs are not supported
//   - fullhw: full hardware transcodes are supported
//   - hold-version, hold-codec, hold-trial, hold-live, hold-tail: calls block there while it exists
//   - slow-trial, slow-live, slow-header: calls take a while there
//   - bad-exit, silent, partial, big: how a live transcode ends, and how much it writes
const fakeFFMpeg = `#!/bin/sh
dir=${0%/*}
echo "$*" >> "$dir/calls"
hold() { while [ -e "$dir/hold-$1" ]; do echo $$ > "$dir/held-$1"; sleep 0.01; done; }
slow() { [ -e "$dir/slow-$1" ] && sleep 1; }
[ -e "$dir/broken" ] && { hold broken; echo "secret-token in /private/path" >&2; exit 1; }
case "$*" in
-version) hold version; echo "ffmpeg version 8.0"; exit 0;;
*lavfi*) hold codec; [ -e "$dir/nohw" ] && exit 1; case "$*" in *videotoolbox*) exit 0;; esac; exit 1;;
*"-f null -") hold trial; slow trial; [ -e "$dir/fullhw" ] && exit 0; exit 1;;
esac
hold live; slow live
[ -e "$dir/silent" ] && exit 0
for out; do :; done
if [ "$out" = pipe: ]; then
	size=100000; [ -e "$dir/big" ] && size=50000000
	printf first; head -c $size /dev/zero; printf last
	hold tail
	exit 0
fi
start=0; prev=; ext=.ts
for arg; do
	case $prev in
	-start_number) start=$arg;;
	-chunk_start_index) start=$arg; ext=${out##*%d};;
	-header) : > "$arg"; slow header; echo init > "$arg";;
	esac
	prev=$arg
done
[ -e "$dir/partial" ] && { echo part > "${out%/*}/.$start$ext"; echo "secret-token in /private/path" >&2; exit 1; }
for i in 0 1 2; do echo "segment $((start+i))" > "${out%/*}/.$((start+i))$ext"; done
hold tail
[ -e "$dir/bad-exit" ] && { echo "secret-token in /private/path" >&2; exit 1; }
exit 0
`

type fakeEncoder struct {
	t    *testing.T
	dir  string
	path string
}

func newFakeEncoder(t *testing.T, flags ...string) *fakeEncoder {
	t.Helper()
	dir := t.TempDir()
	f := &fakeEncoder{t: t, dir: dir, path: filepath.Join(dir, "ffmpeg")}
	for _, flag := range flags {
		f.set(flag)
	}
	// A file can't be executed while a child process has it open for writing, so
	// don't let another test start one that inherits it.
	syscall.ForkLock.Lock()
	err := os.WriteFile(f.path, []byte(fakeFFMpeg), 0o700)
	syscall.ForkLock.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fakeEncoder) set(flag string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, flag), nil, 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fakeEncoder) clear(flag string) {
	f.t.Helper()
	if err := os.Remove(filepath.Join(f.dir, flag)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fakeEncoder) calls(substr string) (ret []string) {
	data, _ := os.ReadFile(filepath.Join(f.dir, "calls"))
	for _, line := range strings.Split(string(data), "\n") {
		if line != "" && strings.Contains(line, substr) {
			ret = append(ret, line)
		}
	}
	return ret
}

// held waits for a call that blocks and returns its process ID
func (f *fakeEncoder) held(kind string) int {
	f.t.Helper()
	pid := 0
	eventually(f.t, "a held "+kind+" call", func() bool {
		data, _ := os.ReadFile(filepath.Join(f.dir, "held-"+kind))
		_, err := fmt.Sscan(string(data), &pid)
		return err == nil
	})
	return pid
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func isGone(pid int) bool {
	return syscall.Kill(pid, 0) != nil
}

type testStreamConfig struct {
	live     string
	software bool
}

func (c testStreamConfig) GetMaxStreamingTranscodeSize() models.StreamingResolutionEnum {
	return models.StreamingResolutionEnumStandard
}
func (c testStreamConfig) GetLiveTranscodeFFMpegPath() string     { return c.live }
func (c testStreamConfig) GetLiveTranscodeInputArgs() []string    { return nil }
func (c testStreamConfig) GetLiveTranscodeOutputArgs() []string   { return nil }
func (c testStreamConfig) GetTranscodeHardwareAcceleration() bool { return !c.software }

var testTimeouts = liveEncoderTimeouts{
	discovery: 10 * time.Second,
	retry:     0,
	trial:     10 * time.Second,
	startup:   10 * time.Second,
}

type testStreams struct {
	*StreamManager
	t     *testing.T
	locks *fsutil.ReadLockManager
	video *models.VideoFile
}

// newTestStreams returns a stream manager whose regular encoder is local.
func newTestStreams(t *testing.T, local *fakeEncoder, config testStreamConfig, timeouts liveEncoderTimeouts) *testStreams {
	t.Helper()
	path := filepath.Join(t.TempDir(), "a video.mp4")
	if err := os.WriteFile(path, []byte("video"), 0o600); err != nil {
		t.Fatal(err)
	}
	locks := fsutil.NewReadLockManager()
	sm := newStreamManager(filepath.Join(t.TempDir(), "cache"), &FFMpeg{ffmpeg: local.path}, nil, config, locks, timeouts)
	t.Cleanup(sm.Shutdown)
	return &testStreams{
		StreamManager: sm,
		t:             t,
		locks:         locks,
		video: &models.VideoFile{
			BaseFile:   &models.BaseFile{Path: path, Basename: "a video.mp4"},
			Width:      1280,
			Height:     720,
			Duration:   60,
			VideoCodec: H264,
			AudioCodec: string(Aac),
		},
	}
}

func (s *testStreams) segmentRequest(ctx context.Context, hash string, segment string) *httptest.ResponseRecorder {
	return s.request(ctx, StreamTypeHLS, hash, segment)
}

func (s *testStreams) request(ctx context.Context, streamType *StreamType, hash string, segment string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	s.ServeSegment(w, r, StreamOptions{StreamType: streamType, VideoFile: s.video, Hash: hash, Segment: segment})
	return w
}

func (s *testStreams) segment(hash string, segment string) *httptest.ResponseRecorder {
	return s.segmentRequest(s.t.Context(), hash, segment)
}

func (s *testStreams) transcode(ctx context.Context, format StreamFormat) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	s.ServeTranscode(w, r, TranscodeOptions{StreamType: format, VideoFile: s.video})
	return w
}

func assertUnavailable(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != "live encoder unavailable\n" {
		t.Errorf("got %d %q, want a bare 503", w.Code, w.Body)
	}
}

func assertBody(t *testing.T, w *httptest.ResponseRecorder, want string) {
	t.Helper()
	if w.Code != http.StatusOK || w.Body.String() != want {
		t.Errorf("got %d %q, want 200 %q", w.Code, w.Body, want)
	}
}

func goRequest(request func() *httptest.ResponseRecorder) <-chan *httptest.ResponseRecorder {
	ret := make(chan *httptest.ResponseRecorder, 1)
	go func() { ret <- request() }()
	return ret
}

func TestLiveEncoderOnlyRunsLiveJobs(t *testing.T) {
	local, live := newFakeEncoder(t), newFakeEncoder(t)
	s := newTestStreams(t, local, testStreamConfig{live: live.path}, testTimeouts)

	assertBody(t, s.segment("a", "1"), "segment 1\n")
	if w := s.transcode(t.Context(), StreamTypeMKV); w.Code != http.StatusOK {
		t.Errorf("copy: %d", w.Code)
	}
	if calls := local.calls(""); len(calls) != 0 {
		t.Errorf("the regular encoder ran %q", calls)
	}
	if len(live.calls("h264_videotoolbox -realtime 1 -flags")) != 1 {
		t.Errorf("no hardware HLS transcode in %q", live.calls(""))
	}
}

func TestStreamWithoutLiveEncoderUsesRegularOne(t *testing.T) {
	local := newFakeEncoder(t)
	s := newTestStreams(t, local, testStreamConfig{}, testTimeouts)

	// no hardware codecs were found, so software is the fallback
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	if len(local.calls("-f hls")) != 1 || len(local.calls("libx264")) == 0 {
		t.Errorf("unexpected calls %q", local.calls(""))
	}
}

func TestLiveEncoderInvalidPath(t *testing.T) {
	local := newFakeEncoder(t)
	t.Setenv("PATH", local.dir+":"+os.Getenv("PATH"))
	notExecutable := filepath.Join(t.TempDir(), "ffmpeg")
	if err := os.WriteFile(notExecutable, []byte(fakeFFMpeg), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{"ffmpeg", "./ffmpeg", "/nonexistent/ffmpeg", notExecutable, local.dir} {
		s := newTestStreams(t, local, testStreamConfig{live: path}, testTimeouts)
		assertUnavailable(t, s.segment("a", "0"))
		assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	}
	if calls := local.calls(""); len(calls) != 0 {
		t.Errorf("fell back to the regular encoder: %q", calls)
	}
}

func TestLiveEncoderWithoutHardware(t *testing.T) {
	live := newFakeEncoder(t, "nohw")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)

	assertUnavailable(t, s.segment("a", "0"))
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	if len(live.calls("libx264")) != 0 {
		t.Error("used software H264 although acceleration is enabled")
	}
	for _, format := range []StreamFormat{StreamTypeMKV, StreamTypeWEBM} {
		if w := s.transcode(t.Context(), format); w.Code != http.StatusOK {
			t.Errorf("%s: %d", format.MimeType, w.Code)
		}
	}

	// the worker is found again without a restart
	live.clear("nohw")
	assertBody(t, s.segment("a", "0"), "segment 0\n")

	live = newFakeEncoder(t, "nohw")
	s = newTestStreams(t, live, testStreamConfig{live: live.path, software: true}, testTimeouts)
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	if len(live.calls("libx264")) != 1 {
		t.Errorf("unexpected calls %q", live.calls(""))
	}
}

func TestLiveEncoderDiscoveryIsShared(t *testing.T) {
	live := newFakeEncoder(t, "hold-version")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	live.held("version")

	ctx, cancel := context.WithCancel(t.Context())
	impatient := goRequest(func() *httptest.ResponseRecorder { return s.transcode(ctx, StreamTypeMP4) })
	a := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "0") })
	b := goRequest(func() *httptest.ResponseRecorder { return s.segment("b", "0") })
	mp4 := goRequest(func() *httptest.ResponseRecorder { return s.transcode(t.Context(), StreamTypeMP4) })

	// one viewer leaving doesn't stop the discovery for the others
	cancel()
	<-impatient
	live.clear("hold-version")

	assertBody(t, <-a, "segment 0\n")
	assertBody(t, <-b, "segment 0\n")
	if w := <-mp4; w.Code != http.StatusOK {
		t.Errorf("mp4: %d", w.Code)
	}
	if calls := live.calls("-version"); len(calls) != 1 {
		t.Errorf("%d discoveries", len(calls))
	}
}

func TestLiveEncoderDiscoveryRetries(t *testing.T) {
	live := newFakeEncoder(t, "broken")
	timeouts := testTimeouts
	timeouts.retry = time.Hour
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, timeouts)
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	if calls := live.calls(""); len(calls) != 1 {
		t.Errorf("no pause between discoveries: %q", calls)
	}

	live.clear("broken")
	s.live.mutex.Lock()
	s.live.ended = time.Now().Add(-2 * time.Hour)
	s.live.mutex.Unlock()
	if w := s.transcode(t.Context(), StreamTypeMP4); w.Code != http.StatusOK {
		t.Errorf("after recovery: %d %q", w.Code, w.Body)
	}
}

func TestLiveEncoderIncompleteDiscoveryIsNotUsed(t *testing.T) {
	for _, hold := range []string{"version", "codec"} {
		t.Run(hold, func(t *testing.T) {
			live := newFakeEncoder(t, "hold-"+hold)
			timeouts := testTimeouts
			timeouts.discovery = time.Second
			s := newTestStreams(t, live, testStreamConfig{live: live.path}, timeouts)
			start := time.Now()
			assertUnavailable(t, s.transcode(t.Context(), StreamTypeMKV))
			if elapsed := time.Since(start); elapsed > timeouts.startup/2 {
				t.Errorf("the discovery was not limited, it took %s", elapsed)
			}
			if s.live.encoder != nil {
				t.Error("published an incomplete discovery")
			}
		})
	}
}

func TestLiveEncoderWithoutAccelerationSkipsHardware(t *testing.T) {
	live := newFakeEncoder(t, "hold-codec")
	s := newTestStreams(t, live, testStreamConfig{live: live.path, software: true}, testTimeouts)
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	if calls := live.calls("null"); len(calls) != 0 {
		t.Errorf("tested hardware: %q", calls)
	}
}

func TestLiveEncoderTrial(t *testing.T) {
	live := newFakeEncoder(t, "hold-trial")
	timeouts := testTimeouts
	timeouts.trial = 100 * time.Millisecond
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, timeouts)

	// an unfinished trial says nothing about the file
	start := time.Now()
	assertUnavailable(t, s.segment("a", "0"))
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	if elapsed := time.Since(start); elapsed > timeouts.startup/2 {
		t.Errorf("the trials were not limited, they took %s", elapsed)
	}
	if calls := live.calls("-f hls"); len(calls) != 0 {
		t.Errorf("transcoded after an unfinished trial: %q", calls)
	}

	// copy and software transcodes don't need one
	for _, format := range []StreamFormat{StreamTypeMKV, StreamTypeWEBM} {
		if w := s.transcode(t.Context(), format); w.Code != http.StatusOK {
			t.Errorf("%s: %d", format.MimeType, w.Code)
		}
	}
}

func TestStreamDASHInitDuringSlowStart(t *testing.T) {
	live := newFakeEncoder(t, "slow-live")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.request(t.Context(), StreamTypeDASHVideo, "a", "init"), "init\n")
	assertBody(t, s.request(t.Context(), StreamTypeDASHVideo, "a", "0"), "segment 0\n")
	if calls := live.calls("webm_chunk"); len(calls) != 1 {
		t.Errorf("started %d processes", len(calls))
	}

	local := newFakeEncoder(t, "slow-trial")
	s = newTestStreams(t, local, testStreamConfig{}, testTimeouts)
	assertBody(t, s.request(t.Context(), StreamTypeDASHVideo, "a", "init"), "init\n")
	if calls := local.calls("webm_chunk"); len(calls) != 1 {
		t.Errorf("the regular encoder started %d processes", len(calls))
	}
}

// A remote encoder creates the file and writes to it in separate steps.
func TestStreamDASHInitIsComplete(t *testing.T) {
	for _, streamType := range []*StreamType{StreamTypeDASHVideo, StreamTypeDASHAudio} {
		live := newFakeEncoder(t, "slow-header")
		s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
		assertBody(t, s.request(t.Context(), streamType, "a", "init"), "init\n")
	}
}

// Players that resume a DASH stream request the init segment along with a later one.
func TestStreamDistantRequestsTakeTurns(t *testing.T) {
	for _, config := range []testStreamConfig{{}, {live: "live"}} {
		encoder := newFakeEncoder(t, "slow-header", "slow-live")
		if config.live != "" {
			config.live = encoder.path
		}
		s := newTestStreams(t, encoder, config, testTimeouts)

		init := goRequest(func() *httptest.ResponseRecorder { return s.request(t.Context(), StreamTypeDASHVideo, "a", "init") })
		later := goRequest(func() *httptest.ResponseRecorder { return s.request(t.Context(), StreamTypeDASHVideo, "a", "20") })
		first := goRequest(func() *httptest.ResponseRecorder { return s.segment("b", "0") })
		other := goRequest(func() *httptest.ResponseRecorder { return s.segment("b", "20") })
		assertBody(t, <-init, "init\n")
		assertBody(t, <-later, "segment 20\n")
		assertBody(t, <-first, "segment 0\n")
		assertBody(t, <-other, "segment 20\n")
		if calls := encoder.calls("cache"); len(calls) > 4 {
			t.Errorf("started %d processes for 4 requests", len(calls))
		}
	}
}

func TestStreamFullBufferKeepsWaitedForProcess(t *testing.T) {
	local := newFakeEncoder(t, "slow-live")
	s := newTestStreams(t, local, testStreamConfig{}, testTimeouts)
	s.video.Duration = 200
	dir := filepath.Join(s.cacheDir, "a_hls_480")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range 2 * maxSegmentBuffer {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%d.ts", 40+i)), []byte("cached"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	first := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "0") })
	for len(first) == 0 {
		assertBody(t, s.segment("a", "41"), "cached")
	}
	assertBody(t, <-first, "segment 0\n")
	if calls := local.calls("-f hls"); len(calls) != 1 {
		t.Errorf("started %d processes", len(calls))
	}
}

func TestStreamStuckProcessIsReplaced(t *testing.T) {
	live := newFakeEncoder(t, "hold-tail")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.segment("a", "1"), "segment 1\n")
	stuck := live.held("tail")

	request := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "4") })
	eventually(t, "the request to wait", func() bool {
		s.monitorStreams(time.Now().Add(maxSegmentWait + time.Second))
		return len(request) == 1
	})
	assertUnavailable(t, <-request)

	assertBody(t, s.segment("a", "4"), "segment 4\n")
	if !isGone(stuck) {
		t.Error("the stuck process still runs")
	}
}

func TestStreamEndWithoutSegment(t *testing.T) {
	// a process that ends early is replaced for the segments that it did not get to,
	// with or without an error
	for _, flags := range [][]string{{"hold-tail", "bad-exit"}, {"hold-tail"}} {
		local := newFakeEncoder(t, flags...)
		s := newTestStreams(t, local, testStreamConfig{}, testTimeouts)
		assertBody(t, s.segment("a", "0"), "segment 0\n")
		local.held("tail")
		next := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "4") })
		eventually(t, "the request to wait", func() bool {
			s.streamsMutex.Lock()
			defer s.streamsMutex.Unlock()
			return len(s.runningStreams["a_hls_480"].waitingSegments) == 1
		})
		local.clear("hold-tail")
		assertBody(t, <-next, "segment 4\n")
	}

	// but one that ends without the segment that it was started for is not
	for _, flag := range []string{"silent", "partial"} {
		local := newFakeEncoder(t, flag)
		s := newTestStreams(t, local, testStreamConfig{}, testTimeouts)
		w := s.segment("b", "0")
		if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "/") {
			t.Errorf("%s: got %d %q", flag, w.Code, w.Body)
		}
		if calls := local.calls("b_hls_480"); len(calls) != 1 {
			t.Errorf("%s: started %d processes", flag, len(calls))
		}
	}
}

func TestStreamLastSegment(t *testing.T) {
	live := newFakeEncoder(t)
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	s.video.Duration = 6
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	assertBody(t, s.segment("a", "2"), "segment 2\n")
	if calls := live.calls("-f hls"); len(calls) != 1 {
		t.Errorf("the last segment was generated again: %q", calls)
	}
}

func TestStreamCachedSegmentDuringStuckStart(t *testing.T) {
	live := newFakeEncoder(t)
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.segment("warm", "1"), "segment 1\n")

	live.set("hold-trial")
	cold := goRequest(func() *httptest.ResponseRecorder { return s.segment("cold", "0") })
	live.held("trial")

	select {
	case w := <-goRequest(func() *httptest.ResponseRecorder { return s.segment("warm", "1") }):
		assertBody(t, w, "segment 1\n")
	case <-time.After(5 * time.Second):
		t.Fatal("a cached segment waited for the stuck encoder")
	}
	live.clear("hold-trial")
	assertBody(t, <-cold, "segment 0\n")
}

func TestStreamFailureIsPromptAndSanitized(t *testing.T) {
	live := newFakeEncoder(t)
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.segment("warm", "0"), "segment 0\n")

	live.set("broken")
	start := time.Now()
	assertUnavailable(t, s.segment("a", "0"))
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	if elapsed := time.Since(start); elapsed > maxSegmentWait/2 {
		t.Errorf("failures took %s", elapsed)
	}
	assertBody(t, s.segment("warm", "0"), "segment 0\n")

	live.clear("broken")
	assertBody(t, s.segment("a", "0"), "segment 0\n")
}

func TestStreamPartialTail(t *testing.T) {
	live := newFakeEncoder(t, "bad-exit")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)

	// segments 0 and 1 are complete, 2 may not be
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	eventually(t, "the process to be released", func() bool {
		s.streamsMutex.Lock()
		defer s.streamsMutex.Unlock()
		return s.runningStreams["a_hls_480"].tp == nil
	})
	entries, err := os.ReadDir(filepath.Join(s.cacheDir, "a_hls_480"))
	if err != nil || len(entries) != 2 || entries[0].Name() != "0.ts" || entries[1].Name() != "1.ts" {
		t.Errorf("got %v, %v", entries, err)
	}

	live.clear("bad-exit")
	assertBody(t, s.segment("b", "2"), "segment 2\n")
}

func TestStreamSeekReplacesProcess(t *testing.T) {
	live := newFakeEncoder(t, "fullhw", "hold-tail")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	first := live.held("tail")

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() { assertBody(t, s.segment("a", "20"), "segment 20\n") })
	}
	wg.Wait()
	if !isGone(first) {
		t.Error("the old process still runs")
	}
	if calls := live.calls("-start_number 20"); len(calls) != 1 || !strings.Contains(calls[0], "-ss 40 -i ") {
		t.Errorf("unexpected seek %q", calls)
	}
	if calls := live.calls("-f null -"); len(calls) != len(live.calls("lavfi"))+1 {
		t.Errorf("the full hardware trial was repeated on seek")
	}

	// a changed file is tried again
	if err := os.WriteFile(s.video.Path, []byte("another video"), 0o600); err != nil {
		t.Fatal(err)
	}
	assertBody(t, s.segment("a", "10"), "segment 10\n")
	if calls := live.calls("-f null -"); len(calls) != len(live.calls("lavfi"))+2 {
		t.Errorf("the changed file was not tried again")
	}
}

func TestStreamStartIsCancelledWithoutViewers(t *testing.T) {
	live := newFakeEncoder(t, "hold-live")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)

	ctx, cancel := context.WithCancel(t.Context())
	request := goRequest(func() *httptest.ResponseRecorder { return s.segmentRequest(ctx, "a", "0") })
	pid := live.held("live")
	cancel()
	<-request
	eventually(t, "the abandoned process to stop", func() bool { return isGone(pid) })

	live.clear("hold-live")
	assertBody(t, s.segment("a", "0"), "segment 0\n")
}

func TestStreamSegmentTimeout(t *testing.T) {
	live := newFakeEncoder(t, "hold-live")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	request := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "0") })
	live.held("live")
	s.monitorStreams(time.Now().Add(maxSegmentWait + time.Second))
	assertUnavailable(t, <-request)
}

func TestStreamExpiryWaitsForProcess(t *testing.T) {
	live := newFakeEncoder(t, "hold-tail")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertBody(t, s.segment("a", "0"), "segment 0\n")
	pid := live.held("tail")

	later := time.Now().Add(maxIdleTime + time.Minute)
	eventually(t, "the stream to be removed", func() bool {
		s.monitorStreams(later)
		s.streamsMutex.Lock()
		defer s.streamsMutex.Unlock()
		return len(s.runningStreams) == 0
	})
	if !isGone(pid) {
		t.Error("the files were removed before the process exited")
	}
	if entries, _ := os.ReadDir(s.cacheDir); len(entries) != 0 {
		t.Errorf("left %v", entries)
	}
}

func TestStreamShutdownDuringStart(t *testing.T) {
	for _, hold := range []string{"version", "codec", "trial", "live", "tail"} {
		t.Run(hold, func(t *testing.T) {
			live := newFakeEncoder(t, "hold-"+hold)
			s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
			segment := goRequest(func() *httptest.ResponseRecorder { return s.segment("a", "2") })
			pid := live.held(hold)

			s.Shutdown()
			if !isGone(pid) {
				t.Error("Shutdown did not wait for the process")
			}
			if entries, _ := os.ReadDir(s.cacheDir); len(entries) != 0 {
				t.Errorf("left %v", entries)
			}
			// at the tail, the segment may have been served just before
			if w := <-segment; w.Code != http.StatusServiceUnavailable && hold != "tail" {
				t.Errorf("segment: %d", w.Code)
			}
			if w := s.segment("a", "0"); w.Code != http.StatusServiceUnavailable {
				t.Errorf("after shutdown: %d", w.Code)
			}
		})
	}
}

func TestTranscodeStopsWithManager(t *testing.T) {
	live := newFakeEncoder(t, "hold-tail")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	request := goRequest(func() *httptest.ResponseRecorder { return s.transcode(t.Context(), StreamTypeMP4) })
	pid := live.held("tail")
	s.Shutdown()
	<-request
	if !isGone(pid) {
		t.Error("the process still runs")
	}
}

func TestTranscodeKeepsAllBytes(t *testing.T) {
	live := newFakeEncoder(t)
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	w := s.transcode(t.Context(), StreamTypeMP4)
	assertBody(t, w, "first"+strings.Repeat("\x00", 100000)+"last")
}

func TestTranscodeWithoutOutput(t *testing.T) {
	live := newFakeEncoder(t, "silent")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))

	// a regular encoder keeps its own errors, but never an empty success
	s = newTestStreams(t, live, testStreamConfig{}, testTimeouts)
	if w := s.transcode(t.Context(), StreamTypeMP4); w.Code != http.StatusInternalServerError {
		t.Errorf("regular encoder: %d", w.Code)
	}
}

func TestTranscodeStartupTimeout(t *testing.T) {
	live := newFakeEncoder(t, "hold-live")
	timeouts := testTimeouts
	timeouts.startup = 500 * time.Millisecond
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, timeouts)
	assertUnavailable(t, s.transcode(t.Context(), StreamTypeMP4))
	live.clear("hold-live")

	// playback itself may take longer than that
	live.set("hold-tail")
	request := goRequest(func() *httptest.ResponseRecorder { return s.transcode(t.Context(), StreamTypeMP4) })
	live.held("tail")
	select {
	case <-request:
		t.Error("the stream was stopped by the startup timeout")
	case <-time.After(2 * timeouts.startup):
	}
	live.clear("hold-tail")
	if w := <-request; !strings.HasSuffix(w.Body.String(), "last") {
		t.Error("the stream was cut off")
	}
}

// A viewer that doesn't read must not keep a deleted file open.
func TestTranscodeReadLockCancelStalledViewer(t *testing.T) {
	live := newFakeEncoder(t, "big")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	returned := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		s.ServeTranscode(w, r, TranscodeOptions{StreamType: StreamTypeMP4, VideoFile: s.video})
	}))
	defer server.Close()

	response, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	start := time.Now()
	s.locks.Cancel(s.video.Path)
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Errorf("Cancel took %s", elapsed)
	}
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Error("the request is still running")
	}
}

// A viewer that reads sees a normal end of the stream when the file is deleted.
func TestTranscodeReadLockCancel(t *testing.T) {
	live := newFakeEncoder(t, "hold-tail")
	s := newTestStreams(t, live, testStreamConfig{live: live.path}, testTimeouts)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.ServeTranscode(w, r, TranscodeOptions{StreamType: StreamTypeMP4, VideoFile: s.video})
	}))
	defer server.Close()

	response, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	first := make([]byte, 5)
	if _, err := io.ReadFull(response.Body, first); err != nil || string(first) != "first" {
		t.Fatalf("got %q, %v", first, err)
	}
	pid := live.held("tail")

	s.locks.Cancel(s.video.Path)
	if !isGone(pid) {
		t.Error("the process still used the file after Cancel")
	}
	if _, err := io.ReadAll(response.Body); err != nil {
		t.Errorf("the stream did not end normally: %v", err)
	}
}
