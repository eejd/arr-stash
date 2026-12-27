package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/stashapp/stash/pkg/logger"
	"github.com/stashapp/stash/pkg/models"
)

// errLiveEncoderUnavailable is all that a viewer is told about a failure of the
// dedicated live encoder. Details are only logged.
var errLiveEncoderUnavailable = errors.New("live encoder unavailable")

const (
	// processWaitDelay is how long to wait for the output of a transcode
	// process that has exited or has been killed.
	processWaitDelay = time.Second

	// maxDiagnostics is how much of a transcode process's messages is kept.
	maxDiagnostics = 64 * 1024
)

type liveEncoderTimeouts struct {
	// discovery limits a complete version and hardware codec discovery
	discovery time.Duration
	// retry is the minimum time between the end of a discovery and the next one
	retry time.Duration
	// trial limits a full hardware transcode trial of a single file
	trial time.Duration
	// startup limits a progressive stream up to its first byte
	startup time.Duration
}

var defaultLiveEncoderTimeouts = liveEncoderTimeouts{
	discovery: 12 * time.Second,
	retry:     time.Second,
	trial:     5 * time.Second,
	startup:   15 * time.Second,
}

// liveEncoder is a dedicated encoder for live transcodes. It may be a client of
// a remote encoder, so it may be slow or missing at any time. Its capabilities
// are discovered in the background, and again on demand after a failure.
type liveEncoder struct {
	ctx      context.Context
	path     string
	timeouts liveEncoderTimeouts
	// accelerated returns true if hardware codecs are wanted
	accelerated func() bool

	mutex sync.Mutex
	// encoder is the last complete discovery. It is never changed, only replaced.
	encoder *FFMpeg
	// tested is true if the hardware codecs of encoder are known
	tested bool
	// pending is closed when the running discovery ends. nil if none is running.
	pending chan struct{}
	ended   time.Time
}

func newLiveEncoder(ctx context.Context, path string, accelerated func() bool, timeouts liveEncoderTimeouts) *liveEncoder {
	ret := &liveEncoder{
		ctx:         ctx,
		path:        path,
		timeouts:    timeouts,
		accelerated: accelerated,
	}

	ret.mutex.Lock()
	defer ret.mutex.Unlock()
	ret.startDiscovery()

	return ret
}

// current returns the known encoder, or nil if it is not usable.
// assume lock is held
func (l *liveEncoder) current(usable func(encoder *FFMpeg) bool) *FFMpeg {
	if l.encoder == nil || (!l.tested && l.accelerated()) || !usable(l.encoder) {
		return nil
	}
	return l.encoder
}

// get returns the encoder if it is usable, waiting for a discovery if needed.
func (l *liveEncoder) get(ctx context.Context, usable func(encoder *FFMpeg) bool) (*FFMpeg, error) {
	l.mutex.Lock()
	if encoder := l.current(usable); encoder != nil {
		l.mutex.Unlock()
		return encoder, nil
	}

	pending := l.pending
	if pending == nil {
		if l.ctx.Err() != nil || time.Since(l.ended) < l.timeouts.retry {
			l.mutex.Unlock()
			return nil, errLiveEncoderUnavailable
		}
		pending = l.startDiscovery()
	}
	l.mutex.Unlock()

	select {
	case <-pending:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	l.mutex.Lock()
	defer l.mutex.Unlock()
	if encoder := l.current(usable); encoder != nil {
		return encoder, nil
	}
	return nil, errLiveEncoderUnavailable
}

// assume lock is held
func (l *liveEncoder) startDiscovery() chan struct{} {
	pending := make(chan struct{})
	l.pending = pending

	go func() {
		// testing hardware codecs takes a while on a remote encoder
		test := l.accelerated()
		encoder, err := l.discover(test)
		if err != nil && l.ctx.Err() == nil {
			logger.Warnf("[transcode] live encoder %s is not available: %v", l.path, err)
		}

		l.mutex.Lock()
		defer l.mutex.Unlock()
		if err == nil {
			l.encoder = encoder
			l.tested = test
		}
		l.pending = nil
		l.ended = time.Now()
		close(pending)
	}()

	return pending
}

func (l *liveEncoder) discover(testHardware bool) (*FFMpeg, error) {
	ctx, cancel := context.WithTimeout(l.ctx, l.timeouts.discovery)
	defer cancel()

	if err := checkExecutable(l.path); err != nil {
		return nil, err
	}

	encoder := &FFMpeg{ffmpeg: l.path}
	if err := encoder.getVersion(ctx); err != nil {
		return nil, fmt.Errorf("getting version: %w", err)
	}

	if testHardware {
		encoder.initHWSupport(ctx)
	}
	// codecs that were not tested in time are unknown, not unsupported
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("testing hardware codecs: %w", err)
	}

	return encoder, nil
}

// wait waits for a running discovery to end. The context must be cancelled
// first, which also prevents new ones.
func (l *liveEncoder) wait() {
	l.mutex.Lock()
	pending := l.pending
	l.mutex.Unlock()

	if pending != nil {
		<-pending
	}
}

// checkExecutable returns an error unless path is an absolute path to an
// executable file, so that it is never looked up somewhere else.
func checkExecutable(path string) error {
	if !filepath.IsAbs(path) {
		return errors.New("path is not absolute")
	}

	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || (runtime.GOOS != "windows" && info.Mode().Perm()&0111 == 0) {
		return errors.New("not an executable file")
	}

	return nil
}

// selectEncoder returns the encoder to use for a live transcode. getCodec
// returns the video codec that the transcode uses with a given encoder.
func (sm *StreamManager) selectEncoder(ctx context.Context, getCodec func(encoder *FFMpeg) VideoCodec) (*FFMpeg, error) {
	if sm.live == nil {
		return sm.encoder, nil
	}

	return sm.live.get(ctx, func(encoder *FFMpeg) bool {
		// software H264 on the live encoder is only used when asked for
		return getCodec(encoder) != VideoCodecLibX264 || !sm.config.GetTranscodeHardwareAcceleration()
	})
}

// canFullHWTranscode returns true if encoder can also decode and filter the file in hardware.
func (sm *StreamManager) canFullHWTranscode(ctx context.Context, encoder *FFMpeg, codec VideoCodec, vf *models.VideoFile, maxTranscodeSize int) (bool, error) {
	if !sm.config.GetTranscodeHardwareAcceleration() {
		return false, nil
	}

	if sm.live == nil {
		return encoder.hwCanFullHWTranscode(ctx, codec, vf, maxTranscodeSize)
	}

	switch codec {
	case VideoCodec{}, VideoCodecCopy, VideoCodecLibX264, VideoCodecVP9:
		return false, nil
	}

	ctx, cancel := context.WithTimeout(ctx, sm.live.timeouts.trial)
	defer cancel()

	return encoder.hwCanFullHWTranscode(ctx, codec, vf, maxTranscodeSize)
}

// fullHWTrial is a file that was successfully transcoded entirely in hardware.
type fullHWTrial struct {
	codec            VideoCodec
	path             string
	info             os.FileInfo
	maxTranscodeSize int
}

func (t *fullHWTrial) matches(other *fullHWTrial) bool {
	return t != nil && other != nil &&
		t.codec == other.codec &&
		t.path == other.path &&
		t.maxTranscodeSize == other.maxTranscodeSize &&
		os.SameFile(t.info, other.info) &&
		t.info.Size() == other.info.Size() &&
		t.info.ModTime().Equal(other.info.ModTime())
}

// diagnostics keeps the start of a process's messages and discards the rest,
// so that the process never blocks on them.
type diagnostics struct {
	buffer bytes.Buffer
}

func (d *diagnostics) Write(p []byte) (int, error) {
	if room := maxDiagnostics - d.buffer.Len(); room > 0 {
		d.buffer.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func (d *diagnostics) String() string {
	return d.buffer.String()
}
