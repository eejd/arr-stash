package ffmpeg

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"syscall"
	"time"

	"github.com/stashapp/stash/pkg/fsutil"
	"github.com/stashapp/stash/pkg/logger"
	"github.com/stashapp/stash/pkg/models"
)

// processExitTime is how long a process may keep running after it closed its output.
const processExitTime = 5 * time.Second

var errNoTranscodeOutput = errors.New("transcode process produced no output")

type StreamFormat struct {
	MimeType string
	Args     func(codec VideoCodec, videoFilter VideoFilter, videoOnly bool) Args
}

func CodecInit(codec VideoCodec) (args Args) {
	args = args.VideoCodec(codec)

	switch codec {
	// CPU Codecs
	case VideoCodecLibX264:
		args = append(args,
			"-pix_fmt", "yuv420p",
			"-preset", "veryfast",
			"-crf", "25",
			"-sc_threshold", "0",
		)
	case VideoCodecVP9:
		args = append(args,
			"-pix_fmt", "yuv420p",
			"-deadline", "realtime",
			"-cpu-used", "5",
			"-row-mt", "1",
			"-crf", "30",
			"-b:v", "0",
		)
	// HW Codecs
	case VideoCodecN264:
		args = append(args,
			"-rc", "vbr",
			"-cq", "15",
		)
	case VideoCodecN264H:
		args = append(args,
			"-profile", "p7",
			"-tune", "hq",
			"-profile", "high",
			"-rc", "vbr",
			"-rc-lookahead", "60",
			"-surfaces", "64",
			"-spatial-aq", "1",
			"-aq-strength", "15",
			"-cq", "15",
			"-coder", "cabac",
			"-b_ref_mode", "middle",
		)
	case VideoCodecI264, VideoCodecIVP9:
		args = append(args,
			"-global_quality", "20",
			"-preset", "faster",
		)
	case VideoCodecI264C:
		args = append(args,
			"-q", "20",
			"-preset", "faster",
		)
	case VideoCodecV264, VideoCodecVVP9:
		args = append(args,
			"-qp", "20",
		)
	case VideoCodecA264:
		args = append(args,
			"-quality", "speed",
		)
	case VideoCodecM264:
		args = append(args,
			"-realtime", "1",
		)
	case VideoCodecO264:
		args = append(args,
			"-preset", "superfast",
			"-crf", "25",
		)
	}

	return args
}

var (
	StreamTypeMP4 = StreamFormat{
		MimeType: MimeMp4Video,
		Args: func(codec VideoCodec, videoFilter VideoFilter, videoOnly bool) (args Args) {
			args = CodecInit(codec)
			args = append(args, "-movflags", "frag_keyframe+empty_moov")
			args = args.VideoFilter(videoFilter)
			if videoOnly {
				args = args.SkipAudio()
			} else {
				args = append(args, "-ac", "2")
			}
			args = args.Format(FormatMP4)
			return
		},
	}
	StreamTypeWEBM = StreamFormat{
		MimeType: MimeWebmVideo,
		Args: func(codec VideoCodec, videoFilter VideoFilter, videoOnly bool) (args Args) {
			args = CodecInit(codec)
			args = args.VideoFilter(videoFilter)
			if videoOnly {
				args = args.SkipAudio()
			} else {
				args = append(args, "-ac", "2")
			}
			args = args.Format(FormatWebm)
			return
		},
	}
	StreamTypeMKV = StreamFormat{
		MimeType: MimeMkvVideo,
		Args: func(codec VideoCodec, videoFilter VideoFilter, videoOnly bool) (args Args) {
			args = CodecInit(codec)
			if videoOnly {
				args = args.SkipAudio()
			} else {
				args = args.AudioCodec(AudioCodecLibOpus)
				args = append(args,
					"-b:a", "96k",
					"-vbr", "on",
					"-ac", "2",
				)
			}
			args = args.Format(FormatMatroska)
			return
		},
	}
)

type TranscodeOptions struct {
	StreamType StreamFormat
	VideoFile  *models.VideoFile
	Resolution string
	StartTime  float64
}

func (o TranscodeOptions) maxTranscodeSize(sm *StreamManager) int {
	if o.Resolution != "" {
		return models.StreamingResolutionEnum(o.Resolution).GetMaxResolution()
	}
	return sm.config.GetMaxStreamingTranscodeSize().GetMaxResolution()
}

func (o TranscodeOptions) FileGetCodec(sm *StreamManager, encoder *FFMpeg, maxTranscodeSize int) (codec VideoCodec) {
	needsResize := false

	if maxTranscodeSize != 0 {
		if o.VideoFile.Width > o.VideoFile.Height {
			needsResize = o.VideoFile.Width > maxTranscodeSize
		} else {
			needsResize = o.VideoFile.Height > maxTranscodeSize
		}
	}

	switch o.StreamType.MimeType {
	case MimeMp4Video:
		if !needsResize && o.VideoFile.VideoCodec == H264 {
			return VideoCodecCopy
		}
		codec = VideoCodecLibX264
		if hwcodec := encoder.hwCodecMP4Compatible(); hwcodec != nil && sm.config.GetTranscodeHardwareAcceleration() {
			codec = *hwcodec
		}
	case MimeWebmVideo:
		if !needsResize && (o.VideoFile.VideoCodec == Vp8 || o.VideoFile.VideoCodec == Vp9) {
			return VideoCodecCopy
		}
		codec = VideoCodecVP9
		if hwcodec := encoder.hwCodecWEBMCompatible(); hwcodec != nil && sm.config.GetTranscodeHardwareAcceleration() {
			codec = *hwcodec
		}
	case MimeMkvVideo:
		codec = VideoCodecCopy
	}

	return codec
}

func (o TranscodeOptions) makeStreamArgs(ctx context.Context, sm *StreamManager, encoder *FFMpeg) (Args, error) {
	maxTranscodeSize := o.maxTranscodeSize(sm)
	extraInputArgs := sm.config.GetLiveTranscodeInputArgs()
	extraOutputArgs := sm.config.GetLiveTranscodeOutputArgs()

	args := Args{"-hide_banner"}
	args = args.LogLevel(LogLevelError)

	codec := o.FileGetCodec(sm, encoder, maxTranscodeSize)

	fullhw, err := sm.canFullHWTranscode(ctx, encoder, codec, o.VideoFile, maxTranscodeSize)
	if err != nil {
		return nil, err
	}
	args = encoder.hwDeviceInit(args, codec, fullhw)
	args = append(args, extraInputArgs...)

	if o.StartTime != 0 {
		if codec == VideoCodecCopy {
			// #7103 - keep audio aligned with copied video, which can only start at a keyframe
			args = args.NoAccurateSeek()
		}
		args = args.Seek(o.StartTime)
	}

	args = args.Input(o.VideoFile.Path)

	videoOnly := ProbeAudioCodec(o.VideoFile.AudioCodec) == MissingUnsupported

	videoFilter := encoder.hwMaxResFilter(codec, o.VideoFile, maxTranscodeSize, fullhw)

	args = append(args, o.StreamType.Args(codec, videoFilter, videoOnly)...)

	args = append(args, extraOutputArgs...)

	args = args.Output("pipe:")

	return args, nil
}

func (sm *StreamManager) ServeTranscode(w http.ResponseWriter, r *http.Request, options TranscodeOptions) {
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(sm.context, cancel)
	defer stop()

	finished := make(chan struct{})
	defer close(finished)
	lockCtx := sm.lockManager.ReadLockUntil(ctx, options.VideoFile.Path, finished)
	defer lockCtx.Cancel()

	err := sm.streamTranscode(lockCtx, w, options)

	switch {
	case err == nil:
	case lockCtx.Err() != nil:
		// the viewer is gone, or the file or stream manager is about to be
		if r.Context().Err() == nil {
			http.Error(w, "live transcoding stopped", http.StatusServiceUnavailable)
		}
	case sm.live != nil:
		logger.Errorf("[transcode] error transcoding video file: %v", err)
		http.Error(w, errLiveEncoderUnavailable.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, errNoTranscodeOutput):
		// already logged with details
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		logger.Errorf("[transcode] error transcoding video file: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
	}
}

// streamTranscode transcodes a file into w. It returns after the transcode process has ended.
// Returns an error only if nothing has been written to w.
func (sm *StreamManager) streamTranscode(lockCtx *fsutil.LockContext, w http.ResponseWriter, options TranscodeOptions) error {
	ctx, cancel := context.WithCancel(lockCtx)
	defer cancel()

	// only limits the time until the first byte
	var startup *time.Timer
	if sm.live != nil {
		startup = time.AfterFunc(sm.live.timeouts.startup, cancel)
		defer startup.Stop()
	}

	encoder, err := sm.selectEncoder(ctx, func(encoder *FFMpeg) VideoCodec {
		return options.FileGetCodec(sm, encoder, options.maxTranscodeSize(sm))
	})
	if err != nil {
		return err
	}

	args, err := options.makeStreamArgs(ctx, sm, encoder)
	if err != nil {
		return err
	}

	cmd := encoder.Command(ctx, args)
	cmd.WaitDelay = processWaitDelay
	var messages diagnostics
	cmd.Stderr = &messages

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}

	if err := cmd.Start(); err != nil {
		return err
	}

	// a killed process can leave others behind that keep its output open
	stopClosing := context.AfterFunc(ctx, func() { stdout.Close() })
	defer stopClosing()

	output := bufio.NewReaderSize(stdout, 32*1024)
	_, readErr := output.Peek(1)
	started := readErr == nil
	if started && startup != nil && !startup.Stop() {
		// timed out just now, so the process is being killed
		started = false
		readErr = context.DeadlineExceeded
	}

	if started {
		readErr = copyTranscode(ctx, w, output, options.StreamType.MimeType)
	}

	if readErr == nil || errors.Is(readErr, io.EOF) {
		// the process should be about to exit
		exit := time.AfterFunc(processExitTime, cancel)
		defer exit.Stop()
	} else {
		cancel()
	}

	err = cmd.Wait()

	// don't log errors caused by the viewer leaving
	if lockCtx.Err() == nil && (readErr == nil || errors.Is(readErr, io.EOF)) {
		if e := messages.String(); e != "" {
			err = errors.New(e)
		}
		if err != nil {
			logger.Errorf("[transcode] ffmpeg error when running command <%s>: %v", strings.Join(cmd.Args, " "), err)
		}
	}

	if !started {
		return fmt.Errorf("%w: %w", errNoTranscodeOutput, readErr)
	}
	return nil
}

// copyTranscode writes the response for a transcode that has started.
func copyTranscode(ctx context.Context, w http.ResponseWriter, output io.Reader, mimeType string) error {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", mimeType)
	w.WriteHeader(http.StatusOK)

	// A paused viewer doesn't read, which blocks the write below. Give it a moment to
	// take the end of the stream when the transcode is stopped, then drop it.
	stop := context.AfterFunc(ctx, func() {
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(time.Second))
	})
	defer stop()

	_, err := io.Copy(w, output)
	if err != nil && ctx.Err() == nil && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		logger.Errorf("[transcode] error serving transcoded video file: %v", err)
	}

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	return err
}
