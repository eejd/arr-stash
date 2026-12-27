package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/stashapp/stash/pkg/fsutil"
	"github.com/stashapp/stash/pkg/logger"
	"github.com/stashapp/stash/pkg/models"
	"github.com/stashapp/stash/pkg/signedurl"
	"github.com/stashapp/stash/pkg/utils"

	"github.com/zencoder/go-dash/v3/mpd"
)

const (
	MimeHLS    string = "application/vnd.apple.mpegurl"
	MimeMpegTS string = "video/MP2T"
	MimeDASH   string = "application/dash+xml"

	segmentLength = 2

	maxSegmentWait  = 15 * time.Second
	monitorInterval = 200 * time.Millisecond

	// segment gap before counting a request as a seek and
	// restarting the transcode process at the requested segment
	maxSegmentGap = 5

	// maximum number of segments to generate
	// ahead of the currently streaming segment
	maxSegmentBuffer = 15

	// maximum idle time between segment requests before
	// stopping transcode and deleting cache folder
	maxIdleTime = 30 * time.Second

	resolutionParamKey = "resolution"
	// TODO - setting the apikey in here isn't ideal
	apiKeyParamKey = "apikey"
)

type StreamType struct {
	Name          string
	SegmentType   *SegmentType
	ServeManifest func(sm *StreamManager, w http.ResponseWriter, r *http.Request, vf *models.VideoFile, resolution string)
	Args          func(codec VideoCodec, segment int, videoFilter VideoFilter, videoOnly bool, outputDir string) Args
}

var (
	StreamTypeHLS = &StreamType{
		Name:          "hls",
		SegmentType:   SegmentTypeTS,
		ServeManifest: serveHLSManifest,
		Args: func(codec VideoCodec, segment int, videoFilter VideoFilter, videoOnly bool, outputDir string) (args Args) {
			args = CodecInit(codec)
			args = append(args,
				"-flags", "+cgop",
				"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%d)", segmentLength),
			)
			args = args.VideoFilter(videoFilter)
			if videoOnly {
				args = append(args, "-an")
			} else {
				args = append(args,
					"-c:a", "aac",
					"-ac", "2",
				)
			}
			args = append(args,
				"-sn",
				"-copyts",
				"-avoid_negative_ts", "disabled",
				"-f", "hls",
				"-start_number", fmt.Sprint(segment),
				"-hls_time", fmt.Sprint(segmentLength),
				"-hls_flags", "split_by_time",
				"-hls_segment_type", "mpegts",
				"-hls_playlist_type", "vod",
				"-hls_segment_filename", filepath.Join(outputDir, ".%d.ts"),
				filepath.Join(outputDir, "manifest.m3u8"),
			)
			return
		},
	}
	StreamTypeHLSCopy = &StreamType{
		Name:          "hls-copy",
		SegmentType:   SegmentTypeTS,
		ServeManifest: serveHLSManifest,
		Args: func(codec VideoCodec, segment int, videoFilter VideoFilter, videoOnly bool, outputDir string) (args Args) {
			args = CodecInit(codec)
			if videoOnly {
				args = append(args, "-an")
			} else {
				args = append(args,
					"-c:a", "aac",
					"-ac", "2",
				)
			}
			args = append(args,
				"-sn",
				"-copyts",
				"-avoid_negative_ts", "disabled",
				"-f", "hls",
				"-start_number", fmt.Sprint(segment),
				"-hls_time", fmt.Sprint(segmentLength),
				"-hls_flags", "split_by_time",
				"-hls_segment_type", "mpegts",
				"-hls_playlist_type", "vod",
				"-hls_segment_filename", filepath.Join(outputDir, ".%d.ts"),
				filepath.Join(outputDir, "manifest.m3u8"),
			)
			return
		},
	}
	StreamTypeDASHVideo = &StreamType{
		Name:          "dash-v",
		SegmentType:   SegmentTypeWEBMVideo,
		ServeManifest: serveDASHManifest,
		Args: func(codec VideoCodec, segment int, videoFilter VideoFilter, videoOnly bool, outputDir string) (args Args) {
			// only generate the actual init segment (init_v.webm)
			// when generating the first segment
			init := ".init"
			if segment == 0 {
				init = "init"
			}

			args = CodecInit(codec)
			args = append(args,
				"-force_key_frames", fmt.Sprintf("expr:gte(t,n_forced*%d)", segmentLength),
			)

			args = args.VideoFilter(videoFilter)
			args = append(args,
				"-copyts",
				"-avoid_negative_ts", "disabled",
				"-map", "0:v:0",
				"-f", "webm_chunk",
				"-chunk_start_index", fmt.Sprint(segment),
				"-header", filepath.Join(outputDir, init+"_v.webm"),
				filepath.Join(outputDir, ".%d_v.webm"),
			)
			return
		},
	}
	StreamTypeDASHAudio = &StreamType{
		Name:          "dash-a",
		SegmentType:   SegmentTypeWEBMAudio,
		ServeManifest: serveDASHManifest,
		Args: func(codec VideoCodec, segment int, videoFilter VideoFilter, videoOnly bool, outputDir string) (args Args) {
			// only generate the actual init segment (init_a.webm)
			// when generating the first segment
			init := ".init"
			if segment == 0 {
				init = "init"
			}
			args = append(args,
				"-c:a", "libopus",
				"-b:a", "96000",
				"-ar", "48000",
				"-copyts",
				"-avoid_negative_ts", "disabled",
				"-map", "0:a:0",
				"-f", "webm_chunk",
				"-chunk_start_index", fmt.Sprint(segment),
				"-audio_chunk_duration", fmt.Sprint(segmentLength*1000),
				"-header", filepath.Join(outputDir, init+"_a.webm"),
				filepath.Join(outputDir, ".%d_a.webm"),
			)
			return
		},
	}
)

type SegmentType struct {
	Format       string
	MimeType     string
	MakeFilename func(segment int) string
	ParseSegment func(str string) (int, error)
}

var (
	SegmentTypeTS = &SegmentType{
		Format:   "%d.ts",
		MimeType: MimeMpegTS,
		MakeFilename: func(segment int) string {
			return fmt.Sprintf("%d.ts", segment)
		},
		ParseSegment: func(str string) (int, error) {
			segment, err := strconv.Atoi(str)
			if err != nil || segment < 0 {
				err = ErrInvalidSegment
			}
			return segment, err
		},
	}
	SegmentTypeWEBMVideo = &SegmentType{
		Format:   "%d_v.webm",
		MimeType: MimeWebmVideo,
		MakeFilename: func(segment int) string {
			if segment == -1 {
				return "init_v.webm"
			} else {
				return fmt.Sprintf("%d_v.webm", segment)
			}
		},
		ParseSegment: func(str string) (int, error) {
			if str == "init" {
				return -1, nil
			} else {
				segment, err := strconv.Atoi(str)
				if err != nil || segment < 0 {
					err = ErrInvalidSegment
				}
				return segment, err
			}
		},
	}
	SegmentTypeWEBMAudio = &SegmentType{
		Format:   "%d_a.webm",
		MimeType: MimeWebmAudio,
		MakeFilename: func(segment int) string {
			if segment == -1 {
				return "init_a.webm"
			} else {
				return fmt.Sprintf("%d_a.webm", segment)
			}
		},
		ParseSegment: func(str string) (int, error) {
			if str == "init" {
				return -1, nil
			} else {
				segment, err := strconv.Atoi(str)
				if err != nil || segment < 0 {
					err = ErrInvalidSegment
				}
				return segment, err
			}
		},
	}
)

var ErrInvalidSegment = errors.New("invalid segment")

type StreamOptions struct {
	StreamType *StreamType
	VideoFile  *models.VideoFile
	Resolution string
	Hash       string
	Segment    string
}

// transcodeProcess is a transcode from the decision to start it until its owner
// goroutine has finished with the output directory. All fields are guarded by
// StreamManager.streamsMutex.
type transcodeProcess struct {
	cancel context.CancelFunc
	// cancelled is set if the process was stopped on purpose
	cancelled bool
	// started is set when the process is running
	started bool
	// progress is set when the process has written something
	progress    bool
	outputDir   string
	segmentType *SegmentType
	// first is the segment that the process started at
	first int
	// segment is the last one that the process has written
	segment int
}

// shutdownWaitTime is how long to wait for killed processes when shutting down.
const shutdownWaitTime = 10 * time.Second

// The details of these are only logged, because they contain paths and commands.
var (
	errTranscodeFailed     = errors.New("transcode failed")
	errSegmentNotGenerated = errors.New("transcode ended without the requested segment")
)

type waitingSegment struct {
	segmentType *SegmentType
	idx         int
	file        string
	path        string
	accessed    time.Time
	available   chan error
	done        atomic.Bool
}

type runningStream struct {
	dir              string
	streamType       *StreamType
	vf               *models.VideoFile
	maxTranscodeSize int
	outputDir        string

	waitingSegments []*waitingSegment
	tp              *transcodeProcess
	lastAccessed    time.Time
	lastSegment     int

	// fullHW is the last successful trial with the live encoder.
	// It is only used by the owner of tp.
	fullHW *fullHWTrial
}

func (t StreamType) String() string {
	return t.Name
}

func (t StreamType) FileDir(hash string, maxTranscodeSize int) string {
	if maxTranscodeSize == 0 {
		return fmt.Sprintf("%s_%s", hash, t)
	} else {
		return fmt.Sprintf("%s_%s_%d", hash, t, maxTranscodeSize)
	}
}

func HLSGetCodec(sm *StreamManager, encoder *FFMpeg, name string) (codec VideoCodec) {
	switch name {
	case "hls":
		codec = VideoCodecLibX264
		if hwcodec := encoder.hwCodecHLSCompatible(); hwcodec != nil && sm.config.GetTranscodeHardwareAcceleration() {
			codec = *hwcodec
		}
	case "dash-v":
		codec = VideoCodecVP9
		if hwcodec := encoder.hwCodecWEBMCompatible(); hwcodec != nil && sm.config.GetTranscodeHardwareAcceleration() {
			codec = *hwcodec
		}
	case "hls-copy":
		codec = VideoCodecCopy
	}

	return codec
}

func (s *runningStream) makeStreamArgs(ctx context.Context, sm *StreamManager, encoder *FFMpeg, segment int) (Args, error) {
	extraInputArgs := sm.config.GetLiveTranscodeInputArgs()
	extraOutputArgs := sm.config.GetLiveTranscodeOutputArgs()

	args := Args{"-hide_banner"}
	args = args.LogLevel(LogLevelError)

	codec := HLSGetCodec(sm, encoder, s.streamType.Name)

	fullhw, err := s.canFullHWTranscode(ctx, sm, encoder, codec)
	if err != nil {
		return nil, err
	}
	args = encoder.hwDeviceInit(args, codec, fullhw)
	args = append(args, extraInputArgs...)

	if segment > 0 {
		args = args.Seek(float64(segment * segmentLength))
	}

	args = args.Input(s.vf.Path)

	videoOnly := ProbeAudioCodec(s.vf.AudioCodec) == MissingUnsupported

	videoFilter := encoder.hwMaxResFilter(codec, s.vf, s.maxTranscodeSize, fullhw)

	args = append(args, s.streamType.Args(codec, segment, videoFilter, videoOnly, s.outputDir)...)

	args = append(args, extraOutputArgs...)

	return args, nil
}

// canFullHWTranscode is like the method of StreamManager, but doesn't repeat a
// successful trial of an unchanged file with the live encoder on every seek.
func (s *runningStream) canFullHWTranscode(ctx context.Context, sm *StreamManager, encoder *FFMpeg, codec VideoCodec) (bool, error) {
	var trial *fullHWTrial
	if sm.live != nil && sm.config.GetTranscodeHardwareAcceleration() {
		if info, err := os.Stat(s.vf.Path); err == nil {
			trial = &fullHWTrial{codec: codec, path: s.vf.Path, info: info, maxTranscodeSize: s.maxTranscodeSize}
		}
	}
	if s.fullHW.matches(trial) {
		return true, nil
	}

	s.fullHW = nil
	ret, err := sm.canFullHWTranscode(ctx, encoder, codec, s.vf, s.maxTranscodeSize)
	if ret {
		s.fullHW = trial
	}
	return ret, err
}

// checkSegments renames temp segments that have been completely generated.
// existing segments are not replaced - if a segment is generated
// multiple times, then only the first one is kept.
func (tp *transcodeProcess) checkSegments(finished bool, success bool) {
	doSegment := func(filename string) {
		if filename != "" {
			oldPath := filepath.Join(tp.outputDir, filename)
			newPath := filepath.Join(tp.outputDir, filename[1:])
			if !segmentExists(newPath) {
				_ = os.Rename(oldPath, newPath)
			} else {
				os.Remove(oldPath)
			}
		}
	}

	var lastFilename string
	for i := tp.segment; ; i++ {
		filename := fmt.Sprintf("."+tp.segmentType.Format, i)
		if segmentExists(filepath.Join(tp.outputDir, filename)) {
			// this segment exists so the previous segment is valid
			doSegment(lastFilename)
		} else {
			// if the transcode process has exited then
			// we need to do something with the last segment
			if finished {
				if success {
					// if the process exited successfully then
					// count the last segment as valid
					doSegment(lastFilename)
				} else if lastFilename != "" {
					// if the process exited unsuccessfully then just delete
					// the last segment, it's probably incomplete
					os.Remove(filepath.Join(tp.outputDir, lastFilename))
				}
			}
			break
		}

		lastFilename = filename
		tp.segment = i
		tp.progress = true
	}
}

func lastSegment(vf *models.VideoFile) int {
	return int(math.Ceil(vf.Duration/segmentLength)) - 1
}

func segmentExists(path string) bool {
	exists, _ := fsutil.FileExists(path)
	return exists
}

// serveHLSManifest serves a generated HLS playlist. The URLs for the segments
// are of the form {r.URL}/%d.ts{?urlQuery} where %d is the segment index.
func serveHLSManifest(sm *StreamManager, w http.ResponseWriter, r *http.Request, vf *models.VideoFile, resolution string) {
	if sm.cacheDir == "" {
		logger.Error("[transcode] cannot live transcode with HLS because cache dir is unset")
		http.Error(w, "cannot live transcode with HLS because cache dir is unset", http.StatusServiceUnavailable)
		return
	}

	probeResult, err := sm.ffprobe.NewVideoFile(vf.Path)
	if err != nil {
		logger.Warnf("[transcode] error generating HLS manifest: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	prefix := r.Header.Get("X-Forwarded-Prefix")

	baseUrl := *r.URL
	baseUrl.RawQuery = ""
	baseURL := prefix + baseUrl.String()

	urlQuery := url.Values{}

	copyAuthParams(urlQuery, r.URL.Query())

	if resolution != "" {
		urlQuery.Set(resolutionParamKey, resolution)
	}

	segQuery := ""
	if len(urlQuery) > 0 {
		segQuery = "?" + urlQuery.Encode()
	}

	var buf bytes.Buffer

	fmt.Fprint(&buf, "#EXTM3U\n")
	fmt.Fprint(&buf, "#EXT-X-VERSION:3\n")
	fmt.Fprint(&buf, "#EXT-X-MEDIA-SEQUENCE:0\n")
	fmt.Fprintf(&buf, "#EXT-X-TARGETDURATION:%d\n", segmentLength)
	fmt.Fprint(&buf, "#EXT-X-PLAYLIST-TYPE:VOD\n")

	leftover := probeResult.FileDuration
	segment := 0

	for leftover > 0 {
		thisLength := float64(segmentLength)
		if leftover < thisLength {
			thisLength = leftover
		}

		fmt.Fprintf(&buf, "#EXTINF:%f,\n", thisLength)
		fmt.Fprintf(&buf, "%s/%d.ts%s\n", baseURL, segment, segQuery)

		leftover -= thisLength
		segment++
	}

	fmt.Fprint(&buf, "#EXT-X-ENDLIST\n")

	w.Header().Set("Content-Type", MimeHLS)
	utils.ServeStaticContent(w, r, buf.Bytes())
}

// Forward auth params to segment URLs. API key takes precedence
// over signed params since it is explicitly configured by the user.
// TODO - this needs to be handled outside of this package
func copyAuthParams(dest url.Values, src url.Values) {
	apikey := src.Get(apiKeyParamKey)
	if apikey != "" {
		dest.Set(apiKeyParamKey, apikey)
	} else {
		cid := src.Get(signedurl.CIDParam)
		expires := src.Get(signedurl.ExpiresParam)
		sig := src.Get(signedurl.SigParam)
		if cid != "" && expires != "" && sig != "" {
			dest.Set(signedurl.CIDParam, cid)
			dest.Set(signedurl.ExpiresParam, expires)
			dest.Set(signedurl.SigParam, sig)
		}
	}
}

// serveDASHManifest serves a generated DASH manifest.
func serveDASHManifest(sm *StreamManager, w http.ResponseWriter, r *http.Request, vf *models.VideoFile, resolution string) {
	if sm.cacheDir == "" {
		logger.Error("[transcode] cannot live transcode with DASH because cache dir is unset")
		http.Error(w, "cannot live transcode files with DASH because cache dir is unset", http.StatusServiceUnavailable)
		return
	}

	probeResult, err := sm.ffprobe.NewVideoFile(vf.Path)
	if err != nil {
		logger.Warnf("[transcode] error generating DASH manifest: %v", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var framerate string
	var videoWidth int
	var videoHeight int
	videoStream := probeResult.VideoStream
	if videoStream != nil {
		framerate = videoStream.AvgFrameRate
		videoWidth = videoStream.Width
		videoHeight = videoStream.Height
	} else {
		// extract the framerate fraction from the file framerate
		// framerates 0.1% below round numbers are common,
		// attempt to infer when this is the case
		fileFramerate := vf.FrameRate
		rate1001, off1001 := math.Modf(fileFramerate * 1.001)
		var numerator int
		var denominator int
		switch {
		case off1001 < 0.005:
			numerator = int(rate1001) * 1000
			denominator = 1001
		case off1001 > 0.995:
			numerator = (int(rate1001) + 1) * 1000
			denominator = 1001
		default:
			numerator = int(fileFramerate * 1000)
			denominator = 1000
		}
		framerate = fmt.Sprintf("%d/%d", numerator, denominator)
		videoHeight = vf.Height
		videoWidth = vf.Width
	}

	urlQuery := url.Values{}

	// Forward auth params to segment URLs. API key takes precedence
	// over signed params since it is explicitly configured by the user.
	// TODO - this needs to be handled outside of this package
	copyAuthParams(urlQuery, r.URL.Query())

	maxTranscodeSize := sm.config.GetMaxStreamingTranscodeSize().GetMaxResolution()
	if resolution != "" {
		maxTranscodeSize = models.StreamingResolutionEnum(resolution).GetMaxResolution()
		urlQuery.Set(resolutionParamKey, resolution)
	}
	if maxTranscodeSize != 0 {
		videoSize := videoHeight
		if videoWidth < videoSize {
			videoSize = videoWidth
		}

		if maxTranscodeSize < videoSize {
			scaleFactor := float64(maxTranscodeSize) / float64(videoSize)
			videoWidth = int(float64(videoWidth) * scaleFactor)
			videoHeight = int(float64(videoHeight) * scaleFactor)
		}
	}

	urlQueryString := ""
	if len(urlQuery) > 0 {
		urlQueryString = "?" + urlQuery.Encode()
	}

	mediaDuration := mpd.Duration(time.Duration(probeResult.FileDuration * float64(time.Second)))
	m := mpd.NewMPD(mpd.DASH_PROFILE_LIVE, mediaDuration.String(), "PT4.0S")

	prefix := r.Header.Get("X-Forwarded-Prefix")

	baseUrl := r.URL.JoinPath("/")
	baseUrl.RawQuery = ""
	m.BaseURL = prefix + baseUrl.String()

	video, _ := m.AddNewAdaptationSetVideo(MimeWebmVideo, "progressive", true, 1)

	_, _ = video.SetNewSegmentTemplate(2, "init_v.webm"+urlQueryString, "$Number$_v.webm"+urlQueryString, 0, 1)
	_, _ = video.AddNewRepresentationVideo(200000, "vp09.00.40.08", "0", framerate, int64(videoWidth), int64(videoHeight))

	if ProbeAudioCodec(vf.AudioCodec) != MissingUnsupported {
		audio, _ := m.AddNewAdaptationSetAudio(MimeWebmAudio, true, 1, "und")
		_, _ = audio.SetNewSegmentTemplate(2, "init_a.webm"+urlQueryString, "$Number$_a.webm"+urlQueryString, 0, 1)
		_, _ = audio.AddNewRepresentationAudio(48000, 96000, "opus", "1")
	}

	var buf bytes.Buffer
	_ = m.Write(&buf)

	w.Header().Set("Content-Type", MimeDASH)
	utils.ServeStaticContent(w, r, buf.Bytes())
}

func (sm *StreamManager) ServeManifest(w http.ResponseWriter, r *http.Request, streamType *StreamType, vf *models.VideoFile, resolution string) {
	streamType.ServeManifest(sm, w, r, vf, resolution)
}

func (sm *StreamManager) serveWaitingSegment(w http.ResponseWriter, r *http.Request, segment *waitingSegment) {
	select {
	case <-r.Context().Done():
		break
	case err := <-segment.available:
		switch {
		case err == nil:
			logger.Tracef("[transcode] streaming segment file %s", segment.file)
			w.Header().Set("Content-Type", segment.segmentType.MimeType)
			utils.ServeStaticFile(w, r, segment.path)
		case errors.Is(err, context.Canceled):
			// the file or the stream manager is about to be gone
			http.Error(w, "live transcoding stopped", http.StatusServiceUnavailable)
		case errors.Is(err, errLiveEncoderUnavailable):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		default:
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}
	segment.done.Store(true)
}

func (sm *StreamManager) ServeSegment(w http.ResponseWriter, r *http.Request, options StreamOptions) {
	if sm.cacheDir == "" {
		logger.Error("[transcode] cannot live transcode files because cache dir is unset")
		http.Error(w, "cannot live transcode files because cache dir is unset", http.StatusServiceUnavailable)
		return
	}

	if options.Hash == "" {
		http.Error(w, "invalid hash", http.StatusBadRequest)
		return
	}

	streamType := options.StreamType

	segment, err := streamType.SegmentType.ParseSegment(options.Segment)
	// error if segment is past the end of the video
	if err != nil || segment > lastSegment(options.VideoFile) {
		http.Error(w, "invalid segment", http.StatusBadRequest)
		return
	}

	maxTranscodeSize := sm.config.GetMaxStreamingTranscodeSize().GetMaxResolution()
	if options.Resolution != "" {
		maxTranscodeSize = models.StreamingResolutionEnum(options.Resolution).GetMaxResolution()
	}

	dir := options.StreamType.FileDir(options.Hash, maxTranscodeSize)
	outputDir := filepath.Join(sm.cacheDir, dir)

	name := streamType.SegmentType.MakeFilename(segment)
	file := filepath.Join(dir, name)

	sm.streamsMutex.Lock()

	if sm.runningStreams == nil {
		sm.streamsMutex.Unlock()
		http.Error(w, "live transcoding stopped", http.StatusServiceUnavailable)
		return
	}

	stream := sm.runningStreams[dir]
	if stream == nil {
		stream = &runningStream{
			dir:              dir,
			streamType:       options.StreamType,
			vf:               options.VideoFile,
			maxTranscodeSize: maxTranscodeSize,
			outputDir:        outputDir,

			// initialize to cap 10 to avoid reallocations
			waitingSegments: make([]*waitingSegment, 0, 10),
		}
		sm.runningStreams[dir] = stream
	}

	now := time.Now()
	stream.lastAccessed = now
	if segment != -1 {
		stream.lastSegment = segment
	}

	waitingSegment := &waitingSegment{
		segmentType: streamType.SegmentType,
		idx:         segment,
		file:        file,
		path:        filepath.Join(sm.cacheDir, file),
		accessed:    now,
		available:   make(chan error, 1),
	}
	stream.waitingSegments = append(stream.waitingSegments, waitingSegment)

	sm.streamsMutex.Unlock()

	sm.serveWaitingSegment(w, r, waitingSegment)
}

// startTranscode reserves the stream for a new transcode process and starts it
// in the background. Assume lock is held.
func (sm *StreamManager) startTranscode(stream *runningStream, segment int) {
	logger.Debugf("[transcode] starting transcode for %s at segment #%d", stream.dir, segment)

	ctx, cancel := context.WithCancel(sm.context)
	tp := &transcodeProcess{
		cancel:      cancel,
		outputDir:   stream.outputDir,
		segmentType: stream.streamType.SegmentType,
		first:       segment,
		segment:     segment,
	}
	stream.tp = tp

	sm.transcodes.Go(func() {
		err := sm.runTranscode(ctx, stream, tp, segment)
		sm.finishTranscode(stream, tp, err)
	})
}

// runTranscode runs the transcode process of a stream until it exits.
// It must not hold the lock while waiting for anything.
func (sm *StreamManager) runTranscode(ctx context.Context, stream *runningStream, tp *transcodeProcess, segment int) error {
	if err := os.MkdirAll(stream.outputDir, os.ModePerm); err != nil {
		return err
	}

	lockCtx := sm.lockManager.ReadLock(ctx, stream.vf.Path)
	defer lockCtx.Cancel()

	encoder, err := sm.selectEncoder(lockCtx, func(encoder *FFMpeg) VideoCodec {
		return HLSGetCodec(sm, encoder, stream.streamType.Name)
	})
	if err != nil {
		return err
	}

	args, err := stream.makeStreamArgs(lockCtx, sm, encoder, segment)
	if err != nil {
		return err
	}

	cmd := encoder.Command(lockCtx, args)
	cmd.WaitDelay = processWaitDelay
	var stdout, stderr diagnostics
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	logger.Tracef("[transcode] running %s", cmd)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("error starting transcode process: %w", err)
	}

	sm.streamsMutex.Lock()
	tp.started = true
	sm.streamsMutex.Unlock()

	err = cmd.Wait()
	if errors.Is(err, exec.ErrWaitDelay) {
		// the process itself was successful
		err = nil
	}
	if err != nil && lockCtx.Err() != nil {
		return lockCtx.Err()
	}

	messages := stderr.String()
	if messages == "" {
		messages = stdout.String()
	}
	if messages == "" {
		return err
	}

	messageErr := fmt.Errorf("ffmpeg error when running command <%s>: %s", strings.Join(cmd.Args, " "), messages)
	if err == nil {
		// some errors in the file don't stop the transcode
		logger.Errorf("[transcode] %v", messageErr)
		return nil
	}
	return messageErr
}

// finishTranscode releases the stream after its transcode process has ended.
// err is nil if the process was successful.
func (sm *StreamManager) finishTranscode(stream *runningStream, tp *transcodeProcess, err error) {
	sm.streamsMutex.Lock()
	defer sm.streamsMutex.Unlock()

	// make sure that cancel is called to prevent memory leaks
	tp.cancel()

	if tp.started {
		// clear remaining segments after ffmpeg exit
		tp.checkSegments(true, err == nil)
	}

	stream.tp = nil

	// waiting segments are picked up by the next process if this one was stopped on purpose
	if tp.cancelled {
		return
	}

	success := err == nil
	stopped := errors.Is(err, context.Canceled)
	if !success && !stopped {
		logger.Errorf("[transcode] %v", err)
	}
	switch {
	case stopped:
	case sm.live != nil:
		err = errLiveEncoderUnavailable
	case success:
		err = errSegmentNotGenerated
	default:
		err = errTranscodeFailed
	}

	waiting := stream.waitingSegments[:0]
	for _, segment := range stream.waitingSegments {
		idx := segment.startIndex()
		switch {
		case segment.exists():
			segment.available <- nil
		case !stopped && idx != tp.first && (success || tp.progress):
			// A process that starts at this segment may still generate it. ffmpeg
			// also reports success if it could not read the rest of the file.
			waiting = append(waiting, segment)
		default:
			if success {
				logger.Warnf("[transcode] transcode ended without generating segment file %s", segment.file)
			}
			segment.available <- err
		}
	}
	stream.waitingSegments = waiting
}

// assume lock is held
func (sm *StreamManager) stopTranscode(stream *runningStream) {
	tp := stream.tp
	if tp != nil {
		tp.cancelled = true
		tp.cancel()
	}
}

func (sm *StreamManager) checkTranscode(stream *runningStream, now time.Time) {
	if len(stream.waitingSegments) == 0 && stream.lastAccessed.Add(maxIdleTime).Before(now) {
		// Stream expired. Cancel the transcode process and delete the files
		logger.Debugf("[transcode] stream for %s not accessed recently. Cancelling transcode and removing files", stream.dir)

		if stream.tp != nil {
			// the files are deleted only after the old process exits
			sm.stopTranscode(stream)
			return
		}
		sm.removeTranscodeFiles(stream)

		delete(sm.runningStreams, stream.dir)
		return
	}

	// a full buffer somewhere else is no reason to stop a process that is waited for
	if stream.tp != nil && len(stream.waitingSegments) == 0 {
		if sm.live != nil && !stream.tp.progress {
			// don't let the next request wait for an encoder that may be stuck
			logger.Debugf("[transcode] stopping transcode for %s, nothing is waiting for it to start", stream.dir)
			sm.stopTranscode(stream)
			return
		}

		segmentType := stream.streamType.SegmentType
		segment := stream.lastSegment
		// if all segments up to maxSegmentBuffer exist, stop transcode
		for i := segment; i < segment+maxSegmentBuffer; i++ {
			if !segmentExists(filepath.Join(stream.outputDir, segmentType.MakeFilename(i))) {
				return
			}
		}

		logger.Debugf("[transcode] stopping transcode for %s, buffer is full", stream.dir)
		sm.stopTranscode(stream)
	}
}

// checkAvailable resolves the segment if it exists or has been waited for too long.
// assume lock is held
func (sm *StreamManager) checkAvailable(stream *runningStream, s *waitingSegment, now time.Time) bool {
	if s.exists() {
		if s.idx == -1 && stream.tp != nil && stream.tp.started && stream.tp.first == 0 {
			// init segments are not covered by checkSegments
			stream.tp.progress = true
		}
		s.available <- nil
		return true
	} else if s.accessed.Add(maxSegmentWait).Before(now) {
		err := fmt.Errorf("timed out waiting for segment file %s to be generated", s.file)
		logger.Errorf("[transcode] %v", err)
		if sm.live != nil {
			err = errLiveEncoderUnavailable
			// the process may be stuck for good, so don't let the next request wait for it
			sm.stopTranscode(stream)
		}
		s.available <- err
		return true
	}
	return false
}

// exists returns true if the segment has been completely generated.
func (s *waitingSegment) exists() bool {
	if !segmentExists(s.path) {
		return false
	}
	if s.idx != -1 {
		return true
	}

	// The init segment has no temporary name, so it can be seen while it is still empty.
	// It is complete once the process has started on the first segment.
	first := s.segmentType.MakeFilename(0)
	dir := filepath.Dir(s.path)
	return segmentExists(filepath.Join(dir, "."+first)) || segmentExists(filepath.Join(dir, first))
}

// startIndex returns the segment that a transcode has to start at to generate this one.
// The init segment is generated along with segment 0.
func (s *waitingSegment) startIndex() int {
	return max(s.idx, 0)
}

// ensureTranscode will start a new transcode process if the transcode
// is more than maxSegmentGap behind the requested segment
func (sm *StreamManager) ensureTranscode(stream *runningStream, segment *waitingSegment) bool {
	segmentIdx := segment.startIndex()
	tp := stream.tp
	if tp == nil {
		sm.startTranscode(stream, segmentIdx)
		return true
	} else if tp.cancelled {
		// wait for the old process to exit
		return true
	} else if segmentIdx < tp.segment || tp.segment+maxSegmentGap < segmentIdx {
		// only stop the transcode process here - it will be restarted only
		// after the old process exits as stream.tp will then be nil.
		sm.stopTranscode(stream)
		return true
	}
	return false
}

// runs every monitorInterval
func (sm *StreamManager) monitorStreams(now time.Time) {
	sm.streamsMutex.Lock()
	defer sm.streamsMutex.Unlock()

	for _, stream := range sm.runningStreams {
		if stream.tp != nil && stream.tp.started {
			stream.tp.checkSegments(false, false)
		}

		transcodeStarted := false
		oldest := true
		temp := stream.waitingSegments[:0]
		for _, segment := range stream.waitingSegments {
			remove := false
			if segment.done.Load() || sm.checkAvailable(stream, segment, now) {
				remove = true
			} else if oldest {
				// Only the oldest request decides where to transcode. Otherwise, requests for
				// distant segments would stop each other's process before it generates anything.
				oldest = false
				transcodeStarted = sm.ensureTranscode(stream, segment)
			}
			if !remove {
				temp = append(temp, segment)
			}
		}
		stream.waitingSegments = temp

		if !transcodeStarted {
			sm.checkTranscode(stream, now)
		}
	}
}

// assume lock is held
func (sm *StreamManager) removeTranscodeFiles(stream *runningStream) {
	path := stream.outputDir
	if err := os.RemoveAll(path); err != nil {
		logger.Warnf("[transcode] error removing segment directory %s: %v", path, err)
	}
}

// stopAndRemoveAll stops all current streams and removes all cache files
func (sm *StreamManager) stopAndRemoveAll() {
	sm.streamsMutex.Lock()

	streams := sm.runningStreams
	// ensure nothing else can use the map
	sm.runningStreams = nil

	for _, stream := range streams {
		for _, segment := range stream.waitingSegments {
			segment.available <- context.Canceled
		}
		stream.waitingSegments = nil
		sm.stopTranscode(stream)
	}

	sm.streamsMutex.Unlock()

	finished := make(chan struct{})
	go func() {
		sm.transcodes.Wait()
		if sm.live != nil {
			sm.live.wait()
		}
		close(finished)
	}()

	timeout := time.NewTimer(shutdownWaitTime)
	defer timeout.Stop()
	select {
	case <-finished:
	case <-timeout.C:
		logger.Warn("[transcode] some transcode processes could not be stopped")
	}

	sm.streamsMutex.Lock()
	defer sm.streamsMutex.Unlock()
	for _, stream := range streams {
		// don't remove files that are still being written
		if stream.tp == nil {
			sm.removeTranscodeFiles(stream)
		}
	}
}
