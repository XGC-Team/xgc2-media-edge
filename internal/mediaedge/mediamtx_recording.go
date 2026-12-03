package mediaedge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	mtx "github.com/lxk36/xgc2-media-edge/internal/mediamtx"
)

const (
	defaultRecordingFenceTimeout = 600 * time.Millisecond
	recordingFenceRetryInterval  = 25 * time.Millisecond
)

type mediaMTXRecording struct {
	server      *MediaMTXServer
	source      *mediaMTXSource
	root        string
	path        string
	reservation *recordingCapacityReservation

	fenceMu         sync.Mutex
	mu              sync.RWMutex
	manifest        RecordingManifest
	timer           *time.Timer
	stopRequested   bool
	fencePending    bool
	uncertainEnable bool
	enableFailed    bool
	finalized       bool
	stopOnce        sync.Once
	done            chan struct{}
}

func (server *MediaMTXServer) capacityLedger() *recordingCapacityLedger {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.recordingLedger == nil {
		server.recordingLedger = newRecordingCapacityLedger(nil)
	}
	return server.recordingLedger
}

func (server *MediaMTXServer) recordingFenceTimeout() time.Duration {
	server.mu.RLock()
	budget := server.recordingFenceBudget
	server.mu.RUnlock()
	if budget > 0 {
		return budget
	}
	return defaultRecordingFenceTimeout
}

func (server *MediaMTXServer) processDone() <-chan struct{} {
	if server == nil || server.process == nil {
		return nil
	}
	return server.process.Done()
}

func (server *MediaMTXServer) processExited() bool {
	done := server.processDone()
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func (item *mediaMTXRecording) releaseReservation() {
	if item == nil || item.reservation == nil {
		return
	}
	item.reservation.Release()
}

func (server *MediaMTXServer) prepareMediaMTXRecording() error {
	config := server.config.Recording
	if !config.enabled() {
		return nil
	}
	if err := os.MkdirAll(config.Root, 0o750); err != nil {
		return fmt.Errorf("create media recording root: %w", err)
	}
	root, err := filepath.EvalSymlinks(config.Root)
	if err != nil {
		return fmt.Errorf("resolve media recording root: %w", err)
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("make media recording root absolute: %w", err)
	}
	root = filepath.Clean(root)
	dir, err := openRecordingRootDir(root)
	if err != nil {
		return fmt.Errorf("inspect media recording root: %w", err)
	}
	_, statErr := statRecordingDirFD(dir)
	_ = dir.Close()
	if statErr != nil {
		return fmt.Errorf("inspect media recording root: %w", statErr)
	}
	server.config.Recording.Root = root
	return server.loadMediaMTXRecordingHistory()
}

func (server *MediaMTXServer) loadMediaMTXRecordingHistory() error {
	entries, err := os.ReadDir(server.config.Recording.Root)
	if err != nil {
		return fmt.Errorf("list media recording root: %w", err)
	}
	history := make(map[string]RecordingManifest)
	for _, entry := range entries {
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !stableSourceID.MatchString(entry.Name()) {
			continue
		}
		manifestPath, err := recordingPathWithinRoot(server.config.Recording.Root, entry.Name(), recordingManifestName)
		if err != nil {
			continue
		}
		info, err := os.Lstat(manifestPath)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > 1<<20 {
			continue
		}
		file, err := os.Open(manifestPath)
		if err != nil {
			continue
		}
		var manifest RecordingManifest
		decodeErr := json.NewDecoder(io.LimitReader(file, 1<<20)).Decode(&manifest)
		_ = file.Close()
		if decodeErr != nil || manifest.SchemaVersion != recordingManifestSchema || manifest.RecordingID != entry.Name() {
			continue
		}
		switch manifest.State {
		case RecordingWaiting, RecordingActive, RecordingStopping:
			now := time.Now().UTC()
			manifest.State = RecordingFailed
			manifest.StoppedAt = &now
			manifest.FailureReason = "media edge restarted before MediaMTX recording finalized"
			if err := writeRecordingManifest(server.config.Recording.Root, manifest); err != nil {
				return fmt.Errorf("recover interrupted MediaMTX recording %q: %w", manifest.RecordingID, err)
			}
		}
		history[manifest.RecordingID] = manifest
	}
	server.mu.Lock()
	for id, manifest := range history {
		server.recordingHistory[id] = manifest
	}
	server.mu.Unlock()
	return nil
}

func (server *MediaMTXServer) StartRecording(
	ctx context.Context,
	sourceID string,
	request StartRecordingRequest,
) (RecordingManifest, error) {
	operationContext, finishOperation, err := server.beginOperation(ctx)
	if err != nil {
		return RecordingManifest{}, err
	}
	defer finishOperation()
	if !server.config.Recording.enabled() {
		return RecordingManifest{}, ErrRecordingDisabled
	}
	if request.DurationSeconds < 1 {
		return RecordingManifest{}, errors.New("recording durationSeconds must be a positive integer")
	}
	maximumDurationSeconds := int64(server.config.Recording.MaxDuration / time.Second)
	if request.DurationSeconds > maximumDurationSeconds {
		return RecordingManifest{}, fmt.Errorf("recording duration exceeds configured maximum of %s", server.config.Recording.MaxDuration)
	}
	source := server.source(sourceID)
	if source == nil {
		return RecordingManifest{}, fmt.Errorf("media source %q was not found", sourceID)
	}
	requestedDuration := time.Duration(request.DurationSeconds) * time.Second
	source.recordingLifecycleMu.Lock()
	defer source.recordingLifecycleMu.Unlock()
	source.mu.Lock()
	conflict := source.recordingID != ""
	source.mu.Unlock()
	if conflict {
		return RecordingManifest{}, ErrRecordingConflict
	}
	reservation, err := server.capacityLedger().Reserve(server.config.Recording, requestedDuration)
	if err != nil {
		return RecordingManifest{}, err
	}
	defer func() {
		if reservation != nil {
			reservation.Release()
		}
	}()
	if err := source.acquire(operationContext); err != nil {
		return RecordingManifest{}, fmt.Errorf("activate media source %q: %w", sourceID, err)
	}
	pending := true
	defer func() {
		if pending {
			source.releasePending("")
		}
	}()
	source.requestKeyframeAsync(true)
	if err := server.waitForMediaMTXPath(operationContext, sourceID); err != nil {
		return RecordingManifest{}, fmt.Errorf("activate media source %q for recording: %w", sourceID, err)
	}
	if server.isClosing() {
		return RecordingManifest{}, errors.New("media edge is closing")
	}
	recordingID, err := newSnapshotID()
	if err != nil {
		return RecordingManifest{}, err
	}
	recordingDirectory, err := createRecordingDirectoryAnchored(server.config.Recording.Root, recordingID, reservation)
	if err != nil {
		return RecordingManifest{}, err
	}
	reservation.AttachRecordingDir(recordingID)
	keepDirectory := false
	defer func() {
		if !keepDirectory {
			_ = os.Remove(filepath.Join(recordingDirectory, recordingManifestName))
			_ = os.Remove(filepath.Join(recordingDirectory, "segments"))
			_ = os.Remove(recordingDirectory)
		}
	}()
	now := time.Now().UTC()
	metadata := source.sourceConfig()
	// MaxBitrateBitsSec records the configured peak-bitrate estimate used for
	// upfront capacity admission; runtime disk guards remain responsible for
	// external writers or encoder bitrate overruns.
	item := &mediaMTXRecording{
		server: server, source: source, root: server.config.Recording.Root, path: recordingDirectory,
		reservation: reservation,
		done:        make(chan struct{}),
		manifest: RecordingManifest{
			SchemaVersion: recordingManifestSchema, RecordingID: recordingID, SourceID: source.config.ID,
			State: RecordingWaiting, CreatedAt: now, RequestedDurationSeconds: request.DurationSeconds,
			Codec: RecordingCodec{
				Name: sourceCodec, Container: "fmp4", Width: metadata.Width, Height: metadata.Height,
				FPS: metadata.FPS, RTPPayloadType: sourceRTPPayloadType, RTPClockRate: h264RTPClockRate,
				SDPFmtpLine: h264FMTP, StreamCopy: true,
				MaxBitrateBitsSec: server.config.Recording.MaxBitrateBitsPerSecond,
			},
			Segments: []RecordingSegment{},
		},
	}
	if err := item.persist(); err != nil {
		return RecordingManifest{}, err
	}
	recordPath := filepath.ToSlash(filepath.Join(recordingDirectory, "segments", "%path-segment-%Y-%m-%d_%H-%M-%S-%f"))
	enableErr := server.control.ConfigureRecording(operationContext, sourceID, mtx.RecordingSettings{
		Enabled: true, Path: recordPath, PartDuration: "1s",
		SegmentDuration: durationString(server.config.Recording.SegmentDuration),
	})
	if enableErr != nil {
		var httpErr *mtx.HTTPError
		uncertainEnable := !errors.As(enableErr, &httpErr)
		fenceCtx, cancelFence := context.WithTimeout(context.Background(), server.recordingFenceTimeout())
		fenced, _, fenceErr := server.fenceRecordingDisable(fenceCtx, sourceID, uncertainEnable)
		cancelFence()
		if fenced {
			segments, _ := item.scanSegments()
			if uncertainEnable || len(segments) > 0 {
				// Either enable response was lost (so MediaMTX may have touched
				// the directory before disable finished) or segments already
				// exist: preserve the directory with a failed manifest instead
				// of removing it.
				keepDirectory = true
				stoppedAt := time.Now().UTC()
				item.mu.Lock()
				item.manifest.State = RecordingFailed
				item.manifest.Segments = segments
				item.manifest.Bytes = sumSegmentBytes(segments)
				item.manifest.StoppedAt = &stoppedAt
				item.manifest.FailureReason = fmt.Sprintf("enable MediaMTX recording: %v", enableErr)
				item.finalized = true
				item.mu.Unlock()
				_ = item.persist()
				close(item.done)
				manifest := item.status()
				server.mu.Lock()
				server.recordingHistory[recordingID] = manifest
				server.mu.Unlock()
			}
			// Writer is confirmed fenced (disabled or owned MediaMTX exited):
			// deferred cleanup releases reservation and pending source demand.
			return RecordingManifest{}, fmt.Errorf("enable MediaMTX recording: %w", enableErr)
		}
		// MediaMTX writer state is uncertain: retain capacity reservation,
		// source generation ownership, and output directory until bounded
		// reconciliation confirms disable or the owned MediaMTX process exits.
		item.mu.Lock()
		item.manifest.State = RecordingStopping
		item.manifest.FailureReason = fmt.Sprintf("enable MediaMTX recording: %v (writer fence pending: %v)", enableErr, fenceErr)
		item.stopRequested = true
		item.fencePending = true
		item.uncertainEnable = uncertainEnable
		item.enableFailed = true
		item.mu.Unlock()
		_ = item.persist()
		server.mu.Lock()
		source.mu.Lock()
		if source.pending > 0 {
			source.pending--
		}
		source.recordingID = recordingID
		source.mu.Unlock()
		server.recordings[recordingID] = item
		server.reconcileCond.Signal()
		server.mu.Unlock()
		pending = false
		keepDirectory = true
		reservation = nil
		return RecordingManifest{}, fmt.Errorf("%w: enable MediaMTX recording: %v (disable reconciliation pending: %v)", ErrRecordingFencePending, enableErr, fenceErr)
	}

	server.mu.Lock()
	if server.closing {
		server.mu.Unlock()
		fenceCtx, cancelFence := context.WithTimeout(context.Background(), server.recordingFenceTimeout())
		fenced, _, fenceErr := server.fenceRecordingDisable(fenceCtx, sourceID, false)
		cancelFence()
		if fenced {
			segments, _ := item.scanSegments()
			if len(segments) > 0 {
				keepDirectory = true
				stoppedAt := time.Now().UTC()
				item.mu.Lock()
				item.manifest.State = RecordingFailed
				item.manifest.Segments = segments
				item.manifest.Bytes = sumSegmentBytes(segments)
				item.manifest.StoppedAt = &stoppedAt
				item.manifest.FailureReason = "media edge is closing"
				item.finalized = true
				item.mu.Unlock()
				_ = item.persist()
				close(item.done)
				manifest := item.status()
				server.mu.Lock()
				server.recordingHistory[recordingID] = manifest
				server.mu.Unlock()
			}
			return RecordingManifest{}, errors.New("media edge is closing")
		}
		// Disable failed during shutdown: do NOT release reservation or remove
		// the directory yet. Register item in server.recordings so Close()
		// retries fencing and releases only after confirmed disable or owned
		// MediaMTX process exit.
		item.mu.Lock()
		item.manifest.State = RecordingStopping
		item.manifest.FailureReason = fmt.Sprintf("media edge is closing (writer fence pending: %v)", fenceErr)
		item.stopRequested = true
		item.fencePending = true
		item.mu.Unlock()
		_ = item.persist()
		server.mu.Lock()
		source.mu.Lock()
		if source.pending > 0 {
			source.pending--
		}
		source.recordingID = recordingID
		source.mu.Unlock()
		server.recordings[recordingID] = item
		server.mu.Unlock()
		pending = false
		keepDirectory = true
		reservation = nil
		return RecordingManifest{}, fmt.Errorf("%w: media edge is closing: %v", ErrRecordingFencePending, fenceErr)
	}
	// Transfer source generation ownership and initialize the expiry timer
	// under synchronization BEFORE exposing item in server.recordings so
	// concurrent StopRecording/Recordings/Close never observe a partially
	// initialized recording.
	source.mu.Lock()
	if source.pending > 0 {
		source.pending--
	}
	source.recordingID = recordingID
	source.mu.Unlock()
	item.mu.Lock()
	item.timer = time.AfterFunc(requestedDuration, func() { item.requestStopAsync("") })
	item.mu.Unlock()
	server.recordings[recordingID] = item
	server.reconcileCond.Signal()
	server.mu.Unlock()
	pending = false
	keepDirectory = true
	reservation = nil
	source.requestKeyframeAsync(true)
	return item.status(), nil
}

func (server *MediaMTXServer) StopRecording(ctx context.Context, recordingID string) (RecordingManifest, error) {
	server.mu.RLock()
	item := server.recordings[recordingID]
	history, inHistory := server.recordingHistory[recordingID]
	server.mu.RUnlock()
	if item == nil {
		if inHistory {
			return history, nil
		}
		return RecordingManifest{}, ErrRecordingNotFound
	}
	fenceCtx, cancel := context.WithTimeout(ctx, server.recordingFenceTimeout())
	defer cancel()
	if err := item.tryFenceAndFinalize(fenceCtx, ""); err != nil {
		return item.status(), err
	}
	return item.status(), nil
}

func (server *MediaMTXServer) Recording(recordingID string) (RecordingManifest, bool) {
	server.mu.RLock()
	item := server.recordings[recordingID]
	history, found := server.recordingHistory[recordingID]
	server.mu.RUnlock()
	if item != nil {
		return item.status(), true
	}
	return history, found
}

func (server *MediaMTXServer) Recordings() []RecordingManifest {
	server.mu.RLock()
	active := make([]*mediaMTXRecording, 0, len(server.recordings))
	for _, item := range server.recordings {
		active = append(active, item)
	}
	history := make(map[string]RecordingManifest, len(server.recordingHistory))
	for id, manifest := range server.recordingHistory {
		history[id] = manifest
	}
	server.mu.RUnlock()
	output := make([]RecordingManifest, 0, len(active)+len(history))
	for _, item := range active {
		manifest := item.status()
		output = append(output, manifest)
		delete(history, manifest.RecordingID)
	}
	for _, manifest := range history {
		output = append(output, manifest)
	}
	sort.Slice(output, func(left, right int) bool { return output[left].CreatedAt.After(output[right].CreatedAt) })
	return output
}

func (server *MediaMTXServer) fenceRecordingDisableOnce(
	ctx context.Context,
	sourceID string,
	uncertainEnable bool,
) (bool, bool, error) {
	if server.processExited() {
		return true, true, nil
	}
	disableErr := server.control.SetRecording(ctx, sourceID, false)
	if server.processExited() {
		return true, true, nil
	}
	if disableErr == nil {
		cfg, cfgErr := server.control.RecordingConfig(ctx, sourceID)
		if server.processExited() {
			return true, true, nil
		}
		if cfgErr == nil && !cfg.Enabled {
			return true, false, nil
		}
		if cfgErr == nil && cfg.Enabled {
			return false, false, errors.New("MediaMTX still reports recording enabled after disable PATCH")
		}
		return false, false, fmt.Errorf("verify MediaMTX recording disabled: %w", cfgErr)
	}
	if !uncertainEnable {
		// When enable is not an ambiguous in-flight mutation, readback
		// confirming record=false proves the writer is stopped even if the
		// disable PATCH response was lost or enable rejected before applying.
		cfg, cfgErr := server.control.RecordingConfig(ctx, sourceID)
		if server.processExited() {
			return true, true, nil
		}
		if cfgErr == nil && !cfg.Enabled {
			return true, false, nil
		}
	}
	return false, false, disableErr
}

func (server *MediaMTXServer) fenceRecordingDisable(
	ctx context.Context,
	sourceID string,
	uncertainEnable bool,
) (bool, bool, error) {
	var lastErr error
	processDone := server.processDone()
	for {
		if server.processExited() {
			return true, true, nil
		}
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return false, false, lastErr
			}
			return false, false, err
		}
		fenced, byProcessExit, err := server.fenceRecordingDisableOnce(ctx, sourceID, uncertainEnable)
		if fenced {
			return true, byProcessExit, nil
		}
		lastErr = err
		timer := time.NewTimer(recordingFenceRetryInterval)
		select {
		case <-processDone:
			timer.Stop()
			return true, true, nil
		case <-ctx.Done():
			timer.Stop()
			if lastErr != nil {
				return false, false, lastErr
			}
			return false, false, ctx.Err()
		case <-timer.C:
		}
	}
}

func (item *mediaMTXRecording) requestStopAsync(failure string) {
	item.mu.Lock()
	if failure != "" && item.manifest.FailureReason == "" {
		item.manifest.FailureReason = failure
	}
	if item.timer != nil {
		item.timer.Stop()
		item.timer = nil
	}
	if item.stopRequested || item.finalized {
		item.mu.Unlock()
		return
	}
	item.stopRequested = true
	item.mu.Unlock()
	item.stopOnce.Do(func() {
		_ = item.server.startBackground(func() {
			ctx, cancel := context.WithTimeout(item.server.lifecycleContext, item.server.recordingFenceTimeout())
			defer cancel()
			_ = item.tryFenceAndFinalize(ctx, failure)
		})
	})
}

func (item *mediaMTXRecording) tryFenceAndFinalize(ctx context.Context, failure string) error {
	item.fenceMu.Lock()
	defer item.fenceMu.Unlock()

	item.mu.Lock()
	if item.finalized {
		item.mu.Unlock()
		return nil
	}
	if failure != "" && item.manifest.FailureReason == "" {
		item.manifest.FailureReason = failure
	}
	if item.timer != nil {
		item.timer.Stop()
		item.timer = nil
	}
	item.stopRequested = true
	item.manifest.State = RecordingStopping
	uncertainEnable := item.uncertainEnable
	item.mu.Unlock()

	_ = item.persist()

	fenced, byProcessExit, fenceErr := item.server.fenceRecordingDisable(ctx, item.source.config.ID, uncertainEnable)
	if !fenced {
		item.mu.Lock()
		item.fencePending = true
		if item.manifest.FailureReason == "" {
			item.manifest.FailureReason = fmt.Sprintf("disable MediaMTX recording: %v", fenceErr)
		}
		item.mu.Unlock()
		_ = item.persist()
		item.server.mu.Lock()
		item.server.reconcileCond.Signal()
		item.server.mu.Unlock()
		return fmt.Errorf("%w: disable MediaMTX recording: %v", ErrRecordingFencePending, fenceErr)
	}

	item.completeFinalizationLocked(byProcessExit)
	return nil
}

func (item *mediaMTXRecording) reconcileFence(ctx context.Context) {
	if !item.fenceMu.TryLock() {
		return
	}
	defer item.fenceMu.Unlock()
	item.mu.RLock()
	pending := item.fencePending && !item.finalized
	uncertainEnable := item.uncertainEnable
	item.mu.RUnlock()
	if !pending {
		return
	}
	fenced, byProcessExit, _ := item.server.fenceRecordingDisableOnce(ctx, item.source.config.ID, uncertainEnable)
	if !fenced {
		return
	}
	item.completeFinalizationLocked(byProcessExit)
}

func (item *mediaMTXRecording) completeFinalizationLocked(byProcessExit bool) {
	item.mu.RLock()
	if item.finalized {
		item.mu.RUnlock()
		return
	}
	enableFailed := item.enableFailed
	item.mu.RUnlock()

	var (
		segments []RecordingSegment
		scanErr  error
	)
	if byProcessExit {
		segments, scanErr = item.scanSegments()
	} else if enableFailed {
		segments, scanErr = item.scanSegments()
		if scanErr == nil && len(segments) > 0 {
			segments, scanErr = item.waitForFinalizedSegments()
		}
	} else {
		segments, scanErr = item.waitForFinalizedSegments()
	}
	if scanErr != nil {
		item.mu.Lock()
		if item.manifest.FailureReason == "" {
			item.manifest.FailureReason = scanErr.Error()
		}
		item.mu.Unlock()
	}
	now := time.Now().UTC()
	item.mu.Lock()
	item.manifest.Segments = segments
	item.manifest.Bytes = sumSegmentBytes(segments)
	if byProcessExit && item.manifest.FailureReason == "" {
		item.manifest.FailureReason = "MediaMTX process exited before recording finalized"
	}
	if len(segments) == 0 && item.manifest.FailureReason == "" {
		item.manifest.FailureReason = "recording ended before MediaMTX finalized an fMP4 segment"
	}
	if item.manifest.FailureReason == "" {
		item.manifest.State = RecordingComplete
	} else {
		item.manifest.State = RecordingFailed
	}
	item.manifest.StoppedAt = &now
	item.fencePending = false
	item.finalized = true
	item.mu.Unlock()
	if err := item.persist(); err != nil {
		item.mu.Lock()
		item.manifest.State = RecordingFailed
		if item.manifest.FailureReason == "" {
			item.manifest.FailureReason = fmt.Sprintf("persist final recording manifest: %v", err)
		}
		item.mu.Unlock()
		_ = item.persist()
	}
	manifest := item.status()
	// Release capacity reservation and unlock source recording ownership ONLY
	// after the writer has been confirmed disabled or the owned MediaMTX
	// process has exited.
	item.releaseReservation()
	item.source.recordingLifecycleMu.Lock()
	item.source.mu.Lock()
	if item.source.recordingID == manifest.RecordingID {
		item.source.recordingID = ""
	}
	unused := !item.source.hasConsumersLocked()
	item.source.mu.Unlock()
	item.source.recordingLifecycleMu.Unlock()
	item.server.mu.Lock()
	delete(item.server.recordings, manifest.RecordingID)
	item.server.recordingHistory[manifest.RecordingID] = manifest
	item.server.mu.Unlock()
	close(item.done)
	if unused {
		item.source.deactivateUnusedNow()
	}
}

func (item *mediaMTXRecording) markActive(at time.Time) {
	item.mu.Lock()
	if item.manifest.State == RecordingWaiting {
		started := at.UTC()
		item.manifest.State = RecordingActive
		item.manifest.CaptureStartedAt = &started
	}
	item.mu.Unlock()
}

func (item *mediaMTXRecording) scanSegments() ([]RecordingSegment, error) {
	item.mu.RLock()
	recordingID := item.manifest.RecordingID
	createdAt := item.manifest.CreatedAt
	item.mu.RUnlock()
	directory := filepath.Join(item.path, "segments")
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, fmt.Errorf("list MediaMTX recording segments: %w", err)
	}
	segments := make([]RecordingSegment, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || !strings.HasSuffix(strings.ToLower(entry.Name()), ".mp4") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		segments = append(segments, RecordingSegment{
			Path:    filepath.ToSlash(filepath.Join(recordingID, "segments", entry.Name())),
			EndedAt: info.ModTime().UTC(), Bytes: uint64(info.Size()),
		})
	}
	sort.Slice(segments, func(left, right int) bool { return segments[left].Path < segments[right].Path })
	started := createdAt
	for index := range segments {
		segments[index].Index = index + 1
		segments[index].StartedAt = started
		segments[index].EndReason = "segment-duration"
		started = segments[index].EndedAt
	}
	if len(segments) > 0 {
		segments[len(segments)-1].EndReason = "recording-stopped"
	}
	return segments, nil
}

func (item *mediaMTXRecording) waitForFinalizedSegments() ([]RecordingSegment, error) {
	timeout := item.server.config.Recording.FinalizeTimeout
	if timeout <= 0 {
		timeout = defaultRecordingFinalize
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	processDone := item.server.processDone()
	var latest []RecordingSegment
	lastSignature := ""
	stableObservations := 0
	for {
		segments, err := item.scanSegments()
		if err != nil {
			return nil, err
		}
		latest = segments
		signature := mediaMTXSegmentSignature(segments)
		if len(segments) > 0 && signature == lastSignature {
			stableObservations++
			if stableObservations >= 3 {
				return segments, nil
			}
		} else {
			lastSignature = signature
			stableObservations = 1
		}
		select {
		case <-processDone:
			if finalSegments, err := item.scanSegments(); err == nil {
				return finalSegments, nil
			}
			return latest, nil
		case <-deadline.C:
			if len(latest) > 0 {
				return latest, nil
			}
			return nil, errors.New("MediaMTX did not finalize an fMP4 segment before the recording timeout")
		case <-ticker.C:
		}
	}
}

func sumSegmentBytes(segments []RecordingSegment) uint64 {
	var total uint64
	for _, segment := range segments {
		total += segment.Bytes
	}
	return total
}

func mediaMTXSegmentSignature(segments []RecordingSegment) string {
	var signature strings.Builder
	for _, segment := range segments {
		_, _ = fmt.Fprintf(&signature, "%s:%d:%d;", segment.Path, segment.Bytes, segment.EndedAt.UnixNano())
	}
	return signature.String()
}

func (item *mediaMTXRecording) status() RecordingManifest {
	item.mu.RLock()
	manifest := item.manifest
	manifest.Segments = append([]RecordingSegment(nil), item.manifest.Segments...)
	item.mu.RUnlock()
	return manifest
}

func (item *mediaMTXRecording) persist() error {
	return writeRecordingManifest(item.root, item.status())
}

func (server *MediaMTXServer) reconcileRecordings() {
	server.mu.RLock()
	items := make([]*mediaMTXRecording, 0, len(server.recordings))
	for _, item := range server.recordings {
		items = append(items, item)
	}
	server.mu.RUnlock()
	if len(items) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(server.lifecycleContext, mediaMTXPathRequestTimeout)
	defer cancel()
	for _, item := range items {
		item.reconcileFence(ctx)
	}
}

func (server *MediaMTXServer) stopAllMediaMTXRecordings() []error {
	server.mu.RLock()
	items := make([]*mediaMTXRecording, 0, len(server.recordings))
	for _, item := range server.recordings {
		items = append(items, item)
	}
	server.mu.RUnlock()
	var failures []error
	for _, item := range items {
		ctx, cancel := context.WithTimeout(context.Background(), server.recordingFenceTimeout())
		err := item.tryFenceAndFinalize(ctx, "media edge Session stopped")
		cancel()
		if err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

func (server *MediaMTXServer) finalizeRecordingsAfterProcessExit() {
	server.mu.RLock()
	items := make([]*mediaMTXRecording, 0, len(server.recordings))
	for _, item := range server.recordings {
		items = append(items, item)
	}
	server.mu.RUnlock()
	for _, item := range items {
		item.fenceMu.Lock()
		item.mu.Lock()
		if item.timer != nil {
			item.timer.Stop()
			item.timer = nil
		}
		item.stopRequested = true
		finalized := item.finalized
		item.mu.Unlock()
		if !finalized {
			item.completeFinalizationLocked(true)
		}
		item.fenceMu.Unlock()
	}
}

func (server *MediaMTXServer) markMediaMTXRecordingActive(recordingID string, at time.Time) {
	server.mu.RLock()
	item := server.recordings[recordingID]
	server.mu.RUnlock()
	if item != nil {
		item.markActive(at)
	}
}

func durationString(value time.Duration) string {
	if value <= 0 {
		value = defaultRecordingSegment
	}
	return value.String()
}
