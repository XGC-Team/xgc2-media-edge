package mediaedge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	xrpc "github.com/XGC-Team/xgc2-xrpc/go"
	mtx "github.com/lxk36/xgc2-media-edge/internal/mediamtx"
)

type recordingCaptureObserver struct {
	socket string
	starts atomic.Int32
	stops  atomic.Int32
}

func newNamedCaptureControl(t *testing.T, sourceID string, rtpAddress string) string {
	t.Helper()
	return newObservedCaptureControl(t, sourceID, rtpAddress).socket
}

func newObservedCaptureControl(t *testing.T, sourceID string, rtpAddress string) *recordingCaptureObserver {
	t.Helper()
	socket := filepath.Join(t.TempDir(), sourceID+".sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen %s capture control: %v", sourceID, err)
	}
	target, _ := os.Hostname()
	ref := xrpc.ServiceRef{
		TargetID:   target,
		Service:    "camera-source",
		APIVersion: "v1",
		InstanceID: "test-instance-" + sourceID,
		Profile:    xrpc.HTTP,
		Endpoint:   xrpc.Endpoint{Kind: "unix", Address: socket},
	}
	description := defaultCaptureDescription()
	description.ManagedSourceID = sourceID
	description.SourceID = sourceID
	host, portText, err := net.SplitHostPort(rtpAddress)
	if err != nil {
		t.Fatalf("split RTP address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse RTP port: %v", err)
	}
	description.RTPHost = host
	description.RTPPort = port
	prefix := "/v1/media/sources/" + sourceID
	observer := &recordingCaptureObserver{socket: socket}

	server := &http.Server{
		ReadHeaderTimeout: time.Second,
		Handler: http.HandlerFunc(func(writer http.ResponseWriter, incoming *http.Request) {
			writer.Header().Set("X-Xrpc-Instance-ID", ref.InstanceID)
			writer.Header().Set("Content-Type", "application/json")
			if incoming.Method == http.MethodGet && incoming.URL.Path == "/v1/describe" {
				_ = json.NewEncoder(writer).Encode(cameraDiscovery(ref))
				return
			}
			if incoming.URL.Path != prefix && !strings.HasPrefix(incoming.URL.Path, prefix+"/") {
				writer.WriteHeader(http.StatusNotFound)
				return
			}
			if incoming.URL.Path == prefix+"/describe" {
				_ = json.NewEncoder(writer).Encode(description)
				return
			}
			op := pathBase(incoming.URL.Path)
			if op == "start" {
				observer.starts.Add(1)
			} else if op == "stop" {
				observer.stops.Add(1)
			}
			state := "idle"
			if op == "start" {
				state = "active"
			}
			_ = json.NewEncoder(writer).Encode(sourceControlResponse{
				OK:                    true,
				ManagedSourceID:       sourceID,
				Active:                op == "start",
				AppliedActive:         op == "start",
				Completion:            "applied",
				State:                 state,
				ConfigurationRevision: 1,
			})
		}),
	}
	go server.Serve(listener)
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return observer
}

type failingRecordingControl struct {
	*fakeMediaMTXControl
	mu                      sync.Mutex
	configureErr            error
	configureApplyBeforeErr bool
	disableErr              error
	disableApplyBeforeErr   bool
	recordingConfigErr      error
	configureGate           chan struct{}
	configureEntered        chan string
	disableCalls            int
	configReadCalls         int
}

func (control *failingRecordingControl) ConfigureRecording(
	ctx context.Context,
	name string,
	settings mtx.RecordingSettings,
) error {
	if control.configureEntered != nil {
		control.configureEntered <- name
	}
	if control.configureGate != nil {
		<-control.configureGate
	}
	control.mu.Lock()
	err := control.configureErr
	applyBeforeErr := control.configureApplyBeforeErr
	control.mu.Unlock()
	if err != nil {
		if applyBeforeErr {
			_ = control.fakeMediaMTXControl.ConfigureRecording(ctx, name, settings)
		}
		return err
	}
	return control.fakeMediaMTXControl.ConfigureRecording(ctx, name, settings)
}

func (control *failingRecordingControl) SetRecording(
	ctx context.Context,
	name string,
	enabled bool,
) error {
	if !enabled {
		control.mu.Lock()
		control.disableCalls++
		err := control.disableErr
		applyBeforeErr := control.disableApplyBeforeErr
		control.mu.Unlock()
		if err != nil {
			if applyBeforeErr {
				_ = control.fakeMediaMTXControl.SetRecording(ctx, name, false)
			}
			return err
		}
	}
	return control.fakeMediaMTXControl.SetRecording(ctx, name, enabled)
}

func (control *failingRecordingControl) RecordingConfig(
	ctx context.Context,
	name string,
) (mtx.RecordingSettings, error) {
	control.mu.Lock()
	control.configReadCalls++
	err := control.recordingConfigErr
	control.mu.Unlock()
	if err != nil {
		return mtx.RecordingSettings{}, err
	}
	return control.fakeMediaMTXControl.RecordingConfig(ctx, name)
}

type controllableMediaMTXProcess struct {
	mu        sync.Mutex
	closeErr  error
	done      chan struct{}
	closeOnce sync.Once
}

func newControllableMediaMTXProcess() *controllableMediaMTXProcess {
	return &controllableMediaMTXProcess{done: make(chan struct{})}
}

func (process *controllableMediaMTXProcess) Start(context.Context) error { return nil }
func (process *controllableMediaMTXProcess) Done() <-chan struct{}       { return process.done }
func (process *controllableMediaMTXProcess) Err() error                  { return nil }
func (process *controllableMediaMTXProcess) Close() error {
	process.mu.Lock()
	err := process.closeErr
	process.mu.Unlock()
	if err != nil {
		return err
	}
	process.closeOnce.Do(func() { close(process.done) })
	return nil
}

func (process *controllableMediaMTXProcess) setCloseErr(err error) {
	process.mu.Lock()
	process.closeErr = err
	process.mu.Unlock()
}

func TestRecordingCapacityLedgerConcurrentMultiSourceNoOvercommit(t *testing.T) {
	const sourceCount = 4
	sources := make([]SourceConfig, sourceCount)
	sourceIDs := make([]string, sourceCount)
	for i := range sourceCount {
		rtpAddress := availableLoopbackRTPAddress(t)
		id := fmt.Sprintf("cam-%d", i+1)
		socket := newNamedCaptureControl(t, id, rtpAddress)
		sourceIDs[i] = id
		sources[i] = SourceConfig{
			ID:               id,
			RTPListenAddress: rtpAddress,
			ControlSocket:    socket,
		}
	}

	recordingRoot := t.TempDir()
	// 8 Mbps * 10 s * 1.0 = 10,000,000 bytes per recording.
	// Reserve 2,000,000 bytes; allow 22,500,000 bytes available -> fits 2, rejects 3rd.
	const (
		bitrateBitsPerSec = 8_000_000
		durationSeconds   = 10
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = 2*perRecordingBytes + minimumFreeBytes + 500_000
	)
	sharedFS := recordingFilesystemID{hasFSID: true, fsid: [2]int32{0x1234, 0x5678}}

	config, err := (Config{
		ControlAddress:     "127.0.0.1:0",
		SessionGracePeriod: 10 * time.Millisecond,
		Sources:            sources,
		Recording: RecordingConfig{
			Root:                    recordingRoot,
			MaxBitrateBitsPerSecond: bitrateBitsPerSec,
			SegmentDuration:         time.Second,
			MaxDuration:             time.Minute,
			FinalizeTimeout:         time.Second,
			MinimumFreeBytes:        minimumFreeBytes,
			CapacitySafetyFactor:    1.0,
		},
	}).normalized()
	if err != nil {
		t.Fatalf("normalize config: %v", err)
	}

	control := newFakeMediaMTXControl(sourceIDs...)
	server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
	server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start MediaMTX server: %v", err)
	}
	defer server.Close()

	type startResult struct {
		sourceID string
		manifest RecordingManifest
		err      error
	}
	results := make([]startResult, sourceCount)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for i, sourceID := range sourceIDs {
		wg.Add(1)
		go func(index int, id string) {
			defer wg.Done()
			<-startGate
			manifest, startErr := server.StartRecording(
				context.Background(),
				id,
				StartRecordingRequest{DurationSeconds: durationSeconds},
			)
			results[index] = startResult{sourceID: id, manifest: manifest, err: startErr}
		}(i, sourceID)
	}
	close(startGate)
	wg.Wait()

	var admitted []startResult
	var rejected []startResult
	for _, res := range results {
		if res.err == nil {
			admitted = append(admitted, res)
		} else if errors.Is(res.err, ErrInsufficientCapacity) {
			rejected = append(rejected, res)
		} else {
			t.Fatalf("unexpected error for %s: %v", res.sourceID, res.err)
		}
	}
	if len(admitted) != 2 || len(rejected) != 2 {
		t.Fatalf("admitted=%d rejected=%d, want 2 and 2", len(admitted), len(rejected))
	}
	if got := server.recordingLedger.ActiveReservations(); got != 2 {
		t.Fatalf("active reservations=%d, want 2", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != 2*perRecordingBytes {
		t.Fatalf("reserved bytes=%d, want %d", got, 2*perRecordingBytes)
	}

	// Stopping one admitted recording frees space for one previously rejected source.
	stopped, err := server.StopRecording(context.Background(), admitted[0].manifest.RecordingID)
	if err != nil || stopped.State != RecordingComplete {
		t.Fatalf("stop admitted[0]: err=%v state=%s", err, stopped.State)
	}
	if got := server.recordingLedger.ActiveReservations(); got != 1 {
		t.Fatalf("active reservations after stop=%d, want 1", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != perRecordingBytes {
		t.Fatalf("reserved bytes after stop=%d, want %d", got, perRecordingBytes)
	}

	retry, err := server.StartRecording(
		context.Background(),
		rejected[0].sourceID,
		StartRecordingRequest{DurationSeconds: durationSeconds},
	)
	if err != nil {
		t.Fatalf("start previously rejected source after stop: %v", err)
	}
	if got := server.recordingLedger.ActiveReservations(); got != 2 {
		t.Fatalf("active reservations after retry=%d, want 2", got)
	}

	// Fourth source still cannot overcommit while 2 recordings are active.
	if _, err := server.StartRecording(
		context.Background(),
		rejected[1].sourceID,
		StartRecordingRequest{DurationSeconds: durationSeconds},
	); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("fourth source error=%v, want ErrInsufficientCapacity", err)
	}

	if _, err := server.StopRecording(context.Background(), admitted[1].manifest.RecordingID); err != nil {
		t.Fatalf("stop admitted[1]: %v", err)
	}
	if _, err := server.StopRecording(context.Background(), retry.RecordingID); err != nil {
		t.Fatalf("stop retry: %v", err)
	}
	if got := server.recordingLedger.ActiveReservations(); got != 0 {
		t.Fatalf("active reservations after all stops=%d, want 0", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != 0 {
		t.Fatalf("reserved bytes after all stops=%d, want 0", got)
	}
}

// MF-8 (a): Enable PATCH fails BEFORE application (HTTP 500 without starting
// recording) -> disable reconciliation confirms off and releases capacity and
// source ownership cleanly.
func TestRecordingFenceEnableFailureBeforeApplicationReleasesCleanly(t *testing.T) {
	rtpA := availableLoopbackRTPAddress(t)
	socketA := newNamedCaptureControl(t, "cam-a", rtpA)
	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = perRecordingBytes + minimumFreeBytes + 1_000
	)
	sharedFS := recordingFilesystemID{dev: 42}
	recordingRoot := t.TempDir()

	config, err := (Config{
		ControlAddress:     "127.0.0.1:0",
		SessionGracePeriod: 10 * time.Millisecond,
		Sources:            []SourceConfig{{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA}},
		Recording: RecordingConfig{
			Root:                    recordingRoot,
			MaxBitrateBitsPerSecond: 8_000_000,
			SegmentDuration:         time.Second,
			MaxDuration:             time.Minute,
			FinalizeTimeout:         time.Second,
			MinimumFreeBytes:        minimumFreeBytes,
			CapacitySafetyFactor:    1.0,
		},
	}).normalized()
	if err != nil {
		t.Fatalf("normalize config: %v", err)
	}

	control := &failingRecordingControl{
		fakeMediaMTXControl:     newFakeMediaMTXControl("cam-a"),
		configureErr:            &mtx.HTTPError{Operation: "PATCH /v3/config/paths/patch/cam-a", Status: http.StatusInternalServerError, Message: "internal error"},
		configureApplyBeforeErr: false,
	}
	server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
	server.recordingFenceBudget = 120 * time.Millisecond
	server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start MediaMTX server: %v", err)
	}
	defer server.Close()

	if _, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10}); err == nil {
		t.Fatal("expected HTTP 500 enable failure")
	} else if errors.Is(err, ErrRecordingFencePending) {
		t.Fatalf("clean pre-application HTTP 500 should confirm disabled immediately, got %v", err)
	}
	if got := server.recordingLedger.ActiveReservations(); got != 0 {
		t.Fatalf("active reservations after pre-application failure=%d, want 0", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != 0 {
		t.Fatalf("reserved bytes after pre-application failure=%d, want 0", got)
	}
	if sharedCount, err := server.recordingLedger.SharedActiveReservations(recordingRoot); err != nil || sharedCount != 0 {
		t.Fatalf("shared ledger reservations=%d err=%v, want 0", sharedCount, err)
	}
	// Output directory for a confirmed unapplied HTTP 500 should be cleaned up.
	entries, err := os.ReadDir(recordingRoot)
	if err != nil {
		t.Fatalf("read recording root: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("unexpected leftover recording directory %q after confirmed unapplied enable failure", entry.Name())
		}
	}

	// Clearing the error allows cam-a to start and stop cleanly immediately.
	control.mu.Lock()
	control.configureErr = nil
	control.mu.Unlock()
	created, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
	if err != nil {
		t.Fatalf("start cam-a after pre-application failure: %v", err)
	}
	stopped, err := server.StopRecording(context.Background(), created.RecordingID)
	if err != nil || stopped.State != RecordingComplete {
		t.Fatalf("stop cam-a: err=%v state=%s", err, stopped.State)
	}
}

// MF-8 (b): Enable PATCH applied record=true then response was lost, AND
// disable PATCH fails -> capacity reservation, source generation, and output
// directory MUST stay held and block a second writer until reconciled disable
// succeeds OR owned MediaMTX process exits!
func TestRecordingFenceAppliedEnableLostResponseAndDisableFailureHoldsUntilReconciled(t *testing.T) {
	rtpA := availableLoopbackRTPAddress(t)
	socketA := newNamedCaptureControl(t, "cam-a", rtpA)
	rtpB := availableLoopbackRTPAddress(t)
	socketB := newNamedCaptureControl(t, "cam-b", rtpB)
	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = perRecordingBytes + minimumFreeBytes + 1_000
	)
	sharedFS := recordingFilesystemID{hasFSID: true, fsid: [2]int32{0x44, 0x55}}
	recordingRoot := t.TempDir()

	config, err := (Config{
		ControlAddress:     "127.0.0.1:0",
		SessionGracePeriod: 10 * time.Millisecond,
		Sources: []SourceConfig{
			{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA},
			{ID: "cam-b", RTPListenAddress: rtpB, ControlSocket: socketB},
		},
		Recording: RecordingConfig{
			Root:                    recordingRoot,
			MaxBitrateBitsPerSecond: 8_000_000,
			SegmentDuration:         time.Second,
			MaxDuration:             time.Minute,
			FinalizeTimeout:         time.Second,
			MinimumFreeBytes:        minimumFreeBytes,
			CapacitySafetyFactor:    1.0,
		},
	}).normalized()
	if err != nil {
		t.Fatalf("normalize config: %v", err)
	}

	control := &failingRecordingControl{
		fakeMediaMTXControl:     newFakeMediaMTXControl("cam-a", "cam-b"),
		configureErr:            errors.New("EOF: lost PATCH response"),
		configureApplyBeforeErr: true,
		disableErr:              errors.New("mediamtx disable unreachable"),
	}
	server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
	server.recordingFenceBudget = 120 * time.Millisecond
	server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start MediaMTX server: %v", err)
	}
	defer server.Close()

	_, err = server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
	if !errors.Is(err, ErrRecordingFencePending) {
		t.Fatalf("applied lost-response enable + failing disable err=%v, want ErrRecordingFencePending", err)
	}

	// Capacity AND source generation MUST stay held while writer state is uncertain.
	if got := server.recordingLedger.ActiveReservations(); got != 1 {
		t.Fatalf("active reservations while unfenced=%d, want 1", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != perRecordingBytes {
		t.Fatalf("reserved bytes while unfenced=%d, want %d", got, perRecordingBytes)
	}
	if sharedCount, err := server.recordingLedger.SharedActiveReservations(recordingRoot); err != nil || sharedCount != 1 {
		t.Fatalf("shared reservations while unfenced=%d err=%v, want 1", sharedCount, err)
	}

	// Output directory MUST NOT have been deleted while MediaMTX could still be writing.
	var recordingDirs []string
	entries, err := os.ReadDir(recordingRoot)
	if err != nil {
		t.Fatalf("read recording root: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			recordingDirs = append(recordingDirs, entry.Name())
		}
	}
	if len(recordingDirs) != 1 {
		t.Fatalf("recording directories while unfenced=%v, want 1 preserved directory", recordingDirs)
	}
	if _, err := os.Stat(filepath.Join(recordingRoot, recordingDirs[0], recordingManifestName)); err != nil {
		t.Fatalf("manifest missing in preserved directory: %v", err)
	}

	// Second writer on the SAME source MUST be blocked with ErrRecordingConflict.
	if _, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrRecordingConflict) {
		t.Fatalf("second writer on unfenced cam-a err=%v, want ErrRecordingConflict", err)
	}
	// Second writer on another source sharing the FS MUST be blocked with ErrInsufficientCapacity.
	if _, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("second writer on cam-b sharing FS err=%v, want ErrInsufficientCapacity", err)
	}

	// Reconcile while disable is STILL failing must keep both reservations held.
	server.reconcile()
	if got := server.recordingLedger.ActiveReservations(); got != 1 {
		t.Fatalf("failed reconcile prematurely released reservation: active=%d", got)
	}

	// Once disable succeeds, reconciliation confirms writer closure and releases.
	control.mu.Lock()
	control.configureErr = nil
	control.disableErr = nil
	control.mu.Unlock()
	server.reconcile()

	if got := server.recordingLedger.ActiveReservations(); got != 0 {
		t.Fatalf("active reservations after reconciled disable=%d, want 0", got)
	}
	if got := server.recordingLedger.ReservedBytes(sharedFS); got != 0 {
		t.Fatalf("reserved bytes after reconciled disable=%d, want 0", got)
	}
	finalManifest, found := server.Recording(recordingDirs[0])
	if !found || finalManifest.State != RecordingFailed {
		t.Fatalf("reconciled recording manifest found=%v state=%s, want %s", found, finalManifest.State, RecordingFailed)
	}

	// Both cam-a (source generation unlocked) and cam-b (capacity unlocked) work cleanly now.
	createdB, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10})
	if err != nil {
		t.Fatalf("start cam-b after reconciled release: %v", err)
	}
	if stoppedB, err := server.StopRecording(context.Background(), createdB.RecordingID); err != nil || stoppedB.State != RecordingComplete {
		t.Fatalf("stop cam-b: err=%v state=%s", err, stoppedB.State)
	}

	// Sub-scenario: applied-enable lost response + permanently failing disable ->
	// reservation stays held until owned MediaMTX process exits!
	t.Run("owned-process-exit-fences-applied-enable-lost-response", func(t *testing.T) {
		rtpP := availableLoopbackRTPAddress(t)
		socketP := newNamedCaptureControl(t, "cam-p", rtpP)
		rootP := t.TempDir()
		cfgP, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources:            []SourceConfig{{ID: "cam-p", RTPListenAddress: rtpP, ControlSocket: socketP}},
			Recording: RecordingConfig{
				Root:                    rootP,
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        minimumFreeBytes,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}
		ctrlP := &failingRecordingControl{
			fakeMediaMTXControl:     newFakeMediaMTXControl("cam-p"),
			configureErr:            errors.New("EOF: lost enable PATCH response"),
			configureApplyBeforeErr: true,
			disableErr:              errors.New("disable permanently unreachable"),
		}
		procP := newControllableMediaMTXProcess()
		srvP := newMediaMTXServer(cfgP, MediaMTXSettings{}, ctrlP, procP)
		srvP.recordingFenceBudget = 120 * time.Millisecond
		srvP.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
		})
		if err := srvP.Start(); err != nil {
			t.Fatalf("start server: %v", err)
		}
		defer srvP.Close()

		if _, err := srvP.StartRecording(context.Background(), "cam-p", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrRecordingFencePending) {
			t.Fatalf("expected ErrRecordingFencePending, got %v", err)
		}
		if srvP.recordingLedger.ActiveReservations() != 1 {
			t.Fatalf("expected 1 held reservation before process exit, got %d", srvP.recordingLedger.ActiveReservations())
		}
		// Spontaneous owned MediaMTX process exit triggers server shutdown and fences the writer.
		if err := procP.Close(); err != nil {
			t.Fatalf("close owned MediaMTX process: %v", err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for srvP.recordingLedger.ActiveReservations() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("owned MediaMTX process exit did not release unfenced recording reservation")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if sharedCount, err := srvP.recordingLedger.SharedActiveReservations(rootP); err != nil || sharedCount != 0 {
			t.Fatalf("shared ledger reservations after process exit=%d err=%v, want 0", sharedCount, err)
		}
	})
}

// MF-8 (b) continued: StopRecording disable failure, owned MediaMTX process
// exit release, and StartRecording shutdown-branch fencing.
func TestRecordingFenceStopDisableFailureAndShutdownProcessExit(t *testing.T) {
	t.Run("stop-disable-failure-blocks-second-writer-until-reconcile", func(t *testing.T) {
		rtpA := availableLoopbackRTPAddress(t)
		socketA := newNamedCaptureControl(t, "cam-a", rtpA)
		rtpB := availableLoopbackRTPAddress(t)
		socketB := newNamedCaptureControl(t, "cam-b", rtpB)
		const (
			perRecordingBytes = uint64(10_000_000)
			minimumFreeBytes  = uint64(2_000_000)
			availableBytes    = perRecordingBytes + minimumFreeBytes + 1_000
		)
		sharedFS := recordingFilesystemID{dev: 77}

		config, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources: []SourceConfig{
				{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA},
				{ID: "cam-b", RTPListenAddress: rtpB, ControlSocket: socketB},
			},
			Recording: RecordingConfig{
				Root:                    t.TempDir(),
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        minimumFreeBytes,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}

		control := &failingRecordingControl{
			fakeMediaMTXControl: newFakeMediaMTXControl("cam-a", "cam-b"),
		}
		server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
		server.recordingFenceBudget = 120 * time.Millisecond
		server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
		})
		if err := server.Start(); err != nil {
			t.Fatalf("start MediaMTX server: %v", err)
		}
		defer server.Close()

		created, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
		if err != nil {
			t.Fatalf("start cam-a: %v", err)
		}
		control.mu.Lock()
		control.disableErr = errors.New("mediamtx disable failed")
		control.mu.Unlock()

		stopped, err := server.StopRecording(context.Background(), created.RecordingID)
		if !errors.Is(err, ErrRecordingFencePending) {
			t.Fatalf("stop with failing disable err=%v, want ErrRecordingFencePending", err)
		}
		if stopped.State != RecordingStopping {
			t.Fatalf("unfenced stop state=%s, want %s", stopped.State, RecordingStopping)
		}
		// Reservation and source generation MUST stay held while disable fails.
		if server.recordingLedger.ActiveReservations() != 1 || server.recordingLedger.ReservedBytes(sharedFS) != perRecordingBytes {
			t.Fatalf("reservation prematurely released on failed disable: active=%d reserved=%d",
				server.recordingLedger.ActiveReservations(), server.recordingLedger.ReservedBytes(sharedFS))
		}
		if _, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrRecordingConflict) {
			t.Fatalf("second cam-a writer err=%v, want ErrRecordingConflict", err)
		}
		if _, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrInsufficientCapacity) {
			t.Fatalf("cam-b writer err=%v, want ErrInsufficientCapacity", err)
		}

		// Clearing disableErr and retrying StopRecording confirms disable and releases.
		control.mu.Lock()
		control.disableErr = nil
		control.mu.Unlock()
		finalized, err := server.StopRecording(context.Background(), created.RecordingID)
		if err != nil {
			t.Fatalf("retry stop cam-a after disable recovers: %v", err)
		}
		if finalized.State != RecordingFailed {
			t.Fatalf("finalized state=%s, want %s (prior disable failure recorded)", finalized.State, RecordingFailed)
		}
		if server.recordingLedger.ActiveReservations() != 0 || server.recordingLedger.ReservedBytes(sharedFS) != 0 {
			t.Fatalf("reservation not released after confirmed disable: active=%d reserved=%d",
				server.recordingLedger.ActiveReservations(), server.recordingLedger.ReservedBytes(sharedFS))
		}
		createdB, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10})
		if err != nil {
			t.Fatalf("start cam-b after release: %v", err)
		}
		if _, err := server.StopRecording(context.Background(), createdB.RecordingID); err != nil {
			t.Fatalf("stop cam-b: %v", err)
		}
	})

	t.Run("disable-lost-response-confirmed-by-config-readback", func(t *testing.T) {
		rtpA := availableLoopbackRTPAddress(t)
		socketA := newNamedCaptureControl(t, "cam-a", rtpA)
		sharedFS := recordingFilesystemID{dev: 78}
		config, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources:            []SourceConfig{{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA}},
			Recording: RecordingConfig{
				Root:                    t.TempDir(),
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        2_000_000,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}
		control := &failingRecordingControl{
			fakeMediaMTXControl: newFakeMediaMTXControl("cam-a"),
		}
		server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
		server.recordingFenceBudget = 120 * time.Millisecond
		server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: 20_000_000}, nil
		})
		if err := server.Start(); err != nil {
			t.Fatalf("start MediaMTX server: %v", err)
		}
		defer server.Close()

		created, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
		if err != nil {
			t.Fatalf("start cam-a: %v", err)
		}
		// Disable applies record=false inside MediaMTX, then response drops;
		// RecordingConfig readback proves recording is off so fencing completes cleanly.
		control.mu.Lock()
		control.disableErr = errors.New("EOF: lost disable PATCH reply")
		control.disableApplyBeforeErr = true
		control.mu.Unlock()

		stopped, err := server.StopRecording(context.Background(), created.RecordingID)
		if err != nil {
			t.Fatalf("disable lost-response confirmed by readback returned err=%v", err)
		}
		if stopped.State != RecordingComplete {
			t.Fatalf("stopped state=%s, want %s", stopped.State, RecordingComplete)
		}
		if server.recordingLedger.ActiveReservations() != 0 {
			t.Fatalf("active reservations=%d, want 0", server.recordingLedger.ActiveReservations())
		}
	})

	t.Run("owned-process-exit-releases-only-after-confirmed-exit", func(t *testing.T) {
		rtpA := availableLoopbackRTPAddress(t)
		socketA := newNamedCaptureControl(t, "cam-a", rtpA)
		sharedFS := recordingFilesystemID{dev: 79}
		recordingRoot := t.TempDir()
		config, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources:            []SourceConfig{{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA}},
			Recording: RecordingConfig{
				Root:                    recordingRoot,
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        2_000_000,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}
		control := &failingRecordingControl{
			fakeMediaMTXControl: newFakeMediaMTXControl("cam-a"),
		}
		process := newControllableMediaMTXProcess()
		process.setCloseErr(errors.New("mediamtx child did not exit yet"))
		server := newMediaMTXServer(config, MediaMTXSettings{}, control, process)
		server.recordingFenceBudget = 120 * time.Millisecond
		server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: 20_000_000}, nil
		})
		if err := server.Start(); err != nil {
			t.Fatalf("start MediaMTX server: %v", err)
		}
		defer func() {
			process.setCloseErr(nil)
			_ = server.Close()
		}()

		created, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
		if err != nil {
			t.Fatalf("start cam-a: %v", err)
		}
		control.mu.Lock()
		control.disableErr = errors.New("mediamtx API wedged")
		control.mu.Unlock()

		// Close fails because disable failed AND owned MediaMTX did NOT exit yet ->
		// reservation MUST remain held (both in memory and on disk)!
		if err := server.Close(); err == nil {
			t.Fatal("Close() unexpectedly succeeded while writer was unfenced and process alive")
		}
		if server.recordingLedger.ActiveReservations() != 1 {
			t.Fatalf("Close() prematurely released reservation before process exit: active=%d", server.recordingLedger.ActiveReservations())
		}
		if sharedCount, err := server.recordingLedger.SharedActiveReservations(recordingRoot); err != nil || sharedCount != 1 {
			t.Fatalf("shared ledger reservations before process exit=%d err=%v, want 1", sharedCount, err)
		}

		// Once owned MediaMTX process exit is confirmed, retry Close() fences and releases!
		process.setCloseErr(nil)
		if err := server.Close(); err != nil {
			t.Fatalf("Close() after owned MediaMTX exit failed: %v", err)
		}
		if server.recordingLedger.ActiveReservations() != 0 {
			t.Fatalf("reservation leaked after confirmed process exit: active=%d", server.recordingLedger.ActiveReservations())
		}
		if sharedCount, err := server.recordingLedger.SharedActiveReservations(recordingRoot); err != nil || sharedCount != 0 {
			t.Fatalf("shared ledger reservations after process exit=%d err=%v, want 0", sharedCount, err)
		}
		manifest, found := server.Recording(created.RecordingID)
		if !found || manifest.State != RecordingFailed {
			t.Fatalf("manifest after process exit found=%v state=%s, want %s", found, manifest.State, RecordingFailed)
		}
	})

	t.Run("start-shutdown-branch-does-not-release-on-failed-disable", func(t *testing.T) {
		rtpA := availableLoopbackRTPAddress(t)
		socketA := newNamedCaptureControl(t, "cam-a", rtpA)
		sharedFS := recordingFilesystemID{dev: 80}
		recordingRoot := t.TempDir()
		config, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources:            []SourceConfig{{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA}},
			Recording: RecordingConfig{
				Root:                    recordingRoot,
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        2_000_000,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}
		gate := make(chan struct{})
		entered := make(chan string, 1)
		control := &failingRecordingControl{
			fakeMediaMTXControl: newFakeMediaMTXControl("cam-a"),
			configureGate:       gate,
			configureEntered:    entered,
			disableErr:          errors.New("mediamtx disable failed during shutdown"),
		}
		process := newControllableMediaMTXProcess()
		process.setCloseErr(errors.New("child still alive"))
		server := newMediaMTXServer(config, MediaMTXSettings{}, control, process)
		server.recordingFenceBudget = 120 * time.Millisecond
		server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: 20_000_000}, nil
		})
		if err := server.Start(); err != nil {
			t.Fatalf("start MediaMTX server: %v", err)
		}
		defer func() {
			process.setCloseErr(nil)
			_ = server.Close()
		}()

		startErrCh := make(chan error, 1)
		go func() {
			_, startErr := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
			startErrCh <- startErr
		}()
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("StartRecording did not reach ConfigureRecording")
		}

		// Begin Close() while ConfigureRecording is in flight; Close() sets
		// server.closing = true and waits for operationsDrained.
		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- server.Close()
		}()
		deadline := time.Now().Add(3 * time.Second)
		for !server.isClosing() {
			if time.Now().After(deadline) {
				t.Fatal("server.closing did not become true")
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Let ConfigureRecording succeed AFTER server.closing == true; the
		// shutdown branch tries disable (which fails!) and must keep reservation
		// held until owned MediaMTX exits!
		close(gate)
		startErr := <-startErrCh
		if !errors.Is(startErr, ErrRecordingFencePending) {
			t.Fatalf("StartRecording shutdown branch err=%v, want ErrRecordingFencePending", startErr)
		}
		closeErr := <-closeErrCh
		if closeErr == nil {
			t.Fatal("Close() succeeded despite failed disable and live MediaMTX child")
		}
		if server.recordingLedger.ActiveReservations() != 1 {
			t.Fatalf("shutdown branch prematurely released reservation: active=%d", server.recordingLedger.ActiveReservations())
		}

		// Once MediaMTX process exits, Close() releases the reservation cleanly.
		process.setCloseErr(nil)
		if err := server.Close(); err != nil {
			t.Fatalf("retry Close() after process exit: %v", err)
		}
		if server.recordingLedger.ActiveReservations() != 0 {
			t.Fatalf("reservation leaked after process exit: active=%d", server.recordingLedger.ActiveReservations())
		}
	})
}

// MF-8 (c): Active viewer coexistence while recording fails before application,
// fails after application with uncertain state, reconciles, and stops cleanly.
func TestRecordingFencePreservesActiveViewersDuringFailuresAndReconciliation(t *testing.T) {
	rtpA := availableLoopbackRTPAddress(t)
	captureA := newObservedCaptureControl(t, "cam-a", rtpA)
	sharedFS := recordingFilesystemID{dev: 81}
	config, err := (Config{
		ControlAddress:     "127.0.0.1:0",
		SessionGracePeriod: 10 * time.Millisecond,
		Sources:            []SourceConfig{{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: captureA.socket}},
		Recording: RecordingConfig{
			Root:                    t.TempDir(),
			MaxBitrateBitsPerSecond: 8_000_000,
			SegmentDuration:         time.Second,
			MaxDuration:             time.Minute,
			FinalizeTimeout:         time.Second,
			MinimumFreeBytes:        2_000_000,
			CapacitySafetyFactor:    1.0,
		},
	}).normalized()
	if err != nil {
		t.Fatalf("normalize config: %v", err)
	}

	control := &failingRecordingControl{
		fakeMediaMTXControl: newFakeMediaMTXControl("cam-a"),
	}
	server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
	server.recordingFenceBudget = 120 * time.Millisecond
	server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: 20_000_000}, nil
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start MediaMTX server: %v", err)
	}
	defer server.Close()

	// 1. Open viewer-1 on cam-a.
	viewer1, err := server.OpenSession(context.Background(), "cam-a", SessionOffer{SDP: "v=0\r\n"})
	if err != nil {
		t.Fatalf("open viewer-1: %v", err)
	}
	assertSourceServingViewers := func(wantViewers int, phase string) {
		t.Helper()
		statuses := server.SourceStatuses()
		if len(statuses) != 1 || !statuses[0].Active || statuses[0].Viewers != wantViewers {
			t.Fatalf("%s: unexpected source status=%+v (want active=true viewers=%d)", phase, statuses, wantViewers)
		}
		if stops := captureA.stops.Load(); stops != 0 {
			t.Fatalf("%s: source received %d premature stop(s) while %d viewer(s) active", phase, stops, wantViewers)
		}
	}
	assertSourceServingViewers(1, "initial viewer-1")

	// 2. Enable fails BEFORE application (HTTP 500) -> viewer-1 stays undisturbed.
	control.mu.Lock()
	control.configureErr = &mtx.HTTPError{Operation: "PATCH", Status: 500, Message: "boom"}
	control.configureApplyBeforeErr = false
	control.mu.Unlock()
	if _, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10}); err == nil {
		t.Fatal("expected HTTP 500 enable error")
	}
	assertSourceServingViewers(1, "after HTTP 500 enable failure")

	// 3. Enable fails AFTER application with lost response + disable fails ->
	// recording enters fencePending while viewer-1 stays live and viewer-2 can join!
	control.mu.Lock()
	control.configureErr = errors.New("EOF lost enable reply")
	control.configureApplyBeforeErr = true
	control.disableErr = errors.New("disable failed")
	control.mu.Unlock()
	if _, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrRecordingFencePending) {
		t.Fatalf("expected ErrRecordingFencePending, got %v", err)
	}
	viewer2, err := server.OpenSession(context.Background(), "cam-a", SessionOffer{SDP: "v=0\r\n"})
	if err != nil {
		t.Fatalf("open viewer-2 during unfenced recording: %v", err)
	}
	assertSourceServingViewers(2, "during unfenced recording with two viewers")

	// Close viewer-1 while recording is still unfenced -> viewer-2 stays live.
	if found, err := server.CloseSession(viewer1.SessionID); !found || err != nil {
		t.Fatalf("close viewer-1: found=%v err=%v", found, err)
	}
	assertSourceServingViewers(1, "after closing viewer-1 while unfenced")

	// 4. Reconcile recording disable -> releases recording without stopping viewer-2!
	control.mu.Lock()
	control.configureErr = nil
	control.disableErr = nil
	control.mu.Unlock()
	server.reconcile()
	if server.recordingLedger.ActiveReservations() != 0 {
		t.Fatalf("reservation still held after reconcile: %d", server.recordingLedger.ActiveReservations())
	}
	assertSourceServingViewers(1, "after reconciled recording disable")

	// 5. Start and cleanly stop a normal recording while viewer-2 continues watching.
	rec, err := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
	if err != nil {
		t.Fatalf("start clean recording with viewer-2: %v", err)
	}
	if stopped, err := server.StopRecording(context.Background(), rec.RecordingID); err != nil || stopped.State != RecordingComplete {
		t.Fatalf("stop clean recording: err=%v state=%s", err, stopped.State)
	}
	assertSourceServingViewers(1, "after clean recording stop with viewer-2 active")

	// 6. Close final viewer-2 -> source now deactivates cleanly.
	if found, err := server.CloseSession(viewer2.SessionID); !found || err != nil {
		t.Fatalf("close viewer-2: found=%v err=%v", found, err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for captureA.stops.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("source did not deactivate after last viewer and recording finished")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRecordingCapacityLedgerIsolatesDistinctFilesystemsAndRealStat(t *testing.T) {
	fsA := recordingFilesystemID{hasFSID: true, fsid: [2]int32{1, 1}}
	fsB := recordingFilesystemID{hasFSID: true, fsid: [2]int32{2, 2}}
	ledger := newRecordingCapacityLedger(func(root string) (recordingFilesystemStats, error) {
		switch root {
		case "/mnt/fs-a":
			return recordingFilesystemStats{id: fsA, availableBytes: 15_000_000}, nil
		case "/mnt/fs-b":
			return recordingFilesystemStats{id: fsB, availableBytes: 15_000_000}, nil
		default:
			return recordingFilesystemStats{}, fmt.Errorf("unexpected root %s", root)
		}
	})

	cfgA := RecordingConfig{
		Root:                    "/mnt/fs-a",
		MaxBitrateBitsPerSecond: 8_000_000,
		MinimumFreeBytes:        2_000_000,
		CapacitySafetyFactor:    1.0,
	}
	cfgB := cfgA
	cfgB.Root = "/mnt/fs-b"

	resA, err := ledger.Reserve(cfgA, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve fsA: %v", err)
	}
	if _, err := ledger.Reserve(cfgA, 10*time.Second); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("second reserve fsA err=%v, want ErrInsufficientCapacity", err)
	}
	resB, err := ledger.Reserve(cfgB, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve distinct fsB should succeed: %v", err)
	}

	// Concurrent idempotent releases must not race or underflow.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() { defer wg.Done(); resA.Release() }()
		go func() { defer wg.Done(); resB.Release() }()
	}
	wg.Wait()
	if ledger.ActiveReservations() != 0 || ledger.ReservedBytes(fsA) != 0 || ledger.ReservedBytes(fsB) != 0 {
		t.Fatalf("ledger did not return to zero: active=%d fsA=%d fsB=%d",
			ledger.ActiveReservations(), ledger.ReservedBytes(fsA), ledger.ReservedBytes(fsB))
	}

	// Real single-FD Fstat + Fstatfs on two subdirectories under the same temp
	// mount resolve the same scoped filesystem ID and mountDev.
	base := t.TempDir()
	dir1 := filepath.Join(base, "sub1")
	dir2 := filepath.Join(base, "sub2")
	if err := os.MkdirAll(dir1, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir2, 0o750); err != nil {
		t.Fatal(err)
	}
	stat1, err := defaultRecordingFilesystemStat(dir1)
	if err != nil {
		t.Fatalf("defaultRecordingFilesystemStat(dir1): %v", err)
	}
	stat2, err := defaultRecordingFilesystemStat(dir2)
	if err != nil {
		t.Fatalf("defaultRecordingFilesystemStat(dir2): %v", err)
	}
	if !stat1.anchored || !stat2.anchored {
		t.Fatalf("expected fd-anchored stats, got %+v and %+v", stat1, stat2)
	}
	if stat1.id != stat2.id || stat1.mountDev != stat2.mountDev {
		t.Fatalf("same mount returned different identities: %+v vs %+v", stat1, stat2)
	}
	if stat1.rootIno == stat2.rootIno {
		t.Fatalf("distinct directories unexpectedly shared root inode %d", stat1.rootIno)
	}
	if !strings.HasPrefix(stat1.id.String(), "type:") {
		t.Fatalf("filesystem ID %q is not scoped by fsType", stat1.id.String())
	}
	if stat1.availableBytes == 0 {
		t.Fatal("expected non-zero availableBytes on temp mount")
	}

	// Anchored directory creation MUST reject a reservation anchored to a
	// different mount/inode (protecting against mount/root swap after admission).
	mismatchedRes := &recordingCapacityReservation{
		stats: recordingFilesystemStats{
			id:       stat1.id,
			mountDev: stat1.mountDev,
			rootIno:  stat1.rootIno + 1,
			anchored: true,
		},
	}
	if _, err := createRecordingDirectoryAnchored(dir1, "rec-mismatch", mismatchedRes); err == nil {
		t.Fatal("createRecordingDirectoryAnchored accepted mismatched root inode")
	}
	matchedRes := &recordingCapacityReservation{stats: stat1}
	createdPath, err := createRecordingDirectoryAnchored(dir1, "rec-matched", matchedRes)
	if err != nil {
		t.Fatalf("createRecordingDirectoryAnchored(matched): %v", err)
	}
	if _, err := os.Stat(filepath.Join(createdPath, "segments")); err != nil {
		t.Fatalf("anchored segments dir missing: %v", err)
	}
}

func TestRecordingCapacityLedgerBlocksInFlightStartRaceAndReleasesOnCancel(t *testing.T) {
	rtpA := availableLoopbackRTPAddress(t)
	socketA := newNamedCaptureControl(t, "cam-a", rtpA)
	rtpB := availableLoopbackRTPAddress(t)
	socketB := newNamedCaptureControl(t, "cam-b", rtpB)

	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = perRecordingBytes + minimumFreeBytes + 1_000
	)
	sharedFS := recordingFilesystemID{hasFSID: true, fsid: [2]int32{0xaa, 0xbb}}

	config, err := (Config{
		ControlAddress:     "127.0.0.1:0",
		SessionGracePeriod: 10 * time.Millisecond,
		Sources: []SourceConfig{
			{ID: "cam-a", RTPListenAddress: rtpA, ControlSocket: socketA},
			{ID: "cam-b", RTPListenAddress: rtpB, ControlSocket: socketB},
		},
		Recording: RecordingConfig{
			Root:                    t.TempDir(),
			MaxBitrateBitsPerSecond: 8_000_000,
			SegmentDuration:         time.Second,
			MaxDuration:             time.Minute,
			FinalizeTimeout:         time.Second,
			MinimumFreeBytes:        minimumFreeBytes,
			CapacitySafetyFactor:    1.0,
		},
	}).normalized()
	if err != nil {
		t.Fatalf("normalize config: %v", err)
	}

	gate := make(chan struct{})
	entered := make(chan string, 2)
	control := &failingRecordingControl{
		fakeMediaMTXControl: newFakeMediaMTXControl("cam-a", "cam-b"),
		configureGate:       gate,
		configureEntered:    entered,
		configureErr:        errors.New("injected abort after gate"),
	}
	server := newMediaMTXServer(config, MediaMTXSettings{}, control, newFakeMediaMTXProcess())
	server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
	})
	if err := server.Start(); err != nil {
		t.Fatalf("start MediaMTX server: %v", err)
	}
	defer server.Close()

	camADone := make(chan error, 1)
	go func() {
		_, startErr := server.StartRecording(context.Background(), "cam-a", StartRecordingRequest{DurationSeconds: 10})
		camADone <- startErr
	}()

	select {
	case who := <-entered:
		if who != "cam-a" {
			t.Fatalf("entered=%q, want cam-a", who)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cam-a did not enter ConfigureRecording")
	}

	// While cam-a is mid-setup (before registration in server.recordings),
	// cam-b must already observe the in-flight reservation and be rejected.
	if _, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("cam-b during in-flight cam-a start err=%v, want ErrInsufficientCapacity", err)
	}

	// Release gate so cam-a fails ConfigureRecording, confirms disable, and releases its reservation.
	close(gate)
	if err := <-camADone; err == nil {
		t.Fatal("expected cam-a ConfigureRecording error")
	}
	if server.recordingLedger.ActiveReservations() != 0 || server.recordingLedger.ReservedBytes(sharedFS) != 0 {
		t.Fatalf("reservation leaked after cam-a failure: active=%d reserved=%d",
			server.recordingLedger.ActiveReservations(), server.recordingLedger.ReservedBytes(sharedFS))
	}

	// Now cam-b succeeds cleanly.
	control.mu.Lock()
	control.configureErr = nil
	control.mu.Unlock()
	createdB, err := server.StartRecording(context.Background(), "cam-b", StartRecordingRequest{DurationSeconds: 10})
	if err != nil {
		t.Fatalf("cam-b after cam-a abort failed: %v", err)
	}
	if _, err := server.StopRecording(context.Background(), createdB.RecordingID); err != nil {
		t.Fatalf("stop cam-b: %v", err)
	}
	if server.recordingLedger.ActiveReservations() != 0 {
		t.Fatalf("active reservations after cam-b stop=%d, want 0", server.recordingLedger.ActiveReservations())
	}
}

// MF-9: Two independent MediaMTXServer instances sharing the same Recording.Root
// MUST serialize via the shared lockfile ledger and MUST NOT overcommit free space.
func TestRecordingCapacityLedgerCrossInstanceSharedRootNoOvercommit(t *testing.T) {
	sharedRoot := t.TempDir()
	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = 2*perRecordingBytes + minimumFreeBytes + 500_000
	)
	sharedFS := recordingFilesystemID{fsType: 0xef53, hasFSID: true, fsid: [2]int32{0x1111, 0x2222}}

	buildServer := func(prefix string) (*MediaMTXServer, []string) {
		ids := []string{prefix + "-1", prefix + "-2"}
		sources := make([]SourceConfig, len(ids))
		for i, id := range ids {
			rtp := availableLoopbackRTPAddress(t)
			sources[i] = SourceConfig{
				ID:               id,
				RTPListenAddress: rtp,
				ControlSocket:    newNamedCaptureControl(t, id, rtp),
			}
		}
		cfg, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 10 * time.Millisecond,
			Sources:            sources,
			Recording: RecordingConfig{
				Root:                    sharedRoot,
				MaxBitrateBitsPerSecond: 8_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        minimumFreeBytes,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize %s config: %v", prefix, err)
		}
		srv := newMediaMTXServer(cfg, MediaMTXSettings{}, newFakeMediaMTXControl(ids...), newFakeMediaMTXProcess())
		// Independent ledger per server instance, sharing only sharedRoot on disk.
		srv.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
			return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
		})
		if err := srv.Start(); err != nil {
			t.Fatalf("start %s server: %v", prefix, err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		return srv, ids
	}

	serverA, idsA := buildServer("instA")
	serverB, idsB := buildServer("instB")

	type attempt struct {
		server   *MediaMTXServer
		sourceID string
		manifest RecordingManifest
		err      error
	}
	attempts := []attempt{
		{server: serverA, sourceID: idsA[0]},
		{server: serverA, sourceID: idsA[1]},
		{server: serverB, sourceID: idsB[0]},
		{server: serverB, sourceID: idsB[1]},
	}
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := range attempts {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			manifest, err := attempts[idx].server.StartRecording(
				context.Background(),
				attempts[idx].sourceID,
				StartRecordingRequest{DurationSeconds: 10},
			)
			attempts[idx].manifest = manifest
			attempts[idx].err = err
		}(i)
	}
	close(gate)
	wg.Wait()

	var admitted, rejected []attempt
	for _, item := range attempts {
		switch {
		case item.err == nil:
			admitted = append(admitted, item)
		case errors.Is(item.err, ErrInsufficientCapacity):
			rejected = append(rejected, item)
		default:
			t.Fatalf("unexpected error for %s: %v", item.sourceID, item.err)
		}
	}
	if len(admitted) != 2 || len(rejected) != 2 {
		t.Fatalf("cross-instance admitted=%d rejected=%d, want 2 and 2", len(admitted), len(rejected))
	}
	if sharedCount, err := serverA.recordingLedger.SharedActiveReservations(sharedRoot); err != nil || sharedCount != 2 {
		t.Fatalf("shared active reservations=%d err=%v, want 2", sharedCount, err)
	}
	if sharedBytes, err := serverB.recordingLedger.SharedReservedBytes(sharedRoot, sharedFS); err != nil || sharedBytes != 2*perRecordingBytes {
		t.Fatalf("shared reserved bytes=%d err=%v, want %d", sharedBytes, err, 2*perRecordingBytes)
	}

	// Stopping one admitted recording lets one rejected source on the peer server start.
	if _, err := admitted[0].server.StopRecording(context.Background(), admitted[0].manifest.RecordingID); err != nil {
		t.Fatalf("stop admitted[0]: %v", err)
	}
	retry, err := rejected[0].server.StartRecording(
		context.Background(),
		rejected[0].sourceID,
		StartRecordingRequest{DurationSeconds: 10},
	)
	if err != nil {
		t.Fatalf("peer server start after release failed: %v", err)
	}
	// Fourth source is still blocked across instances.
	if _, err := rejected[1].server.StartRecording(
		context.Background(),
		rejected[1].sourceID,
		StartRecordingRequest{DurationSeconds: 10},
	); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("fourth cross-instance source err=%v, want ErrInsufficientCapacity", err)
	}

	if _, err := admitted[1].server.StopRecording(context.Background(), admitted[1].manifest.RecordingID); err != nil {
		t.Fatalf("stop admitted[1]: %v", err)
	}
	if _, err := rejected[0].server.StopRecording(context.Background(), retry.RecordingID); err != nil {
		t.Fatalf("stop retry: %v", err)
	}
	if sharedCount, err := serverA.recordingLedger.SharedActiveReservations(sharedRoot); err != nil || sharedCount != 0 {
		t.Fatalf("shared active reservations after cleanup=%d err=%v, want 0", sharedCount, err)
	}
}

// MF-9: Real cross-process flock coordination + dead PID & PID-reuse pruning.
func TestRecordingCapacityLedgerCrossProcessFlockAndDeadPIDPruning(t *testing.T) {
	sharedRoot := t.TempDir()
	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
		availableBytes    = perRecordingBytes + minimumFreeBytes + 1_000
	)
	sharedFS := recordingFilesystemID{fsType: 0xef53, hasFSID: true, fsid: [2]int32{0x77, 0x88}}

	cmd := exec.Command(os.Args[0], "-test.run=^TestRecordingCapacityLedgerSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"XGC_TEST_CAPACITY_HELPER=1",
		"XGC_TEST_CAPACITY_ROOT="+sharedRoot,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	defer stdin.Close()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper subprocess: %v", err)
	}
	scanner := bufio.NewScanner(stdout)
	ready := false
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "RESERVED" {
			ready = true
			break
		}
	}
	if !ready {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("helper subprocess did not report RESERVED")
	}

	parentLedger := newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: availableBytes}, nil
	})
	cfg := RecordingConfig{
		Root:                    sharedRoot,
		MaxBitrateBitsPerSecond: 8_000_000,
		MinimumFreeBytes:        minimumFreeBytes,
		CapacitySafetyFactor:    1.0,
	}

	// While child process is alive holding 10 MB, parent process MUST be rejected.
	if _, err := parentLedger.Reserve(cfg, 10*time.Second); !errors.Is(err, ErrInsufficientCapacity) {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("parent process overcommitted live child process reservation: err=%v", err)
	}
	if count, err := parentLedger.SharedActiveReservations(sharedRoot); err != nil || count != 1 {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("shared count with live child=%d err=%v, want 1", count, err)
	}

	// Abruptly SIGKILL child process (without releasing!) and wait for exit.
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("kill helper subprocess: %v", err)
	}
	_ = cmd.Wait()

	// Parent process now prunes dead PID entry and admits cleanly.
	res, err := parentLedger.Reserve(cfg, 10*time.Second)
	if err != nil {
		t.Fatalf("parent process reserve after dead child pruning failed: %v", err)
	}
	if count, err := parentLedger.SharedActiveReservations(sharedRoot); err != nil || count != 1 {
		res.Release()
		t.Fatalf("shared count after dead PID pruning=%d err=%v, want 1", count, err)
	}
	res.Release()

	// Also verify PID-reuse pruning: an entry bearing our own live PID but a
	// mismatched start timestamp MUST be pruned as stale!
	if err := withRecordingRootLock(sharedRoot, func(rootDir *os.File) error {
		return writePersistedCapacityLedger(rootDir, persistedCapacityLedger{
			SchemaVersion: capacityLedgerSchema,
			Entries: []persistedCapacityLedgerEntry{{
				ReservationID: "stale-reused-pid",
				InstanceID:    "old-instance",
				PID:           os.Getpid(),
				PIDStartTicks: currentProcessStartTicks() + 999999,
				FilesystemID:  sharedFS.String(),
				ReservedBytes: perRecordingBytes,
				CreatedAt:     time.Now().UTC(),
			}},
		})
	}); err != nil {
		t.Fatalf("seed stale reused-PID ledger entry: %v", err)
	}
	res2, err := parentLedger.Reserve(cfg, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve did not prune stale reused-PID entry: %v", err)
	}
	res2.Release()
}

func TestRecordingCapacityLedgerSubprocessHelper(t *testing.T) {
	if os.Getenv("XGC_TEST_CAPACITY_HELPER") != "1" {
		return
	}
	root := os.Getenv("XGC_TEST_CAPACITY_ROOT")
	sharedFS := recordingFilesystemID{fsType: 0xef53, hasFSID: true, fsid: [2]int32{0x77, 0x88}}
	ledger := newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: 12_001_000}, nil
	})
	res, err := ledger.Reserve(RecordingConfig{
		Root:                    root,
		MaxBitrateBitsPerSecond: 8_000_000,
		MinimumFreeBytes:        2_000_000,
		CapacitySafetyFactor:    1.0,
	}, 10*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper reserve failed: %v\n", err)
		os.Exit(2)
	}
	_ = res
	fmt.Println("RESERVED")
	// Block until parent kills us or closes stdin (do NOT call res.Release()).
	buf := make([]byte, 1)
	_, _ = os.Stdin.Read(buf)
}

// SF-3: Verify coherent deduction of already-allocated segment bytes against
// Bavail, clamping of bitrate overruns to zero remaining, and sparse-file guard.
func TestRecordingCapacityLedgerCalibratesWrittenBytesAndClampsOverruns(t *testing.T) {
	root := t.TempDir()
	const (
		perRecordingBytes = uint64(10_000_000)
		minimumFreeBytes  = uint64(2_000_000)
	)
	sharedFS := recordingFilesystemID{fsType: 0xef53, hasFSID: true, fsid: [2]int32{0xaa, 0xcc}}

	var simulatedAvailable atomic.Uint64
	simulatedAvailable.Store(22_000_000) // Fits 2x10M + 2M minFree initially.

	ledger := newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
		return recordingFilesystemStats{id: sharedFS, availableBytes: simulatedAvailable.Load()}, nil
	})
	cfg := RecordingConfig{
		Root:                    root,
		MaxBitrateBitsPerSecond: 8_000_000,
		MinimumFreeBytes:        minimumFreeBytes,
		CapacitySafetyFactor:    1.0,
	}

	// 1. Reserve rec-1 (10 MB) and attach its recording directory.
	res1, err := ledger.Reserve(cfg, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve rec-1: %v", err)
	}
	defer res1.Release()
	rec1Dir, err := createRecordingDirectoryAnchored(root, "rec-1", res1)
	if err != nil {
		t.Fatalf("create rec-1 dir: %v", err)
	}
	res1.AttachRecordingDir("rec-1")

	// 2. Write 6 MB of real allocated segment bytes to disk and reduce Bavail
	// by 6 MB (simulating real filesystem space consumption: 22M -> 16M).
	const written6MB = 6_000_000
	part1 := filepath.Join(rec1Dir, "segments", "seg-001.mp4")
	if err := os.WriteFile(part1, make([]byte, written6MB), 0o640); err != nil {
		t.Fatalf("write 6MB segment: %v", err)
	}
	simulatedAvailable.Store(22_000_000 - written6MB) // 16,000,000

	remaining, err := ledger.SharedRemainingBytes(root, sharedFS)
	if err != nil || remaining != perRecordingBytes-written6MB {
		t.Fatalf("remaining=%d err=%v, want %d", remaining, err, perRecordingBytes-written6MB)
	}

	// Without coherent calibration, activeReserved(10M) + req(10M) + minFree(2M) = 22M > 16M
	// would falsely refuse. With coherent calibration: remaining(4M) + 10M + 2M = 16M <= 16M -> ADMITTED!
	res2, err := ledger.Reserve(cfg, 10*time.Second)
	if err != nil {
		t.Fatalf("calibrated reserve rec-2 failed: %v", err)
	}
	res2.Release()

	// 3. Bitrate overrun clamping: write another 6 MB to rec-1 (total 12 MB > 10 MB reserved)
	// and reduce Bavail to 10 MB. Remaining for rec-1 must clamp at 0 (NEVER negative!).
	part2 := filepath.Join(rec1Dir, "segments", "seg-002.mp4")
	if err := os.WriteFile(part2, make([]byte, written6MB), 0o640); err != nil {
		t.Fatalf("write overrun segment: %v", err)
	}
	simulatedAvailable.Store(10_000_000)
	remainingOverrun, err := ledger.SharedRemainingBytes(root, sharedFS)
	if err != nil || remainingOverrun != 0 {
		t.Fatalf("overrun remaining=%d err=%v, want 0", remainingOverrun, err)
	}
	// Requesting 9 MB (duration 9s) needs 9M + 2M minFree = 11M > 10M available -> MUST BE REJECTED!
	if _, err := ledger.Reserve(cfg, 9*time.Second); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("overrun granted phantom free space: err=%v, want ErrInsufficientCapacity", err)
	}
	res1.Release()

	// 4. Sparse file guard: a truncated sparse file with st_blocks == 0 MUST NOT
	// deduct bytes from reserved capacity.
	simulatedAvailable.Store(12_500_000)
	res3, err := ledger.Reserve(cfg, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve rec-3: %v", err)
	}
	defer res3.Release()
	rec3Dir, err := createRecordingDirectoryAnchored(root, "rec-3", res3)
	if err != nil {
		t.Fatalf("create rec-3 dir: %v", err)
	}
	res3.AttachRecordingDir("rec-3")
	sparseFile := filepath.Join(rec3Dir, "segments", "sparse.mp4")
	f, err := os.OpenFile(sparseFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		t.Fatalf("create sparse file: %v", err)
	}
	if err := f.Truncate(5_000_000); err != nil {
		_ = f.Close()
		t.Fatalf("truncate sparse file: %v", err)
	}
	_ = f.Close()
	remainingSparse, err := ledger.SharedRemainingBytes(root, sharedFS)
	if err != nil || remainingSparse != perRecordingBytes {
		t.Fatalf("sparse file falsely deducted capacity: remaining=%d err=%v, want %d", remainingSparse, err, perRecordingBytes)
	}
}

// MF-9: Stress concurrent start, list, status, stop, reconcile, and shutdown
// interleavings under -race to verify synchronized timer publication and zero races.
func TestRecordingStartListStopShutdownStressUnderRace(t *testing.T) {
	for round := range 4 {
		t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
			const sourceCount = 3
			sources := make([]SourceConfig, sourceCount)
			sourceIDs := make([]string, sourceCount)
			for i := range sourceCount {
				rtp := availableLoopbackRTPAddress(t)
				id := fmt.Sprintf("stress-%d-%d", round, i)
				sourceIDs[i] = id
				sources[i] = SourceConfig{
					ID:               id,
					RTPListenAddress: rtp,
					ControlSocket:    newNamedCaptureControl(t, id, rtp),
				}
			}
			sharedFS := recordingFilesystemID{dev: uint64(900 + round)}
			root := t.TempDir()
			cfg, err := (Config{
				ControlAddress:     "127.0.0.1:0",
				SessionGracePeriod: 5 * time.Millisecond,
				Sources:            sources,
				Recording: RecordingConfig{
					Root:                    root,
					MaxBitrateBitsPerSecond: 1_000_000,
					SegmentDuration:         time.Second,
					MaxDuration:             time.Minute,
					FinalizeTimeout:         time.Second,
					MinimumFreeBytes:        1,
					CapacitySafetyFactor:    1.0,
				},
			}).normalized()
			if err != nil {
				t.Fatalf("normalize config: %v", err)
			}
			server := newMediaMTXServer(cfg, MediaMTXSettings{}, newFakeMediaMTXControl(sourceIDs...), newFakeMediaMTXProcess())
			server.recordingFenceBudget = 150 * time.Millisecond
			server.recordingLedger = newRecordingCapacityLedger(func(string) (recordingFilesystemStats, error) {
				return recordingFilesystemStats{id: sharedFS, availableBytes: 100_000_000}, nil
			})
			if err := server.Start(); err != nil {
				t.Fatalf("start stress server: %v", err)
			}

			var wg sync.WaitGroup
			stopHammer := make(chan struct{})

			// Concurrent readers (list, get, source statuses) and stoppers racing with starts!
			wg.Add(2)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopHammer:
						return
					default:
						list := server.Recordings()
						for _, rec := range list {
							_, _ = server.Recording(rec.RecordingID)
						}
						_ = server.SourceStatuses()
					}
				}
			}()
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopHammer:
						return
					default:
						list := server.Recordings()
						for _, rec := range list {
							if rec.State == RecordingWaiting || rec.State == RecordingActive {
								_, _ = server.StopRecording(context.Background(), rec.RecordingID)
							}
						}
					}
				}
			}()

			// Concurrent starters across sources with 1s expiry timers racing against stop & shutdown!
			for _, id := range sourceIDs {
				wg.Add(1)
				go func(sourceID string) {
					defer wg.Done()
					for range 3 {
						rec, startErr := server.StartRecording(
							context.Background(),
							sourceID,
							StartRecordingRequest{DurationSeconds: 1},
						)
						if startErr == nil {
							_, _ = server.StopRecording(context.Background(), rec.RecordingID)
						}
					}
				}(id)
			}

			// Start one more recording right before shutdown to exercise concurrent start/stop/Close().
			time.Sleep(50 * time.Millisecond)
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = server.StartRecording(context.Background(), sourceIDs[0], StartRecordingRequest{DurationSeconds: 1})
			}()

			if err := server.Close(); err != nil {
				close(stopHammer)
				wg.Wait()
				t.Fatalf("Close() during stress round %d failed: %v", round, err)
			}
			close(stopHammer)
			wg.Wait()

			if server.recordingLedger.ActiveReservations() != 0 {
				t.Fatalf("round %d leaked local reservations: %d", round, server.recordingLedger.ActiveReservations())
			}
			if sharedCount, err := server.recordingLedger.SharedActiveReservations(root); err != nil || sharedCount != 0 {
				t.Fatalf("round %d leaked shared reservations: %d err=%v", round, sharedCount, err)
			}
		})
	}

	t.Run("timer-expiry-races-with-list-stop-and-close", func(t *testing.T) {
		rtp := availableLoopbackRTPAddress(t)
		root := t.TempDir()
		cfg, err := (Config{
			ControlAddress:     "127.0.0.1:0",
			SessionGracePeriod: 5 * time.Millisecond,
			Sources: []SourceConfig{{
				ID:               "timer-cam",
				RTPListenAddress: rtp,
				ControlSocket:    newNamedCaptureControl(t, "timer-cam", rtp),
			}},
			Recording: RecordingConfig{
				Root:                    root,
				MaxBitrateBitsPerSecond: 1_000_000,
				SegmentDuration:         time.Second,
				MaxDuration:             time.Minute,
				FinalizeTimeout:         time.Second,
				MinimumFreeBytes:        1,
				CapacitySafetyFactor:    1.0,
			},
		}).normalized()
		if err != nil {
			t.Fatalf("normalize config: %v", err)
		}
		server := newMediaMTXServer(cfg, MediaMTXSettings{}, newFakeMediaMTXControl("timer-cam"), newFakeMediaMTXProcess())
		if err := server.Start(); err != nil {
			t.Fatalf("start timer stress server: %v", err)
		}
		defer server.Close()

		created, err := server.StartRecording(context.Background(), "timer-cam", StartRecordingRequest{DurationSeconds: 1})
		if err != nil {
			t.Fatalf("start 1s recording: %v", err)
		}
		doneReading := make(chan struct{})
		var readerWG sync.WaitGroup
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-doneReading:
					return
				default:
					_ = server.Recordings()
					_, _ = server.Recording(created.RecordingID)
				}
			}
		}()
		// Wait for the 1s expiry timer to fire and finalize the recording cleanly.
		deadline := time.Now().Add(4 * time.Second)
		for {
			manifest, found := server.Recording(created.RecordingID)
			if found && manifest.State == RecordingComplete && server.recordingLedger.ActiveReservations() == 0 {
				break
			}
			if time.Now().After(deadline) {
				close(doneReading)
				readerWG.Wait()
				t.Fatalf("1s expiry timer did not finalize recording: found=%v state=%s activeRes=%d",
					found, manifest.State, server.recordingLedger.ActiveReservations())
			}
			time.Sleep(20 * time.Millisecond)
		}
		close(doneReading)
		readerWG.Wait()
	})
}
