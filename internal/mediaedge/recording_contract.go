package mediaedge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	recordingManifestSchema = "xgc.media-recording.v1"
	recordingManifestName   = "manifest.json"

	capacityLedgerSchema   = "xgc.media-recording-capacity-ledger.v1"
	capacityLedgerFileName = ".xgc-capacity-ledger.json"
	capacityLedgerLockName = ".xgc-capacity-ledger.lock"
	maxCapacityLedgerBytes = 1 << 20
)

var (
	ErrRecordingDisabled     = errors.New("media recording is not configured")
	ErrRecordingNotFound     = errors.New("media recording was not found")
	ErrRecordingConflict     = errors.New("media source already has an active recording")
	ErrInsufficientCapacity  = errors.New("insufficient recording capacity")
	ErrRecordingFencePending = errors.New("media recording writer stop is pending reconciliation")
)

type RecordingState string

const (
	RecordingWaiting  RecordingState = "waiting-keyframe"
	RecordingActive   RecordingState = "recording"
	RecordingStopping RecordingState = "stopping"
	RecordingComplete RecordingState = "completed"
	RecordingFailed   RecordingState = "failed"
)

// StartRecordingRequest intentionally requires a bounded duration. Capacity
// admission cannot be honest without knowing how long the peak bitrate may be
// written.
type StartRecordingRequest struct {
	DurationSeconds int64 `json:"durationSeconds"`
}

type RecordingCodec struct {
	Name              string  `json:"name"`
	Container         string  `json:"container"`
	Width             int     `json:"width"`
	Height            int     `json:"height"`
	FPS               float64 `json:"fps"`
	RTPPayloadType    int     `json:"rtpPayloadType"`
	RTPClockRate      int     `json:"rtpClockRate"`
	SDPFmtpLine       string  `json:"sdpFmtpLine"`
	StreamCopy        bool    `json:"streamCopy"`
	MaxBitrateBitsSec uint64  `json:"maxBitrateBitsPerSecond"`
}

// The queue and frame-index fields remain in the stable product manifest for
// compatibility. MediaMTX owns packet buffering and fMP4 muxing, so the XGC
// control layer leaves implementation-specific counters at zero.
type RecordingQueueStatus struct {
	CapacityPackets  int    `json:"capacityPackets"`
	DepthPackets     int    `json:"depthPackets"`
	HighWaterPackets uint64 `json:"highWaterPackets"`
	OverflowPackets  uint64 `json:"overflowPackets"`
}

type RecordingSegment struct {
	Index             int       `json:"index"`
	Path              string    `json:"path"`
	FrameIndexPath    string    `json:"frameIndexPath"`
	StartedAt         time.Time `json:"startedAt"`
	EndedAt           time.Time `json:"endedAt"`
	StartRTPTimestamp uint32    `json:"startRtpTimestamp"`
	EndRTPTimestamp   uint32    `json:"endRtpTimestamp"`
	AccessUnits       uint64    `json:"accessUnits"`
	Keyframes         uint64    `json:"keyframes"`
	Bytes             uint64    `json:"bytes"`
	FrameIndexBytes   uint64    `json:"frameIndexBytes"`
	EndReason         string    `json:"endReason"`
}

type RecordingFrameIndexEntry struct {
	AccessUnit        uint64    `json:"accessUnit"`
	SegmentAccessUnit uint64    `json:"segmentAccessUnit"`
	StartSequence     uint16    `json:"startRtpSequence"`
	EndSequence       uint16    `json:"endRtpSequence"`
	RTPTimestamp      uint32    `json:"rtpTimestamp"`
	SegmentPTS90k     uint32    `json:"segmentPts90k"`
	EdgeIngressTime   time.Time `json:"edgeIngressTime"`
	Keyframe          bool      `json:"keyframe"`
	AnnexBBytes       int       `json:"annexBBytes"`
}

// RecordingManifest is the stable product metadata/status contract. MediaMTX
// writes the native fMP4 segments; XGC owns lifecycle intent and this manifest.
type RecordingManifest struct {
	SchemaVersion            string               `json:"schemaVersion"`
	RecordingID              string               `json:"recordingId"`
	SourceID                 string               `json:"sourceId"`
	State                    RecordingState       `json:"state"`
	CreatedAt                time.Time            `json:"createdAt"`
	CaptureStartedAt         *time.Time           `json:"captureStartedAt,omitempty"`
	StoppedAt                *time.Time           `json:"stoppedAt,omitempty"`
	RequestedDurationSeconds int64                `json:"requestedDurationSeconds"`
	Codec                    RecordingCodec       `json:"codec"`
	Queue                    RecordingQueueStatus `json:"queue"`
	PacketsObserved          uint64               `json:"packetsObserved"`
	PacketsQueued            uint64               `json:"packetsQueued"`
	RTPPacketsLost           uint64               `json:"rtpPacketsLost"`
	Discontinuities          uint64               `json:"discontinuities"`
	AccessUnitsDiscarded     uint64               `json:"accessUnitsDiscarded"`
	AccessUnitsWritten       uint64               `json:"accessUnitsWritten"`
	KeyframesWritten         uint64               `json:"keyframesWritten"`
	Bytes                    uint64               `json:"bytes"`
	FrameIndexBytes          uint64               `json:"frameIndexBytes"`
	Segments                 []RecordingSegment   `json:"segments"`
	FailureReason            string               `json:"failureReason,omitempty"`
}

func writeRecordingManifest(root string, manifest RecordingManifest) error {
	manifestPath, err := recordingPathWithinRoot(root, manifest.RecordingID, recordingManifestName)
	if err != nil {
		return err
	}
	partialPath := manifestPath + ".part"
	content, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("encode recording manifest: %w", err)
	}
	content = append(content, '\n')
	file, err := os.OpenFile(partialPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("create recording manifest: %w", err)
	}
	if _, err := file.Write(content); err != nil {
		_ = file.Close()
		_ = os.Remove(partialPath)
		return fmt.Errorf("write recording manifest: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(partialPath)
		return fmt.Errorf("sync recording manifest: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(partialPath)
		return fmt.Errorf("close recording manifest: %w", err)
	}
	if err := os.Rename(partialPath, manifestPath); err != nil {
		_ = os.Remove(partialPath)
		return fmt.Errorf("atomically replace recording manifest: %w", err)
	}
	return syncDirectory(manifestPath)
}

func createRecordingDirectory(root string, recordingID string) (string, error) {
	return createRecordingDirectoryAnchored(root, recordingID, nil)
}

// createRecordingDirectoryAnchored creates <root>/<recordingID>/segments using
// *at syscalls anchored to an opened root directory descriptor and verifies via
// fstat + fstatfs on each opened descriptor that the writer target directory
// resides on the exact same mount and filesystem that capacity was admitted on.
func createRecordingDirectoryAnchored(
	root string,
	recordingID string,
	reservation *recordingCapacityReservation,
) (string, error) {
	path, err := recordingPathWithinRoot(root, recordingID)
	if err != nil {
		return "", err
	}
	rootDir, err := openRecordingRootDir(root)
	if err != nil {
		return "", fmt.Errorf("open recording root directory: %w", err)
	}
	defer rootDir.Close()
	rootStats, err := statRecordingDirFD(rootDir)
	if err != nil {
		return "", err
	}
	if reservation != nil && reservation.stats.anchored {
		if rootStats.id != reservation.stats.id ||
			rootStats.mountDev != reservation.stats.mountDev ||
			rootStats.rootIno != reservation.stats.rootIno {
			return "", fmt.Errorf(
				"recording root mount changed between capacity admission (%s dev=%d ino=%d) and directory creation (%s dev=%d ino=%d)",
				reservation.stats.id, reservation.stats.mountDev, reservation.stats.rootIno,
				rootStats.id, rootStats.mountDev, rootStats.rootIno,
			)
		}
	}
	rootFD := int(rootDir.Fd())
	if err := syscall.Mkdirat(rootFD, recordingID, 0o750); err != nil {
		return "", fmt.Errorf("create recording directory: %w", err)
	}
	recFD, err := syscall.Openat(rootFD, recordingID, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("open recording directory: %w", err)
	}
	recDir := os.NewFile(uintptr(recFD), path)
	cleanupRec := func() {
		_ = recDir.Close()
		_ = os.Remove(path)
	}
	recStats, err := statRecordingDirFD(recDir)
	if err != nil {
		cleanupRec()
		return "", err
	}
	if recStats.id != rootStats.id || recStats.mountDev != rootStats.mountDev {
		cleanupRec()
		return "", errors.New("recording directory does not match anchored recording root mount")
	}
	if err := syscall.Mkdirat(int(recDir.Fd()), "segments", 0o750); err != nil {
		cleanupRec()
		return "", fmt.Errorf("create recording segment directory: %w", err)
	}
	segPath := filepath.Join(path, "segments")
	segFD, err := syscall.Openat(int(recDir.Fd()), "segments", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		_ = os.Remove(segPath)
		cleanupRec()
		return "", fmt.Errorf("open recording segment directory: %w", err)
	}
	segDir := os.NewFile(uintptr(segFD), segPath)
	segStats, err := statRecordingDirFD(segDir)
	_ = segDir.Close()
	if err != nil {
		_ = os.Remove(segPath)
		cleanupRec()
		return "", err
	}
	if segStats.id != rootStats.id || segStats.mountDev != rootStats.mountDev {
		_ = os.Remove(segPath)
		cleanupRec()
		return "", errors.New("recording segment directory does not match anchored recording root mount")
	}
	_ = recDir.Close()
	return path, nil
}

func recordingPathWithinRoot(root string, elements ...string) (string, error) {
	root = filepath.Clean(root)
	path := root
	for _, element := range elements {
		if element == "" || element == "." || element == ".." ||
			filepath.IsAbs(element) || filepath.Base(element) != element {
			return "", errors.New("recording path element is invalid")
		}
		path = filepath.Join(path, element)
	}
	relative, err := filepath.Rel(root, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", errors.New("recording path escapes configured root")
	}
	return path, nil
}

// recordingFilesystemID scopes backing storage pool identity by kernel
// filesystem type. When the kernel exposes a non-zero FSID, (fsType, fsid)
// identifies the backing pool across bind mounts/subvolumes; when FSID is zero
// (for example tmpfs or overlayfs), (fsType, dev) scopes identity to the host
// mount device. Writer mount anchoring additionally checks exact st_dev/st_ino
// via recordingFilesystemStats.
type recordingFilesystemID struct {
	fsType  int64
	hasFSID bool
	fsid    [2]int32
	dev     uint64
}

func (id recordingFilesystemID) String() string {
	if id.hasFSID {
		return fmt.Sprintf("type:%x:fsid:%08x%08x", uint64(id.fsType), uint32(id.fsid[0]), uint32(id.fsid[1]))
	}
	return fmt.Sprintf("type:%x:dev:%d", uint64(id.fsType), id.dev)
}

type recordingFilesystemStats struct {
	id             recordingFilesystemID
	mountDev       uint64
	rootIno        uint64
	availableBytes uint64
	anchored       bool
}

type recordingFilesystemStatFunc func(root string) (recordingFilesystemStats, error)

type recordingCapacityEntry struct {
	reservationID string
	root          string
	fsID          recordingFilesystemID
	bytes         uint64
	recordingDir  string
	persisted     bool
}

type persistedCapacityLedger struct {
	SchemaVersion string                         `json:"schemaVersion"`
	Entries       []persistedCapacityLedgerEntry `json:"entries"`
}

type persistedCapacityLedgerEntry struct {
	ReservationID string    `json:"reservationId"`
	InstanceID    string    `json:"instanceId"`
	PID           int       `json:"pid"`
	PIDStartTicks uint64    `json:"pidStartTicks,omitempty"`
	FilesystemID  string    `json:"filesystemId"`
	RecordingDir  string    `json:"recordingDir,omitempty"`
	ReservedBytes uint64    `json:"reservedBytes"`
	CreatedAt     time.Time `json:"createdAt"`
}

type capacityLockfileKey struct {
	dev uint64
	ino uint64
}

var (
	ledgerInstanceCounter atomic.Uint64
	processLedgerLocksMu  sync.Mutex
	processLedgerLocks    = make(map[capacityLockfileKey]*sync.Mutex)
)

func processLedgerLock(dev uint64, ino uint64) *sync.Mutex {
	key := capacityLockfileKey{dev: dev, ino: ino}
	processLedgerLocksMu.Lock()
	mu, exists := processLedgerLocks[key]
	if !exists {
		mu = &sync.Mutex{}
		processLedgerLocks[key] = mu
	}
	processLedgerLocksMu.Unlock()
	return mu
}

// recordingCapacityLedger coordinates recording disk-capacity reservations per
// backing filesystem across both concurrent sources within one server and
// independent media-edge instances/processes sharing a recording root via a
// companion flock lockfile (.xgc-capacity-ledger.lock) guarding atomic updates
// to .xgc-capacity-ledger.json with PID liveness pruning.
//
// Accounting boundary (SF-3):
//   - Admission uses MaxBitrateBitsPerSecond * duration * CapacitySafetyFactor
//     as an upfront peak-bitrate estimate, NOT a hard encoder cap.
//   - For active reservations whose output directory has been attached, admission
//     coherently deducts already-allocated segment bytes (measured strictly
//     BEFORE fstatfs on the same opened directory descriptor inside the flock
//     critical section, using min(st_size, st_blocks*512) and clamped at each
//     reservation's own budget) so steady-state progress is not double-counted
//     against Bavail while concurrent writes during the sample window remain
//     strictly conservative and bitrate overruns never grant phantom capacity.
//   - Because external writers or encoders exceeding the configured peak bitrate
//     can still deplete disk space after admission, admission complements — and
//     does not replace — a separate runtime disk-space guard.
type recordingCapacityLedger struct {
	mu           sync.Mutex
	instanceID   string
	statFS       recordingFilesystemStatFunc
	nextID       uint64
	reservedByFS map[recordingFilesystemID]uint64
	entries      map[uint64]recordingCapacityEntry
}

type recordingCapacityReservation struct {
	ledger        *recordingCapacityLedger
	id            uint64
	reservationID string
	root          string
	fsID          recordingFilesystemID
	stats         recordingFilesystemStats
	bytes         uint64
	persisted     bool
	once          sync.Once
}

func newRecordingCapacityLedger(statFS recordingFilesystemStatFunc) *recordingCapacityLedger {
	seq := ledgerInstanceCounter.Add(1)
	suffix, err := newSnapshotID()
	if err != nil {
		suffix = fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	}
	return &recordingCapacityLedger{
		instanceID:   fmt.Sprintf("edge-%d-%d-%s", os.Getpid(), seq, suffix),
		statFS:       statFS,
		reservedByFS: make(map[recordingFilesystemID]uint64),
		entries:      make(map[uint64]recordingCapacityEntry),
	}
}

func openRecordingRootDir(root string) (*os.File, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, errors.New("recording root is required")
	}
	return os.OpenFile(root, syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
}

// statRecordingDirFD derives both scoped filesystem/mount identity and free
// space from a single opened directory file descriptor via fstat + fstatfs,
// eliminating path/mount TOCTOU between separate path lookups.
func statRecordingDirFD(dir *os.File) (recordingFilesystemStats, error) {
	if dir == nil {
		return recordingFilesystemStats{}, errors.New("recording root directory handle is nil")
	}
	fd := int(dir.Fd())
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return recordingFilesystemStats{}, fmt.Errorf("inspect recording filesystem device: %w", err)
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return recordingFilesystemStats{}, errors.New("recording root is not a directory")
	}
	var filesystem syscall.Statfs_t
	if err := syscall.Fstatfs(fd, &filesystem); err != nil {
		return recordingFilesystemStats{}, fmt.Errorf("inspect recording filesystem capacity: %w", err)
	}
	var blockSize uint64
	switch {
	case filesystem.Frsize > 0:
		blockSize = uint64(filesystem.Frsize)
	case filesystem.Bsize > 0:
		blockSize = uint64(filesystem.Bsize)
	}
	available := saturatingMultiply(uint64(filesystem.Bavail), blockSize)
	fsID := recordingFilesystemID{
		fsType: int64(filesystem.Type),
		dev:    uint64(stat.Dev),
	}
	if filesystem.Fsid.X__val[0] != 0 || filesystem.Fsid.X__val[1] != 0 {
		fsID = recordingFilesystemID{
			fsType:  int64(filesystem.Type),
			hasFSID: true,
			fsid:    filesystem.Fsid.X__val,
		}
	}
	return recordingFilesystemStats{
		id:             fsID,
		mountDev:       uint64(stat.Dev),
		rootIno:        uint64(stat.Ino),
		availableBytes: available,
		anchored:       true,
	}, nil
}

func defaultRecordingFilesystemStat(root string) (recordingFilesystemStats, error) {
	dir, err := openRecordingRootDir(root)
	if err != nil {
		return recordingFilesystemStats{}, fmt.Errorf("open recording root directory: %w", err)
	}
	defer dir.Close()
	return statRecordingDirFD(dir)
}

func withRecordingRootLock(root string, fn func(rootDir *os.File) error) error {
	rootDir, err := openRecordingRootDir(root)
	if err != nil {
		return err
	}
	defer rootDir.Close()
	rootFD := int(rootDir.Fd())
	var rootStat syscall.Stat_t
	if err := syscall.Fstat(rootFD, &rootStat); err != nil {
		return fmt.Errorf("inspect recording root directory: %w", err)
	}
	if rootStat.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return errors.New("recording root is not a directory")
	}
	lockFD, err := syscall.Openat(rootFD, capacityLedgerLockName, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0o640)
	if err != nil {
		return fmt.Errorf("open recording capacity lockfile: %w", err)
	}
	lockFile := os.NewFile(uintptr(lockFD), filepath.Join(root, capacityLedgerLockName))
	defer lockFile.Close()
	var lockStat syscall.Stat_t
	if err := syscall.Fstat(int(lockFile.Fd()), &lockStat); err != nil {
		return fmt.Errorf("inspect recording capacity lockfile: %w", err)
	}
	if lockStat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return errors.New("recording capacity lockfile is not a regular file")
	}
	if lockStat.Dev != rootStat.Dev {
		return errors.New("recording capacity lockfile does not match recording root mount")
	}
	// Serialize independent server instances within the same OS process before
	// acquiring the cross-process flock on the companion lockfile.
	procMu := processLedgerLock(uint64(lockStat.Dev), uint64(lockStat.Ino))
	procMu.Lock()
	defer procMu.Unlock()
	for {
		err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EINTR) {
			return fmt.Errorf("lock recording capacity ledger: %w", err)
		}
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()
	return fn(rootDir)
}

func readPersistedCapacityLedger(rootDir *os.File) (persistedCapacityLedger, error) {
	fd, err := syscall.Openat(int(rootDir.Fd()), capacityLedgerFileName, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ENOENT) {
			return persistedCapacityLedger{SchemaVersion: capacityLedgerSchema}, nil
		}
		return persistedCapacityLedger{}, fmt.Errorf("open recording capacity ledger: %w", err)
	}
	file := os.NewFile(uintptr(fd), capacityLedgerFileName)
	defer file.Close()
	var stat syscall.Stat_t
	if err := syscall.Fstat(int(file.Fd()), &stat); err != nil {
		return persistedCapacityLedger{}, fmt.Errorf("inspect recording capacity ledger: %w", err)
	}
	if stat.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return persistedCapacityLedger{}, errors.New("recording capacity ledger is not a regular file")
	}
	if stat.Size > maxCapacityLedgerBytes {
		return persistedCapacityLedger{}, errors.New("recording capacity ledger exceeds maximum size")
	}
	content, err := io.ReadAll(io.LimitReader(file, maxCapacityLedgerBytes+1))
	if err != nil {
		return persistedCapacityLedger{}, fmt.Errorf("read recording capacity ledger: %w", err)
	}
	if len(content) > maxCapacityLedgerBytes {
		return persistedCapacityLedger{}, errors.New("recording capacity ledger exceeds maximum size")
	}
	var state persistedCapacityLedger
	if err := json.Unmarshal(content, &state); err != nil {
		return persistedCapacityLedger{}, fmt.Errorf("decode recording capacity ledger: %w", err)
	}
	if state.SchemaVersion != capacityLedgerSchema {
		return persistedCapacityLedger{}, fmt.Errorf("unsupported recording capacity ledger schema %q", state.SchemaVersion)
	}
	return state, nil
}

func writePersistedCapacityLedger(rootDir *os.File, state persistedCapacityLedger) error {
	state.SchemaVersion = capacityLedgerSchema
	content, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode recording capacity ledger: %w", err)
	}
	content = append(content, '\n')
	suffix, err := newSnapshotID()
	if err != nil {
		suffix = fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	}
	tempName := fmt.Sprintf(".xgc-capacity-ledger.%s.part", suffix)
	rootFD := int(rootDir.Fd())
	tempFD, err := syscall.Openat(rootFD, tempName, syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0o640)
	if err != nil {
		return fmt.Errorf("create recording capacity ledger temp file: %w", err)
	}
	tempFile := os.NewFile(uintptr(tempFD), tempName)
	cleanup := func() {
		_ = tempFile.Close()
		_ = syscall.Unlinkat(rootFD, tempName)
	}
	if _, err := tempFile.Write(content); err != nil {
		cleanup()
		return fmt.Errorf("write recording capacity ledger: %w", err)
	}
	if err := tempFile.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync recording capacity ledger: %w", err)
	}
	if err := tempFile.Close(); err != nil {
		_ = syscall.Unlinkat(rootFD, tempName)
		return fmt.Errorf("close recording capacity ledger: %w", err)
	}
	if err := syscall.Renameat(rootFD, tempName, rootFD, capacityLedgerFileName); err != nil {
		_ = syscall.Unlinkat(rootFD, tempName)
		return fmt.Errorf("atomically publish recording capacity ledger: %w", err)
	}
	if err := rootDir.Sync(); err != nil {
		return fmt.Errorf("sync recording root directory: %w", err)
	}
	return nil
}

func inspectProcStat(pid int) (byte, uint64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0, err
	}
	content := string(data)
	closeParen := strings.LastIndexByte(content, ')')
	if closeParen < 0 || closeParen+2 >= len(content) {
		return 0, 0, errors.New("malformed proc stat")
	}
	fields := strings.Fields(content[closeParen+2:])
	if len(fields) < 20 || len(fields[0]) == 0 {
		return 0, 0, errors.New("incomplete proc stat")
	}
	startTicks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	return fields[0][0], startTicks, nil
}

func currentProcessStartTicks() uint64 {
	_, ticks, err := inspectProcStat(os.Getpid())
	if err != nil {
		return 0
	}
	return ticks
}

func isLedgerProcessAlive(pid int, expectedStartTicks uint64) bool {
	if pid <= 0 {
		return false
	}
	state, startTicks, err := inspectProcStat(pid)
	if err == nil {
		if state == 'Z' || state == 'X' || state == 'x' {
			return false
		}
		if expectedStartTicks != 0 && startTicks != expectedStartTicks {
			return false
		}
		return true
	}
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ESRCH) {
		return false
	}
	killErr := syscall.Kill(pid, 0)
	return killErr == nil || errors.Is(killErr, syscall.EPERM)
}

func pruneDeadLedgerEntries(entries []persistedCapacityLedgerEntry) ([]persistedCapacityLedgerEntry, bool) {
	kept := make([]persistedCapacityLedgerEntry, 0, len(entries))
	changed := false
	for _, entry := range entries {
		if entry.ReservationID == "" || entry.ReservedBytes == 0 || !isLedgerProcessAlive(entry.PID, entry.PIDStartTicks) {
			changed = true
			continue
		}
		kept = append(kept, entry)
	}
	return kept, changed
}

// measureWrittenSegmentBytes returns a conservative lower bound on bytes
// already allocated on disk inside <root>/<recordingDir>/segments using *at +
// O_NOFOLLOW descriptors anchored to rootDir. Taking min(st_size, st_blocks*512)
// per regular file prevents sparse files from over-deducting against Bavail.
// Callers MUST invoke this BEFORE sampling fstatfs(rootDir.Fd()) inside the
// same flock critical section so concurrent writes remain conservative.
func measureWrittenSegmentBytes(rootDir *os.File, rootPath string, recordingDir string) uint64 {
	if rootDir == nil || strings.TrimSpace(recordingDir) == "" {
		return 0
	}
	if _, err := recordingPathWithinRoot(rootPath, recordingDir, "segments"); err != nil {
		return 0
	}
	recFD, err := syscall.Openat(int(rootDir.Fd()), recordingDir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return 0
	}
	recFile := os.NewFile(uintptr(recFD), filepath.Join(rootPath, recordingDir))
	defer recFile.Close()
	segFD, err := syscall.Openat(int(recFile.Fd()), "segments", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return 0
	}
	segFile := os.NewFile(uintptr(segFD), filepath.Join(rootPath, recordingDir, "segments"))
	defer segFile.Close()
	entries, err := segFile.ReadDir(-1)
	if err != nil {
		return 0
	}
	var total uint64
	for _, entry := range entries {
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := entry.Name()
		if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
			continue
		}
		fileFD, err := syscall.Openat(int(segFile.Fd()), name, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		if err != nil {
			continue
		}
		var st syscall.Stat_t
		statErr := syscall.Fstat(fileFD, &st)
		_ = syscall.Close(fileFD)
		if statErr != nil || st.Mode&syscall.S_IFMT != syscall.S_IFREG || st.Size <= 0 || st.Blocks <= 0 {
			continue
		}
		logical := uint64(st.Size)
		allocated := saturatingMultiply(uint64(st.Blocks), 512)
		written := logical
		if allocated < written {
			written = allocated
		}
		total = saturatingAdd(total, written)
	}
	return total
}

func estimateRecordingMediaBytes(config RecordingConfig, duration time.Duration) (uint64, error) {
	estimated := float64(config.MaxBitrateBitsPerSecond) / 8 * duration.Seconds() * config.CapacitySafetyFactor
	if math.IsNaN(estimated) || math.IsInf(estimated, 0) || estimated < 0 || estimated > float64(math.MaxUint64) {
		return 0, fmt.Errorf("%w: requested recording size overflows capacity calculation", ErrInsufficientCapacity)
	}
	return uint64(math.Ceil(estimated)), nil
}

func (ledger *recordingCapacityLedger) Reserve(
	config RecordingConfig,
	duration time.Duration,
) (*recordingCapacityReservation, error) {
	requiredMedia, err := estimateRecordingMediaBytes(config, duration)
	if err != nil {
		return nil, err
	}
	root := strings.TrimSpace(config.Root)
	if root == "" {
		return nil, errors.New("recording root is required")
	}

	var result *recordingCapacityReservation
	lockErr := withRecordingRootLock(root, func(rootDir *os.File) error {
		state, err := readPersistedCapacityLedger(rootDir)
		if err != nil {
			return err
		}
		liveEntries, pruned := pruneDeadLedgerEntries(state.Entries)
		state.Entries = liveEntries

		// Sample already-written bytes BEFORE sampling fstatfs(rootDir.Fd())
		// inside the same lockfile critical section (t1 <= t2) so any bytes
		// written during admission are never double-credited as free space.
		writtenByResID := make(map[string]uint64, len(state.Entries))
		for _, entry := range state.Entries {
			if entry.RecordingDir != "" {
				writtenByResID[entry.ReservationID] = measureWrittenSegmentBytes(rootDir, root, entry.RecordingDir)
			}
		}

		var stats recordingFilesystemStats
		if ledger.statFS != nil {
			stats, err = ledger.statFS(root)
		} else {
			stats, err = statRecordingDirFD(rootDir)
		}
		if err != nil {
			if pruned {
				_ = writePersistedCapacityLedger(rootDir, state)
			}
			return err
		}

		fsKey := stats.id.String()
		var activeRemaining uint64
		for _, entry := range state.Entries {
			if entry.FilesystemID != fsKey {
				continue
			}
			written := writtenByResID[entry.ReservationID]
			if written > entry.ReservedBytes {
				written = entry.ReservedBytes
			}
			remaining := entry.ReservedBytes - written
			if remaining > math.MaxUint64-activeRemaining {
				return fmt.Errorf("%w: active recording reservations overflow capacity calculation", ErrInsufficientCapacity)
			}
			activeRemaining += remaining
		}
		if requiredMedia > math.MaxUint64-activeRemaining {
			return fmt.Errorf("%w: active recording reservations overflow capacity calculation", ErrInsufficientCapacity)
		}
		totalMedia := activeRemaining + requiredMedia
		required := saturatingAdd(totalMedia, config.MinimumFreeBytes)
		if stats.availableBytes < required {
			if pruned {
				_ = writePersistedCapacityLedger(rootDir, state)
			}
			return fmt.Errorf(
				"%w: fs=%s available=%d required=%d (media=%d activeRemaining=%d reserve=%d)",
				ErrInsufficientCapacity,
				stats.id,
				stats.availableBytes,
				required,
				requiredMedia,
				activeRemaining,
				config.MinimumFreeBytes,
			)
		}

		ledger.mu.Lock()
		ledger.nextID++
		localID := ledger.nextID
		reservationID := fmt.Sprintf("%s-%d", ledger.instanceID, localID)
		ledger.mu.Unlock()

		state.Entries = append(state.Entries, persistedCapacityLedgerEntry{
			ReservationID: reservationID,
			InstanceID:    ledger.instanceID,
			PID:           os.Getpid(),
			PIDStartTicks: currentProcessStartTicks(),
			FilesystemID:  fsKey,
			ReservedBytes: requiredMedia,
			CreatedAt:     time.Now().UTC(),
		})
		if err := writePersistedCapacityLedger(rootDir, state); err != nil {
			return err
		}

		ledger.mu.Lock()
		ledger.entries[localID] = recordingCapacityEntry{
			reservationID: reservationID,
			root:          root,
			fsID:          stats.id,
			bytes:         requiredMedia,
			persisted:     true,
		}
		ledger.reservedByFS[stats.id] = saturatingAdd(ledger.reservedByFS[stats.id], requiredMedia)
		ledger.mu.Unlock()

		result = &recordingCapacityReservation{
			ledger:        ledger,
			id:            localID,
			reservationID: reservationID,
			root:          root,
			fsID:          stats.id,
			stats:         stats,
			bytes:         requiredMedia,
			persisted:     true,
		}
		return nil
	})
	if lockErr == nil {
		return result, nil
	}
	// Pure unit tests with injected statFS may pass synthetic non-existent paths
	// (e.g. /mnt/fs-a). Production (statFS == nil) always fails closed on root errors.
	if ledger.statFS != nil && errors.Is(lockErr, os.ErrNotExist) {
		return ledger.reserveInMemory(config, root, requiredMedia)
	}
	return nil, lockErr
}

func (ledger *recordingCapacityLedger) reserveInMemory(
	config RecordingConfig,
	root string,
	requiredMedia uint64,
) (*recordingCapacityReservation, error) {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	stats, err := ledger.statFS(root)
	if err != nil {
		return nil, err
	}
	activeReserved := ledger.reservedByFS[stats.id]
	if requiredMedia > math.MaxUint64-activeReserved {
		return nil, fmt.Errorf("%w: active recording reservations overflow capacity calculation", ErrInsufficientCapacity)
	}
	totalMedia := activeReserved + requiredMedia
	required := saturatingAdd(totalMedia, config.MinimumFreeBytes)
	if stats.availableBytes < required {
		return nil, fmt.Errorf(
			"%w: fs=%s available=%d required=%d (media=%d activeRemaining=%d reserve=%d)",
			ErrInsufficientCapacity,
			stats.id,
			stats.availableBytes,
			required,
			requiredMedia,
			activeReserved,
			config.MinimumFreeBytes,
		)
	}
	ledger.nextID++
	localID := ledger.nextID
	reservationID := fmt.Sprintf("%s-%d", ledger.instanceID, localID)
	ledger.entries[localID] = recordingCapacityEntry{
		reservationID: reservationID,
		root:          root,
		fsID:          stats.id,
		bytes:         requiredMedia,
		persisted:     false,
	}
	ledger.reservedByFS[stats.id] = totalMedia
	return &recordingCapacityReservation{
		ledger:        ledger,
		id:            localID,
		reservationID: reservationID,
		root:          root,
		fsID:          stats.id,
		stats:         stats,
		bytes:         requiredMedia,
		persisted:     false,
	}, nil
}

func (ledger *recordingCapacityLedger) ReservedBytes(fsID recordingFilesystemID) uint64 {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.reservedByFS[fsID]
}

func (ledger *recordingCapacityLedger) ActiveReservations() int {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return len(ledger.entries)
}

func (ledger *recordingCapacityLedger) SharedActiveReservations(root string) (int, error) {
	var count int
	err := withRecordingRootLock(root, func(rootDir *os.File) error {
		state, err := readPersistedCapacityLedger(rootDir)
		if err != nil {
			return err
		}
		live, pruned := pruneDeadLedgerEntries(state.Entries)
		if pruned {
			state.Entries = live
			if err := writePersistedCapacityLedger(rootDir, state); err != nil {
				return err
			}
		}
		count = len(live)
		return nil
	})
	return count, err
}

func (ledger *recordingCapacityLedger) SharedReservedBytes(root string, fsID recordingFilesystemID) (uint64, error) {
	var total uint64
	fsKey := fsID.String()
	err := withRecordingRootLock(root, func(rootDir *os.File) error {
		state, err := readPersistedCapacityLedger(rootDir)
		if err != nil {
			return err
		}
		live, pruned := pruneDeadLedgerEntries(state.Entries)
		if pruned {
			state.Entries = live
			if err := writePersistedCapacityLedger(rootDir, state); err != nil {
				return err
			}
		}
		for _, entry := range live {
			if entry.FilesystemID == fsKey {
				total = saturatingAdd(total, entry.ReservedBytes)
			}
		}
		return nil
	})
	return total, err
}

func (ledger *recordingCapacityLedger) SharedRemainingBytes(root string, fsID recordingFilesystemID) (uint64, error) {
	var total uint64
	fsKey := fsID.String()
	err := withRecordingRootLock(root, func(rootDir *os.File) error {
		state, err := readPersistedCapacityLedger(rootDir)
		if err != nil {
			return err
		}
		live, pruned := pruneDeadLedgerEntries(state.Entries)
		if pruned {
			state.Entries = live
			if err := writePersistedCapacityLedger(rootDir, state); err != nil {
				return err
			}
		}
		for _, entry := range live {
			if entry.FilesystemID != fsKey {
				continue
			}
			written := measureWrittenSegmentBytes(rootDir, root, entry.RecordingDir)
			if written > entry.ReservedBytes {
				written = entry.ReservedBytes
			}
			total = saturatingAdd(total, entry.ReservedBytes-written)
		}
		return nil
	})
	return total, err
}

// AttachRecordingDir records the relative recording directory name on a live
// reservation so concurrent admission checks can coherently deduct already
// allocated segment bytes from remaining reserved capacity.
func (reservation *recordingCapacityReservation) AttachRecordingDir(recordingID string) {
	if reservation == nil || reservation.ledger == nil || strings.TrimSpace(recordingID) == "" {
		return
	}
	if _, err := recordingPathWithinRoot(reservation.root, recordingID, "segments"); err != nil {
		return
	}
	if reservation.persisted {
		_ = withRecordingRootLock(reservation.root, func(rootDir *os.File) error {
			state, err := readPersistedCapacityLedger(rootDir)
			if err != nil {
				return err
			}
			live, changed := pruneDeadLedgerEntries(state.Entries)
			for index := range live {
				if live[index].ReservationID == reservation.reservationID {
					live[index].RecordingDir = recordingID
					changed = true
					break
				}
			}
			if !changed {
				return nil
			}
			state.Entries = live
			return writePersistedCapacityLedger(rootDir, state)
		})
	}
	ledger := reservation.ledger
	ledger.mu.Lock()
	if entry, exists := ledger.entries[reservation.id]; exists {
		entry.recordingDir = recordingID
		ledger.entries[reservation.id] = entry
	}
	ledger.mu.Unlock()
}

func (reservation *recordingCapacityReservation) Release() {
	if reservation == nil {
		return
	}
	reservation.once.Do(func() {
		ledger := reservation.ledger
		if ledger == nil {
			return
		}
		if reservation.persisted {
			_ = withRecordingRootLock(reservation.root, func(rootDir *os.File) error {
				state, err := readPersistedCapacityLedger(rootDir)
				if err != nil {
					return err
				}
				live, changed := pruneDeadLedgerEntries(state.Entries)
				filtered := live[:0]
				for _, entry := range live {
					if entry.ReservationID == reservation.reservationID {
						changed = true
						continue
					}
					filtered = append(filtered, entry)
				}
				if !changed {
					return nil
				}
				state.Entries = filtered
				return writePersistedCapacityLedger(rootDir, state)
			})
		}
		ledger.mu.Lock()
		defer ledger.mu.Unlock()
		entry, exists := ledger.entries[reservation.id]
		if !exists {
			return
		}
		delete(ledger.entries, reservation.id)
		current := ledger.reservedByFS[entry.fsID]
		if entry.bytes >= current {
			delete(ledger.reservedByFS, entry.fsID)
		} else {
			ledger.reservedByFS[entry.fsID] = current - entry.bytes
		}
	})
}

func saturatingMultiply(left uint64, right uint64) uint64 {
	if left != 0 && right > math.MaxUint64/left {
		return math.MaxUint64
	}
	return left * right
}

func saturatingAdd(left uint64, right uint64) uint64 {
	if right > math.MaxUint64-left {
		return math.MaxUint64
	}
	return left + right
}

func recordingHTTPStatus(err error) int {
	switch {
	case errors.Is(err, ErrRecordingNotFound):
		return http.StatusNotFound
	case errors.Is(err, ErrRecordingConflict):
		return http.StatusConflict
	case errors.Is(err, ErrInsufficientCapacity):
		return http.StatusInsufficientStorage
	case errors.Is(err, ErrRecordingDisabled):
		return http.StatusServiceUnavailable
	case errors.Is(err, ErrRecordingFencePending):
		return http.StatusBadGateway
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return http.StatusGatewayTimeout
	case strings.Contains(err.Error(), "was not found"):
		return http.StatusNotFound
	case strings.Contains(err.Error(), "activate media source"), strings.Contains(err.Error(), "not ready"):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadRequest
	}
}

func syncDirectory(childPath string) error {
	directory, err := os.Open(filepath.Dir(childPath))
	if err != nil {
		return fmt.Errorf("open recording directory for sync: %w", err)
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return fmt.Errorf("sync recording directory: %w", err)
	}
	return nil
}
