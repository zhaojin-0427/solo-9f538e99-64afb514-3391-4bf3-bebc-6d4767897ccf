package tsstore

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Engine is the storage core. All mutating operations are serialized by
// commitMu; the manifest pointer is atomically swapped by compaction and
// snapshot registry updates.
type Engine struct {
	dataDir      string
	manifestPath string

	manifest atomic.Pointer[Manifest]

	commitMu sync.Mutex
	wal      *WAL

	lastSeq atomic.Uint64

	orders   map[string]OrderRec
	conflict map[CKey]int64

	metricMu    sync.RWMutex
	metricNames map[uint32]string
	metricIDs   map[string]uint32
	nextMetric  uint32

	createdAt time.Time
}

// Open opens (or creates) the store at dataDir and runs crash recovery.
func Open(dataDir string) (*Engine, error) {
	if err := os.MkdirAll(filepath.Join(dataDir, "wal"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "seg"), 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "tmp"), 0o755); err != nil {
		return nil, err
	}
	e := &Engine{
		dataDir:      dataDir,
		manifestPath: filepath.Join(dataDir, "manifest.json"),
		orders:       map[string]OrderRec{},
		conflict:     map[CKey]int64{},
		metricNames:  map[uint32]string{},
		metricIDs:    map[string]uint32{},
		createdAt:    time.Now().UTC(),
	}

	m, err := ReadManifest(e.manifestPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		// Fresh store: bootstrap generation 1 with one empty WAL segment.
		m = &Manifest{
			Version:    1,
			Gen:        1,
			Seq:        0,
			NextSnapID: 1,
			Metrics:    map[uint32]string{},
			WALs:       []string{"wal/wal-000001.log"},
			OrdersFile: "orders.bin",
		}
		w, werr := OpenWAL(filepath.Join(dataDir, m.WALs[0]))
		if werr != nil {
			return nil, werr
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		if err := WriteManifest(e.manifestPath, m); err != nil {
			return nil, err
		}
		log.Printf("tsstore: initialized new data directory %s", dataDir)
	}
	e.manifest.Store(m)
	for id, name := range m.Metrics {
		e.metricNames[id] = name
		e.metricIDs[name] = id
		if id >= e.nextMetric {
			e.nextMetric = id + 1
		}
	}

	// Reconcile orphan files from interrupted compactions.
	e.reconcile(m)

	// Load the order registry snapshot (state up to the last compaction).
	if m.OrdersFile != "" {
		ords, oerr := ReadOrdersSnapshot(filepath.Join(dataDir, filepath.FromSlash(m.OrdersFile)))
		if oerr != nil {
			return nil, oerr
		}
		for id, rec := range ords {
			e.orders[id] = rec
		}
	}

	// Seed the conflict namespace with materialized current winners so
	// same-version conflict checks stay meaningful after a restart.
	for _, f := range m.Files {
		if f.Kind != "C" {
			continue
		}
		entries, _, rerr := ReadSSTEntries(e.path(f.Name))
		if rerr != nil {
			log.Printf("tsstore: warning: cannot read current segment %s: %v", f.Name, rerr)
			continue
		}
		for _, en := range entries {
			e.conflict[CKey{Metric: en.MetricID, TS: en.TS, Ver: en.Version}] = en.Value
		}
	}

	// Replay WAL segments referenced by the manifest (post-checkpoint txns).
	for _, rel := range m.WALs {
		path := e.path(rel)
		good, torn, rerr := ForEachFrame(path, e.applyFrame)
		if rerr != nil {
			return nil, rerr
		}
		if torn {
			log.Printf("tsstore: torn WAL tail in %s truncated at byte %d", rel, good)
			if err := TruncateWAL(path, good); err != nil {
				return nil, err
			}
		}
	}

	// Open the active WAL for appends (the last listed segment).
	if len(m.WALs) == 0 {
		return nil, errors.New("manifest has no WAL segments")
	}
	active := m.WALs[len(m.WALs)-1]
	w, err := OpenWAL(e.path(active))
	if err != nil {
		return nil, err
	}
	e.wal = w

	log.Printf("tsstore: recovery complete seq=%d orders=%d conflict_keys=%d metrics=%d",
		e.lastSeq.Load(), len(e.orders), len(e.conflict), len(e.metricNames))
	return e, nil
}

// path resolves a manifest-relative path inside the data directory.
func (e *Engine) path(rel string) string {
	return filepath.Join(e.dataDir, filepath.FromSlash(rel))
}

func (e *Engine) currentManifest() *Manifest { return e.manifest.Load() }

// CurrentSeq returns the latest committed transaction sequence.
func (e *Engine) CurrentSeq() uint64 { return e.lastSeq.Load() }

// Close releases files.
func (e *Engine) Close() error {
	e.commitMu.Lock()
	defer e.commitMu.Unlock()
	if e.wal != nil {
		return e.wal.Close()
	}
	return nil
}

// reconcile removes temp files and segment/WAL files that are not referenced
// by the published manifest (leftovers of crashed compactions).
func (e *Engine) reconcile(m *Manifest) {
	referencedSeg := map[string]bool{}
	for _, f := range m.Files {
		referencedSeg[filepath.Base(f.Name)] = true
	}
	referencedWAL := map[string]bool{}
	for _, w := range m.WALs {
		referencedWAL[filepath.Base(w)] = true
	}
	// Temp directory is always disposable.
	if entries, err := os.ReadDir(filepath.Join(e.dataDir, "tmp")); err == nil {
		for _, en := range entries {
			_ = os.RemoveAll(filepath.Join(e.dataDir, "tmp", en.Name()))
		}
	}
	// Orphan segments.
	if entries, err := os.ReadDir(filepath.Join(e.dataDir, "seg")); err == nil {
		for _, en := range entries {
			if en.IsDir() {
				continue
			}
			if !referencedSeg[en.Name()] {
				_ = os.Remove(filepath.Join(e.dataDir, "seg", en.Name()))
				log.Printf("tsstore: removed orphan segment seg/%s", en.Name())
			}
		}
	}
	// Orphan WAL segments.
	if entries, err := os.ReadDir(filepath.Join(e.dataDir, "wal")); err == nil {
		for _, en := range entries {
			if en.IsDir() {
				continue
			}
			if !referencedWAL[en.Name()] {
				_ = os.Remove(filepath.Join(e.dataDir, "wal", en.Name()))
				log.Printf("tsstore: removed orphan WAL wal/%s", en.Name())
			}
		}
	}
	// Staging files at data root.
	_ = os.Remove(e.manifestPath + ".tmp")
	_ = os.Remove(filepath.Join(e.dataDir, "orders.bin.tmp"))
}

// registerMetricLocked assigns (or returns) the stable numeric id of a
// metric name. Callers must hold commitMu; metricMu guards the maps for
// lock-free-ish reads.
func (e *Engine) registerMetric(name string) uint32 {
	e.metricMu.Lock()
	defer e.metricMu.Unlock()
	if id, ok := e.metricIDs[name]; ok {
		return id
	}
	id := e.nextMetric
	e.nextMetric++
	e.metricIDs[name] = id
	e.metricNames[id] = name
	return id
}

func (e *Engine) metricID(name string) (uint32, bool) {
	e.metricMu.RLock()
	defer e.metricMu.RUnlock()
	id, ok := e.metricIDs[name]
	return id, ok
}

func (e *Engine) metricName(id uint32) (string, bool) {
	e.metricMu.RLock()
	defer e.metricMu.RUnlock()
	n, ok := e.metricNames[id]
	return n, ok
}

func (e *Engine) metricsCopy() map[uint32]string {
	e.metricMu.RLock()
	defer e.metricMu.RUnlock()
	out := make(map[uint32]string, len(e.metricNames))
	for k, v := range e.metricNames {
		out[k] = v
	}
	return out
}

// applyFrame folds one recovered WAL frame into the in-memory indexes.
func (e *Engine) applyFrame(f *Frame) error {
	if f.Seq > e.lastSeq.Load() {
		e.lastSeq.Store(f.Seq)
	}
	op := "write"
	n := len(f.Points)
	if f.Kind == KindErase {
		op = "erase"
		n = len(f.Ranges)
	}
	e.orders[f.OrderID] = OrderRec{Seq: f.Seq, FP: f.FP, Op: op, Items: n}
	if f.Kind == KindWrite {
		for _, p := range f.Points {
			id := e.registerMetric(p.Metric)
			e.conflict[CKey{Metric: id, TS: p.TS, Ver: p.Version}] = p.Value
		}
	} else {
		for _, r := range f.Ranges {
			id := e.registerMetric(r.Metric)
			for k := range e.conflict {
				if k.Metric == id && k.TS >= r.Start && k.TS <= r.End {
					delete(e.conflict, k)
				}
			}
		}
	}
	return nil
}

// CommitResult is returned for a committed (or idempotently replayed) order.
type CommitResult struct {
	OrderID     string `json:"order_id"`
	Seq         uint64 `json:"seq"`
	Op          string `json:"op"`
	Items       int    `json:"items"`
	Committed   bool   `json:"committed"`
	Idempotent  bool   `json:"idempotent"`
}

// Commit atomically validates, durably records and applies one order.
// Returns *APIError with 409 on idempotency/version conflicts.
func (e *Engine) Commit(t *Txn) (*CommitResult, error) {
	e.commitMu.Lock()
	defer e.commitMu.Unlock()

	// 1) Order-level idempotency / parameter conflict.
	if rec, ok := e.orders[t.OrderID]; ok {
		if rec.FP == t.Fingerprint {
			return &CommitResult{
				OrderID: t.OrderID, Seq: rec.Seq, Op: rec.Op, Items: rec.Items,
				Committed: true, Idempotent: true,
			}, nil
		}
		return nil, NewAPIError(409, "order_parameter_conflict",
			"order_id %q was already committed with different parameters", t.OrderID)
	}

	// 2) Content conflict: same (metric, ts, version) with a different value.
	if t.Kind == KindWrite {
		for i := range t.Points {
			p := &t.Points[i]
			id := e.registerMetric(p.Metric)
			p.MetricID = id
			key := CKey{Metric: id, TS: p.TS, Ver: p.Version}
			if old, ok := e.conflict[key]; ok && old != p.Value {
				return nil, NewAPIError(409, "version_value_conflict",
					"metric %q ts=%d version=%d already has value %d; refusing value %d",
					p.Metric, p.TS, p.Version, old, p.Value)
			}
		}
	} else {
		for i := range t.Ranges {
			e.registerMetric(t.Ranges[i].Metric)
		}
	}

	// 3) Assign the increasing sequence and append the single atomic frame.
	seq := e.lastSeq.Load() + 1
	if err := e.wal.Append(t, seq); err != nil {
		log.Printf("tsstore: WAL append failed for order %s: %v", t.OrderID, err)
		return nil, NewAPIError(500, "wal_write_failed", "durability write failed: %v", err)
	}

	// 4) Publish in-memory state only after the frame is fsynced.
	e.lastSeq.Store(seq)
	op := "write"
	n := len(t.Points)
	if t.Kind == KindErase {
		op = "erase"
		n = len(t.Ranges)
	}
	e.orders[t.OrderID] = OrderRec{Seq: seq, FP: t.Fingerprint, Op: op, Items: n}
	if t.Kind == KindWrite {
		for _, p := range t.Points {
			e.conflict[CKey{Metric: p.MetricID, TS: p.TS, Ver: p.Version}] = p.Value
		}
	} else {
		for _, r := range t.Ranges {
			id, _ := e.metricID(r.Metric)
			for k := range e.conflict {
				if k.Metric == id && k.TS >= r.Start && k.TS <= r.End {
					delete(e.conflict, k)
				}
			}
		}
	}
	return &CommitResult{
		OrderID: t.OrderID, Seq: seq, Op: op, Items: n,
		Committed: true, Idempotent: false,
	}, nil
}

// OpenSnapshot creates a consistent read pin at the current sequence.
func (e *Engine) OpenSnapshot() (*SnapInfo, error) {
	e.commitMu.Lock()
	defer e.commitMu.Unlock()
	m := e.currentManifest()
	id := m.NextSnapID
	snap := SnapInfo{
		ID:        id,
		Seq:       e.lastSeq.Load(),
		Status:    "open",
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	nm := cloneManifest(m)
	nm.NextSnapID = id + 1
	nm.Metrics = e.metricsCopy()
	nm.Snapshots = append(nm.Snapshots, snap)
	if err := WriteManifest(e.manifestPath, nm); err != nil {
		return nil, NewAPIError(500, "manifest_write_failed", "%v", err)
	}
	e.manifest.Store(nm)
	log.Printf("tsstore: snapshot %d opened at seq %d", id, snap.Seq)
	return &snap, nil
}

// CloseSnapshot marks a snapshot closed. Unknown ids return ErrNotFound.
func (e *Engine) CloseSnapshot(id uint64) (*SnapInfo, error) {
	e.commitMu.Lock()
	defer e.commitMu.Unlock()
	m := e.currentManifest()
	idx := -1
	for i := range m.Snapshots {
		if m.Snapshots[i].ID == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, ErrNotFound
	}
	snap := m.Snapshots[idx]
	if snap.Status != "closed" {
		snap.Status = "closed"
		snap.ClosedAt = time.Now().UTC().Format(time.RFC3339Nano)
		nm := cloneManifest(m)
		nm.Snapshots[idx] = snap
		nm.Metrics = e.metricsCopy()
		if err := WriteManifest(e.manifestPath, nm); err != nil {
			return nil, NewAPIError(500, "manifest_write_failed", "%v", err)
		}
		e.manifest.Store(nm)
		log.Printf("tsstore: snapshot %d closed (pin seq %d)", id, snap.Seq)
	}
	return &snap, nil
}

// GetSnapshot returns the registry record for an id.
func (e *Engine) GetSnapshot(id uint64) (*SnapInfo, error) {
	m := e.currentManifest()
	for i := range m.Snapshots {
		if m.Snapshots[i].ID == id {
			s := m.Snapshots[i]
			return &s, nil
		}
	}
	return nil, ErrNotFound
}

// ListSnapshots returns all snapshot records.
func (e *Engine) ListSnapshots() []SnapInfo {
	m := e.currentManifest()
	out := make([]SnapInfo, len(m.Snapshots))
	copy(out, m.Snapshots)
	return out
}

func cloneManifest(m *Manifest) *Manifest {
	nm := *m
	nm.Files = append([]SSTFile(nil), m.Files...)
	nm.WALs = append([]string(nil), m.WALs...)
	nm.Snapshots = append([]SnapInfo(nil), m.Snapshots...)
	nm.Metrics = make(map[uint32]string, len(m.Metrics))
	for k, v := range m.Metrics {
		nm.Metrics[k] = v
	}
	return &nm
}

// Stats is the observable volume / resource snapshot.
type Stats struct {
	OK              bool             `json:"ok"`
	Service         string           `json:"service"`
	Version         string           `json:"version"`
	Seq             uint64           `json:"seq"`
	Gen             uint64           `json:"gen"`
	Orders          int              `json:"orders"`
	SnapshotsOpen   int              `json:"snapshots_open"`
	SnapshotsTotal  int              `json:"snapshots_total"`
	Metrics         int              `json:"metrics"`
	PointsLive      uint64           `json:"points_live"`
	VolumeBytes      int64            `json:"volume_bytes"`
	WalBytes        int64            `json:"wal_bytes"`
	SegBytes        int64            `json:"seg_bytes"`
	ManifestBytes   int64            `json:"manifest_bytes"`
	OrdersBytes     int64            `json:"orders_bytes"`
	TmpBytes        int64            `json:"tmp_bytes"`
	MemoryRSSBytes  uint64           `json:"memory_rss_bytes"`
	MemorySysBytes  uint64           `json:"memory_sys_bytes"`
	Goroutines      int              `json:"goroutines"`
	Limits          map[string]int64 `json:"limits"`
	DataDir         string           `json:"data_dir"`
	UptimeSeconds   float64          `json:"uptime_seconds"`
}

// Stats collects sequence, volume accounting and resident memory.
func (e *Engine) Stats() *Stats {
	m := e.currentManifest()
	st := &Stats{
		OK:            true,
		Service:       "tsstore",
		Version:       Version,
		Seq:           e.lastSeq.Load(),
		Gen:           m.Gen,
		Orders:        len(e.orders),
		Metrics:       len(e.metricNames),
		Limits: map[string]int64{
			"snapshot_open_compact_bytes":   OpenCompactLimit,
			"snapshot_closed_compact_bytes": ClosedCompactLimit,
			"resident_bytes":                ResidentLimit,
		},
		DataDir:       e.dataDir,
		UptimeSeconds: time.Since(e.createdAt).Seconds(),
		Goroutines:    runtime.NumGoroutine(),
	}
	for _, s := range m.Snapshots {
		st.SnapshotsTotal++
		if s.Status == "open" {
			st.SnapshotsOpen++
		}
	}
	for _, f := range m.Files {
		if f.Kind == "C" {
			st.PointsLive = f.Count
		}
	}
	// Physical accounting over the data directory.
	_ = filepath.WalkDir(e.dataDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		size := info.Size()
		rel, _ := filepath.Rel(e.dataDir, p)
		top := rel
		if idx := indexSep(rel); idx >= 0 {
			top = rel[:idx]
		}
		st.VolumeBytes += size
		switch top {
		case "wal":
			st.WalBytes += size
		case "seg":
			st.SegBytes += size
		case "tmp":
			st.TmpBytes += size
		default:
			switch filepath.Base(p) {
			case "manifest.json":
				st.ManifestBytes += size
			case "orders.bin":
				st.OrdersBytes += size
			}
		}
		return nil
	})
	st.MemoryRSSBytes = readRSSBytes()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	st.MemorySysBytes = ms.Sys
	return st
}

func indexSep(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '/' || s[i] == '\\' {
			return i
		}
	}
	return -1
}

// readRSSBytes reads VmRSS from /proc/self/status on Linux.
func readRSSBytes() uint64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	s := string(b)
	for _, line := range splitLines(s) {
		if len(line) > 6 && line[:6] == "VmRSS:" {
			fields := splitFields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}
	return 0
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func splitFields(s string) []string {
	var out []string
	cur := ""
	in := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ' ' || c == '\t' {
			if in {
				out = append(out, cur)
				cur = ""
				in = false
			}
		} else {
			cur += string(c)
			in = true
		}
	}
	if in {
		out = append(out, cur)
	}
	return out
}
