package tsstore

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime/debug"
)

type mKey struct {
	mid uint32
	ts  int64
}

type mCand struct {
	seq        uint64
	ver, val   int64
}

type mErase struct {
	mid          uint32
	seq          uint64
	start, end   int64
}

// materialize computes the winning entries for ALL metrics at sequence
// upTo by merging a materialized base (winners at baseSeq) with WAL frames.
// Erase records hide earlier-sequence point candidates in their closed range.
func (e *Engine) materialize(base []Entry, baseSeq, upTo uint64, walRels []string) ([]Entry, error) {
	states := map[mKey][]mCand{}
	var erases []mErase
	for _, en := range base {
		k := mKey{mid: en.MetricID, ts: en.TS}
		states[k] = append(states[k], mCand{seq: baseSeq, ver: en.Version, val: en.Value})
	}
	for _, rel := range walRels {
		_, _, ferr := ForEachFrame(e.path(rel), func(f *Frame) error {
			if f.Seq > upTo {
				return nil
			}
			if f.Kind == KindWrite {
				for i := range f.Points {
					p := &f.Points[i]
					id := e.registerMetric(p.Metric)
					k := mKey{mid: id, ts: p.TS}
					states[k] = append(states[k], mCand{seq: f.Seq, ver: p.Version, val: p.Value})
				}
			} else {
				for i := range f.Ranges {
					r := &f.Ranges[i]
					id := e.registerMetric(r.Metric)
					erases = append(erases, mErase{mid: id, seq: f.Seq, start: r.Start, end: r.End})
				}
			}
			return nil
		})
		if ferr != nil {
			return nil, ferr
		}
	}
	out := make([]Entry, 0, len(states))
	for k, cands := range states {
		var best *mCand
		for i := range cands {
			c := &cands[i]
			hidden := false
			for _, er := range erases {
				if er.mid == k.mid && k.ts >= er.start && k.ts <= er.end && er.seq > c.seq {
					hidden = true
					break
				}
			}
			if hidden {
				continue
			}
			if best == nil || c.ver > best.ver || (c.ver == best.ver && c.seq > best.seq) {
				best = c
			}
		}
		if best != nil {
			out = append(out, Entry{MetricID: k.mid, TS: k.ts, Version: best.ver, Value: best.val})
		}
	}
	SortEntries(out)
	return out, nil
}

// Compact runs a full compaction under the commit lock. It publishes a new
// current segment plus one materialized segment per OPEN snapshot (so the
// 10 MiB open-snapshot budget retains both views), rewrites the order
// registry and rotates the WAL. The manifest rename is the atomic publish
// point; interrupted compactions leave only orphan files that recovery
// removes.
func (e *Engine) Compact() (*Stats, error) {
	e.commitMu.Lock()
	defer e.commitMu.Unlock()

	m := e.currentManifest()
	newGen := m.Gen + 1
	pubSeq := e.lastSeq.Load()

	// 1) Current view at pubSeq.
	var curBase []Entry
	var curBaseSeq uint64
	if cf := findCurFile(m); cf != nil {
		es, h, err := ReadSSTEntries(e.path(cf.Name))
		if err != nil {
			return nil, NewAPIError(500, "sst_read_failed", "%v", err)
		}
		curBase = es
		curBaseSeq = h.PubSeq
	}
	curEntries, err := e.materialize(curBase, curBaseSeq, pubSeq, m.WALs)
	if err != nil {
		return nil, NewAPIError(500, "compaction_merge_failed", "%v", err)
	}

	// 2) Snapshot views: carry existing materializations verbatim; otherwise
	//    compute the pinned view from the old current base + WAL up to pin.
	newSnaps := make([]SnapInfo, len(m.Snapshots))
	copy(newSnaps, m.Snapshots)
	newFiles := []SSTFile{}

	curName := fmt.Sprintf("cur-%06d.sst", newGen)
	curBytes, err := WriteSST(e.dataDir, curName, SSTKindCurrent, 0, pubSeq, curEntries)
	if err != nil {
		return nil, NewAPIError(500, "sst_write_failed", "%v", err)
	}
	newFiles = append(newFiles, SSTFile{
		Name: "seg/" + curName, Kind: "C", PubSeq: pubSeq,
		Count: uint64(len(curEntries)), Bytes: curBytes,
	})

	for i := range newSnaps {
		s := &newSnaps[i]
		if s.Status != "open" {
			s.SST = "" // closed snapshot data is reclaimed
			continue
		}
		var snapEntries []Entry
		carried := false
		if s.SST != "" {
			if sf := findFileByName(m, s.SST); sf != nil {
				es, _, rerr := ReadSSTEntries(e.path(sf.Name))
				if rerr == nil {
					snapEntries = es
					carried = true
				}
			}
		}
		if !carried {
			es, merr := e.materialize(curBase, curBaseSeq, s.Seq, m.WALs)
			if merr != nil {
				return nil, NewAPIError(500, "snapshot_compact_failed", "%v", merr)
			}
			snapEntries = es
		}
		name := fmt.Sprintf("snap-%06d-g%06d.sst", s.ID, newGen)
		b, werr := WriteSST(e.dataDir, name, SSTKindSnapshot, s.ID, s.Seq, snapEntries)
		if werr != nil {
			return nil, NewAPIError(500, "sst_write_failed", "%v", werr)
		}
		s.SST = "seg/" + name
		newFiles = append(newFiles, SSTFile{
			Name: "seg/" + name, Kind: "S", SnapID: s.ID, PubSeq: s.Seq,
			Count: uint64(len(snapEntries)), Bytes: b,
		})
	}

	// 3) Rewrite the order idempotency registry.
	if err := WriteOrdersSnapshot(e.path(m.OrdersFile), e.orders); err != nil {
		return nil, NewAPIError(500, "orders_snapshot_failed", "%v", err)
	}

	// 4) Create the next empty WAL segment.
	newWALRel := fmt.Sprintf("wal/wal-%06d.log", newGen)
	newWALPath := e.path(newWALRel)
	nw, err := OpenWAL(newWALPath)
	if err != nil {
		return nil, NewAPIError(500, "wal_rotate_failed", "%v", err)
	}
	if err := nw.Sync(); err != nil {
		nw.Close()
		return nil, NewAPIError(500, "wal_rotate_failed", "%v", err)
	}
	if err := nw.Close(); err != nil {
		return nil, NewAPIError(500, "wal_rotate_failed", "%v", err)
	}
	SyncDir(filepath.Join(e.dataDir, "wal"))

	// 5) Publish the new manifest atomically.
	nm := &Manifest{
		Version:    1,
		Gen:        newGen,
		Seq:        pubSeq,
		NextSnapID: m.NextSnapID,
		Metrics:    e.metricsCopy(),
		Files:      newFiles,
		WALs:       []string{newWALRel},
		OrdersFile: m.OrdersFile,
		Snapshots:  newSnaps,
	}
	if err := WriteManifest(e.manifestPath, nm); err != nil {
		return nil, NewAPIError(500, "manifest_write_failed", "%v", err)
	}
	e.manifest.Store(nm)

	// 6) Switch the active WAL writer to the new segment.
	if e.wal != nil {
		_ = e.wal.Close()
	}
	e.wal, err = OpenWAL(newWALPath)
	if err != nil {
		return nil, NewAPIError(500, "wal_reopen_failed", "%v", err)
	}

	// 7) Remove superseded segments and WAL segments. Unlinked open handles
	//    of in-flight readers remain valid until they close.
	for _, f := range m.Files {
		_ = os.Remove(e.path(f.Name))
	}
	for _, w := range m.WALs {
		_ = os.Remove(e.path(w))
	}
	SyncDir(e.dataDir)

	// Return scavenged memory to the OS so steady-state RSS stays small.
	debug.FreeOSMemory()

	log.Printf("tsstore: compaction gen=%d seq=%d cur=%d files=%d",
		newGen, pubSeq, len(curEntries), len(newFiles))
	return e.Stats(), nil
}
