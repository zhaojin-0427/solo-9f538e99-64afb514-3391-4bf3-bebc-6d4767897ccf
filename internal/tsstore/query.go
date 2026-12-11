package tsstore

import (
	"encoding/json"
	"errors"
	"math/big"
	"sort"
)

// Version is the service version reported by the API and images.
const Version = "1.0.0"

// ErrSnapshotReclaimed is returned when a closed snapshot's materialized
// view has been removed by compaction to reclaim disk.
var ErrSnapshotReclaimed = errors.New("snapshot view has been reclaimed by compaction")

type qCandidate struct {
	seq uint64
	ver int64
	val int64
}

type qErase struct {
	seq        uint64
	start, end int64
}

type tsState struct {
	cands  []qCandidate
	erases []qErase
}

func findCurFile(m *Manifest) *SSTFile {
	for i := range m.Files {
		if m.Files[i].Kind == "C" {
			return &m.Files[i]
		}
	}
	return nil
}

func findSnapInfo(m *Manifest, id uint64) *SnapInfo {
	for i := range m.Snapshots {
		if m.Snapshots[i].ID == id {
			return &m.Snapshots[i]
		}
	}
	return nil
}

func findFileByName(m *Manifest, name string) *SSTFile {
	for i := range m.Files {
		if m.Files[i].Name == name {
			return &m.Files[i]
		}
	}
	return nil
}

// resolveMetricID maps a metric name to its stable id using the live
// registry first and the published manifest dictionary as a fallback.
func (e *Engine) resolveMetricID(m *Manifest, name string) (uint32, bool) {
	if id, ok := e.metricID(name); ok {
		return id, true
	}
	for id, n := range m.Metrics {
		if n == name {
			return id, true
		}
	}
	return 0, false
}

// QueryRange returns the visible points for one metric over the closed
// interval [start,end], ascending by timestamp, at the current view or at a
// named snapshot pin. The returned result is a stable consistent view even
// while concurrent writes, erases and compaction run.
func (e *Engine) QueryRange(metric string, start, end int64, snapID uint64) ([]PointOut, uint64, error) {
	m := e.currentManifest()
	mid, known := e.resolveMetricID(m, metric)
	if !known {
		// A metric that never existed has an empty view at every seq.
		return []PointOut{}, e.lastSeq.Load(), nil
	}

	var viewSeq uint64
	var base []Entry
	var baseSeq uint64
	var walUpTo uint64

	if snapID == 0 {
		viewSeq = e.lastSeq.Load()
		walUpTo = viewSeq
		if cf := findCurFile(m); cf != nil {
			es, h, err := ReadSSTEntries(e.path(cf.Name))
			if err != nil {
				return nil, 0, err
			}
			base = es
			baseSeq = h.PubSeq
		}
	} else {
		snap := findSnapInfo(m, snapID)
		if snap == nil {
			return nil, 0, ErrNotFound
		}
		viewSeq = snap.Seq
		walUpTo = snap.Seq
		if snap.Status == "closed" && snap.SST == "" {
			return nil, 0, ErrSnapshotReclaimed
		}
		usedSnap := false
		if snap.SST != "" {
			if sf := findFileByName(m, snap.SST); sf != nil {
				es, h, err := ReadSSTEntries(e.path(sf.Name))
				if err != nil {
					return nil, 0, err
				}
				base = es
				baseSeq = h.PubSeq
				usedSnap = true
			}
		}
		if !usedSnap {
			// Snapshot opened after the last compaction: build its view from
			// the current materialization plus WAL frames up to its pin.
			if cf := findCurFile(m); cf != nil {
				es, h, err := ReadSSTEntries(e.path(cf.Name))
				if err != nil {
					return nil, 0, err
				}
				base = es
				baseSeq = h.PubSeq
			}
		}
	}

	states := map[int64]*tsState{}
	addCandidate := func(ts int64, c qCandidate) {
		st := states[ts]
		if st == nil {
			st = &tsState{}
			states[ts] = st
		}
		st.cands = append(st.cands, c)
	}

	// Materialized base entries are winning records at baseSeq.
	for _, en := range base {
		if en.MetricID != mid || en.TS < start || en.TS > end {
			continue
		}
		addCandidate(en.TS, qCandidate{seq: baseSeq, ver: en.Version, val: en.Value})
	}

	// Replay WAL frames in the published segments up to the view sequence.
	var erases []qErase
	for _, rel := range m.WALs {
		_, _, ferr := ForEachFrame(e.path(rel), func(f *Frame) error {
			if f.Seq > walUpTo {
				return nil
			}
			if f.Kind == KindWrite {
				for i := range f.Points {
					p := &f.Points[i]
					if p.Metric != metric || p.TS < start || p.TS > end {
						continue
					}
					addCandidate(p.TS, qCandidate{seq: f.Seq, ver: p.Version, val: p.Value})
				}
			} else {
				for i := range f.Ranges {
					r := &f.Ranges[i]
					if r.Metric != metric || r.End < start || r.Start > end {
						continue
					}
					erases = append(erases, qErase{seq: f.Seq, start: r.Start, end: r.End})
				}
			}
			return nil
		})
		if ferr != nil {
			return nil, 0, ferr
		}
	}

	out := make([]PointOut, 0, len(states))
	for ts, st := range states {
		var best *qCandidate
		for i := range st.cands {
			c := &st.cands[i]
			hidden := false
			for _, er := range erases {
				if ts >= er.start && ts <= er.end && er.seq > c.seq {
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
			out = append(out, PointOut{Metric: metric, TS: ts, Version: best.ver, Value: best.val})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TS < out[j].TS })
	return out, viewSeq, nil
}

// Aggregate computes aligned fixed-step buckets over the same consistent
// view as QueryRange. Only non-empty buckets are returned, ascending.
func (e *Engine) Aggregate(metric string, start, end, step int64, snapID uint64) ([]BucketOut, uint64, error) {
	if step <= 0 {
		return nil, 0, NewAPIError(422, "invalid_step", "bucket step must be a positive integer")
	}
	pts, viewSeq, err := e.QueryRange(metric, start, end, snapID)
	if err != nil {
		return nil, 0, err
	}
	counts := map[int64]int64{}
	mins := map[int64]int64{}
	maxs := map[int64]int64{}
	sums := map[int64]*big.Int{}
	for _, p := range pts {
		b := (p.TS / step) * step // timestamps are non-negative
		counts[b]++
		if c, ok := mins[b]; !ok || p.Value < c {
			mins[b] = p.Value
		}
		if c, ok := maxs[b]; !ok || p.Value > c {
			maxs[b] = p.Value
		}
		s, ok := sums[b]
		if !ok {
			s = new(big.Int)
			sums[b] = s
		}
		s.Add(s, big.NewInt(p.Value))
	}
	keys := make([]int64, 0, len(counts))
	for b := range counts {
		keys = append(keys, b)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	out := make([]BucketOut, 0, len(keys))
	for _, b := range keys {
		out = append(out, BucketOut{
			Bucket: b,
			Count:  counts[b],
			Min:    mins[b],
			Max:    maxs[b],
			Sum:    json.RawMessage(sums[b].String()),
		})
	}
	return out, viewSeq, nil
}
