package tsstore

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// SST is a fixed-width, sorted materialized view of winning points.
//
//	File header:
//	  magic   [4]byte = "TSS1"
//	  kind    u8      ('C' current, 'S' snapshot)
//	  reserved u8 = 0
//	  snapID  u64     (0 for current)
//	  pubSeq  u64     (commit seq the view was materialized at / pinned at)
//	  count   u64
//	Records (count * 28 bytes, sorted by MetricID then TS):
//	  metricID u32, ts i64, version i64, value i64
const (
	sstMagic0 = 'T'
	sstMagic1 = 'S'
	sstMagic2 = 'S'
	sstMagic3 = '1'

	SSTKindCurrent  byte = 'C'
	SSTKindSnapshot byte = 'S'

	entrySize = 28
	headerSize = 4 + 1 + 1 + 8 + 8 + 8 // 30
)

// Entry is one materialized winning point.
type Entry struct {
	MetricID uint32
	TS       int64
	Version  int64
	Value    int64
}

func (e Entry) key() [12]byte {
	var b [12]byte
	binary.BigEndian.PutUint32(b[0:4], e.MetricID)
	binary.BigEndian.PutUint64(b[4:12], uint64(e.TS))
	return b
}

// SortEntries sorts entries by (MetricID, TS).
func SortEntries(es []Entry) {
	sort.Slice(es, func(i, j int) bool {
		if es[i].MetricID != es[j].MetricID {
			return es[i].MetricID < es[j].MetricID
		}
		return es[i].TS < es[j].TS
	})
}

// WriteSST atomically writes a segment via a temp file + rename and fsyncs
// the containing directory.
func WriteSST(dir, name string, kind byte, snapID, pubSeq uint64, entries []Entry) (int64, error) {
	SortEntries(entries)
	tmp := filepath.Join(dir, "tmp", name+".tmp")
	if err := os.MkdirAll(filepath.Join(dir, "tmp"), 0o755); err != nil {
		return 0, err
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	buf := make([]byte, 0, headerSize+entrySize*len(entries))
	buf = append(buf, sstMagic0, sstMagic1, sstMagic2, sstMagic3)
	buf = append(buf, kind, 0)
	var u8 [8]byte
	binary.BigEndian.PutUint64(u8[:], snapID)
	buf = append(buf, u8[:]...)
	binary.BigEndian.PutUint64(u8[:], pubSeq)
	buf = append(buf, u8[:]...)
	binary.BigEndian.PutUint64(u8[:], uint64(len(entries)))
	buf = append(buf, u8[:]...)
	for _, e := range entries {
		var u4 [4]byte
		binary.BigEndian.PutUint32(u4[:], e.MetricID)
		buf = append(buf, u4[:]...)
		binary.BigEndian.PutUint64(u8[:], uint64(e.TS))
		buf = append(buf, u8[:]...)
		binary.BigEndian.PutUint64(u8[:], uint64(e.Version))
		buf = append(buf, u8[:]...)
		binary.BigEndian.PutUint64(u8[:], uint64(e.Value))
		buf = append(buf, u8[:]...)
	}
	if _, err := f.Write(buf); err != nil {
		f.Close()
		return 0, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return 0, err
	}
	fi, _ := f.Stat()
	size := fi.Size()
	if err := f.Close(); err != nil {
		return 0, err
	}
	final := filepath.Join(dir, "seg", name)
	if err := os.MkdirAll(filepath.Join(dir, "seg"), 0o755); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, final); err != nil {
		return 0, err
	}
	SyncDir(filepath.Join(dir, "seg"))
	return size, nil
}

// SSTHeader describes a segment file.
type SSTHeader struct {
	Kind    byte
	SnapID  uint64
	PubSeq  uint64
	Count   uint64
}

// ReadSSTHeader reads and validates the segment header.
func ReadSSTHeader(path string) (SSTHeader, error) {
	f, err := os.Open(path)
	if err != nil {
		return SSTHeader{}, err
	}
	defer f.Close()
	hdr := make([]byte, headerSize)
	if _, err := readFull(f, hdr); err != nil {
		return SSTHeader{}, err
	}
	if hdr[0] != sstMagic0 || hdr[1] != sstMagic1 || hdr[2] != sstMagic2 || hdr[3] != sstMagic3 {
		return SSTHeader{}, fmt.Errorf("bad SST magic in %s", path)
	}
	return SSTHeader{
		Kind:   hdr[4],
		SnapID: binary.BigEndian.Uint64(hdr[6:14]),
		PubSeq: binary.BigEndian.Uint64(hdr[14:22]),
		Count:  binary.BigEndian.Uint64(hdr[22:30]),
	}, nil
}

func readFull(f *os.File, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := f.Read(b[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// ScanSST invokes emit for every record whose metric id equals metricID and
// whose timestamp lies in [start, end]. The file is scanned sequentially
// (segments are compact and sorted).
func ScanSST(path string, metricID uint32, start, end int64, emit func(Entry) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	hdr := make([]byte, headerSize)
	if _, err := readFull(f, hdr); err != nil {
		return err
	}
	count := binary.BigEndian.Uint64(hdr[22:30])
	rec := make([]byte, entrySize)
	for i := uint64(0); i < count; i++ {
		if _, err := readFull(f, rec); err != nil {
			return err
		}
		mid := binary.BigEndian.Uint32(rec[0:4])
		ts := int64(binary.BigEndian.Uint64(rec[4:12]))
		if mid == metricID && ts >= start && ts <= end {
			e := Entry{
				MetricID: mid,
				TS:       ts,
				Version:  int64(binary.BigEndian.Uint64(rec[12:20])),
				Value:    int64(binary.BigEndian.Uint64(rec[20:28])),
			}
			if err := emit(e); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReadSSTEntries reads all entries of a segment.
func ReadSSTEntries(path string) ([]Entry, SSTHeader, error) {
	h, err := ReadSSTHeader(path)
	if err != nil {
		return nil, SSTHeader{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, h, err
	}
	defer f.Close()
	if _, err := f.Seek(headerSize, io.SeekStart); err != nil {
		return nil, h, err
	}
	es := make([]Entry, 0, h.Count)
	rec := make([]byte, entrySize)
	for i := uint64(0); i < h.Count; i++ {
		if _, err := readFull(f, rec); err != nil {
			return nil, h, err
		}
		es = append(es, Entry{
			MetricID: binary.BigEndian.Uint32(rec[0:4]),
			TS:       int64(binary.BigEndian.Uint64(rec[4:12])),
			Version:  int64(binary.BigEndian.Uint64(rec[12:20])),
			Value:    int64(binary.BigEndian.Uint64(rec[20:28])),
		})
	}
	return es, h, nil
}

// SyncDir fsyncs a directory so renames/creates are durable.
func SyncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// WriteOrdersSnapshot atomically persists the order idempotency registry.
//
//	"TSO1" magic, u32 count, then per order:
//	u16 orderID len + bytes, u64 seq, 32-byte fingerprint, u8 op len + op
func WriteOrdersSnapshot(path string, orders map[string]OrderRec) error {
	var b []byte
	b = append(b, 'T', 'S', 'O', '1')
	var u4 [4]byte
	binary.BigEndian.PutUint32(u4[:], uint32(len(orders)))
	b = append(b, u4[:]...)
	for id, rec := range orders {
		var u2 [2]byte
		binary.BigEndian.PutUint16(u2[:], uint16(len(id)))
		b = append(b, u2[:]...)
		b = append(b, id...)
		var u8 [8]byte
		binary.BigEndian.PutUint64(u8[:], rec.Seq)
		b = append(b, u8[:]...)
		b = append(b, rec.FP[:]...)
		b = append(b, byte(len(rec.Op)))
		b = append(b, rec.Op...)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	SyncDir(filepath.Dir(path))
	return nil
}

// ReadOrdersSnapshot loads an order registry snapshot. Missing file returns
// an empty map.
func ReadOrdersSnapshot(path string) (map[string]OrderRec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]OrderRec{}, nil
		}
		return nil, err
	}
	if len(data) < 8 || string(data[:4]) != "TSO1" {
		return nil, fmt.Errorf("bad orders snapshot magic")
	}
	pos := 4
	n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
	pos += 4
	out := make(map[string]OrderRec, n)
	for i := 0; i < n; i++ {
		if pos+2 > len(data) {
			return nil, fmt.Errorf("truncated orders snapshot")
		}
		l := int(binary.BigEndian.Uint16(data[pos : pos+2]))
		pos += 2
		if pos+l+8+32+1 > len(data) {
			return nil, fmt.Errorf("truncated order record")
		}
		id := string(data[pos : pos+l])
		pos += l
		seq := binary.BigEndian.Uint64(data[pos : pos+8])
		pos += 8
		var fp [32]byte
		copy(fp[:], data[pos:pos+32])
		pos += 32
		opl := int(data[pos])
		pos++
		op := string(data[pos : pos+opl])
		pos += opl
		out[id] = OrderRec{Seq: seq, FP: fp, Op: op, Items: 0}
	}
	return out, nil
}

// Manifest is the atomic, source-of-truth index of store generations.
type Manifest struct {
	Version    int               `json:"version"`
	Gen        uint64            `json:"gen"`
	Seq        uint64            `json:"seq"`
	NextSnapID uint64            `json:"next_snap_id"`
	Metrics    map[uint32]string `json:"metrics"`
	Files      []SSTFile         `json:"files"`
	WALs       []string          `json:"wals"`
	OrdersFile string            `json:"orders_file"`
	Snapshots  []SnapInfo        `json:"snapshots"`
}

// SSTFile describes a segment referenced by the manifest.
type SSTFile struct {
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	SnapID  uint64 `json:"snap_id,omitempty"`
	PubSeq  uint64 `json:"pub_seq"`
	Count   uint64 `json:"count"`
	Bytes   int64  `json:"bytes"`
}

// SnapInfo is the persisted snapshot registry entry.
type SnapInfo struct {
	ID        uint64 `json:"id"`
	Seq       uint64 `json:"seq"`
	Status    string `json:"status"` // open | closed
	CreatedAt string `json:"created_at"`
	ClosedAt  string `json:"closed_at,omitempty"`
	SST       string `json:"sst,omitempty"`
}

// WriteManifest atomically persists the manifest.
func WriteManifest(path string, m *Manifest) error {
	if m.Metrics == nil {
		m.Metrics = map[uint32]string{}
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	SyncDir(filepath.Dir(path))
	return nil
}

// ReadManifest loads the manifest.
func ReadManifest(path string) (*Manifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	m := &Manifest{}
	if err := json.Unmarshal(b, m); err != nil {
		return nil, err
	}
	if m.Metrics == nil {
		m.Metrics = map[uint32]string{}
	}
	return m, nil
}
