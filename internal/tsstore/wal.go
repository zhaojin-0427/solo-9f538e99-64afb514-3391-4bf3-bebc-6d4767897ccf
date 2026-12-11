package tsstore

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

// WAL frame layout (all integers big-endian):
//
//	magic      [4]byte = "TSW1"
//	payloadLen uint32
//	payload    []byte
//	crc        uint32  (CRC-32 IEEE of payload)
//
// Payload layout:
//
//	kind    u8
//	seq     u64
//	orderID u16 length + bytes
//	if write: u32 n + n * (u16 metricLen + metric bytes, i64 ts, i64 ver, i64 val)
//	if erase: u32 n + n * (u16 metricLen + metric bytes, i64 start, i64 end)
const (
	walMagic0 = 'T'
	walMagic1 = 'S'
	walMagic2 = 'W'
	walMagic3 = '1'
)

var walMagic = [4]byte{walMagic0, walMagic1, walMagic2, walMagic3}

// Frame is a decoded WAL record.
type Frame struct {
	Kind    byte
	Seq     uint64
	OrderID string
	FP      [32]byte
	Points  []Point
	Ranges  []Range
	// EndOffset is the file offset just after the complete frame.
	EndOffset int64
}

type walEncoder struct {
	b []byte
}

func (w *walEncoder) u8(v byte)     { w.b = append(w.b, v) }
func (w *walEncoder) u16(v uint16) { w.b = append(w.b, byte(v>>8), byte(v)) }
func (w *walEncoder) u32(v uint32) {
	w.b = append(w.b, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}
func (w *walEncoder) u64(v uint64) {
	w.b = append(w.b, byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}
func (w *walEncoder) i64(v int64) { w.u64(uint64(v)) }
func (w *walEncoder) str(s string) {
	w.u16(uint16(len(s)))
	w.b = append(w.b, s...)
}

// EncodeFrame serializes a transaction into a complete WAL frame.
func EncodeFrame(t *Txn, seq uint64) []byte {
	p := &walEncoder{}
	p.u8(t.Kind)
	p.u64(seq)
	p.str(t.OrderID)
	p.b = append(p.b, t.Fingerprint[:]...)
	if t.Kind == KindWrite {
		p.u32(uint32(len(t.Points)))
		for _, pt := range t.Points {
			p.str(pt.Metric)
			p.i64(pt.TS)
			p.i64(pt.Version)
			p.i64(pt.Value)
		}
	} else {
		p.u32(uint32(len(t.Ranges)))
		for _, r := range t.Ranges {
			p.str(r.Metric)
			p.i64(r.Start)
			p.i64(r.End)
		}
	}
	payload := p.b
	out := make([]byte, 0, 12+len(payload)+4)
	out = append(out, walMagic[:]...)
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(payload)))
	out = append(out, lb[:]...)
	out = append(out, payload...)
	var cb [4]byte
	binary.BigEndian.PutUint32(cb[:], crc32.ChecksumIEEE(payload))
	out = append(out, cb[:]...)
	return out
}

type walDecoder struct {
	b   []byte
	pos int
	err error
}

func (d *walDecoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if d.pos+n > len(d.b) {
		d.err = io.ErrUnexpectedEOF
		return nil
	}
	v := d.b[d.pos : d.pos+n]
	d.pos += n
	return v
}
func (d *walDecoder) u8() byte {
	v := d.take(1)
	if v == nil {
		return 0
	}
	return v[0]
}
func (d *walDecoder) u16() uint16 {
	v := d.take(2)
	if v == nil {
		return 0
	}
	return binary.BigEndian.Uint16(v)
}
func (d *walDecoder) u32() uint32 {
	v := d.take(4)
	if v == nil {
		return 0
	}
	return binary.BigEndian.Uint32(v)
}
func (d *walDecoder) u64() uint64 {
	v := d.take(8)
	if v == nil {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}
func (d *walDecoder) i64() int64 { return int64(d.u64()) }
func (d *walDecoder) str() string {
	n := int(d.u16())
	v := d.take(n)
	if v == nil {
		return ""
	}
	return string(v)
}

// DecodePayload parses a WAL payload.
func DecodePayload(payload []byte) (*Frame, error) {
	d := &walDecoder{b: payload}
	f := &Frame{Kind: d.u8(), Seq: d.u64(), OrderID: d.str()}
	if fp := d.take(32); fp != nil {
		copy(f.FP[:], fp)
	}
	if d.err != nil {
		return nil, d.err
	}
	switch f.Kind {
	case KindWrite:
		n := int(d.u32())
		if d.err != nil || n < 0 || n > MaxBatchPoints+10 {
			return nil, io.ErrUnexpectedEOF
		}
		f.Points = make([]Point, 0, n)
		for i := 0; i < n; i++ {
			pt := Point{Metric: d.str(), TS: d.i64(), Version: d.i64(), Value: d.i64()}
			if d.err != nil {
				return nil, d.err
			}
			f.Points = append(f.Points, pt)
		}
	case KindErase:
		n := int(d.u32())
		if d.err != nil || n < 0 || n > MaxBatchPoints+10 {
			return nil, io.ErrUnexpectedEOF
		}
		f.Ranges = make([]Range, 0, n)
		for i := 0; i < n; i++ {
			r := Range{Metric: d.str(), Start: d.i64(), End: d.i64()}
			if d.err != nil {
				return nil, d.err
			}
			f.Ranges = append(f.Ranges, r)
		}
	default:
		return nil, fmt.Errorf("unknown WAL kind %d", f.Kind)
	}
	if d.err != nil {
		return nil, d.err
	}
	return f, nil
}

// WAL is an append-only framed log. All appends are serialized by the
// engine's commit lock; the struct itself is safe for one writer.
type WAL struct {
	path string
	f    *os.File
}

// OpenWAL opens (or creates) a WAL segment for appending.
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{path: path, f: f}, nil
}

// Path returns the segment path.
func (w *WAL) Path() string { return w.path }

// Append writes one frame and fsyncs it before the commit is visible.
func (w *WAL) Append(t *Txn, seq uint64) error {
	frame := EncodeFrame(t, seq)
	if _, err := w.f.Write(frame); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	return nil
}

// Close closes the underlying file.
func (w *WAL) Close() error {
	if w.f != nil {
		return w.f.Close()
	}
	return nil
}

// Sync fsyncs the underlying file.
func (w *WAL) Sync() error {
	if w.f != nil {
		return w.f.Sync()
	}
	return nil
}

// ScanWAL reads every complete, valid frame from path. A torn tail (short
// frame or CRC mismatch) stops the scan and reports goodBytes as the offset
// that can safely be retained.
func ScanWAL(path string) (frames []*Frame, goodBytes int64, torn bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	off := 0
	good := 0
	for off < len(data) {
		if len(data)-off < 8 {
			torn = true
			break
		}
		if string(data[off:off+4]) != string(walMagic[:]) {
			torn = true
			break
		}
		n := int(binary.BigEndian.Uint32(data[off+4 : off+8]))
		frameLen := 8 + n + 4 // magic+length header, payload, crc
		if n <= 0 || n > 256*1024*1024 || off+frameLen > len(data) {
			torn = true
			break
		}
		payload := data[off+8 : off+8+n]
		crcStored := binary.BigEndian.Uint32(data[off+8+n : off+8+n+4])
		if crc32.ChecksumIEEE(payload) != crcStored {
			torn = true
			break
		}
		fr, derr := DecodePayload(payload)
		if derr != nil {
			torn = true
			break
		}
		off += frameLen
		fr.EndOffset = int64(off)
		frames = append(frames, fr)
		good = off
	}
	goodBytes = int64(good)
	return frames, goodBytes, torn, nil
}

// ForEachFrame streams valid frames from a WAL segment, invoking fn for
// each complete frame in order. It returns the byte offset of the last good
// frame and whether a torn/invalid tail was encountered. The callback may
// stop iteration by returning an error (that error is returned directly).
func ForEachFrame(path string, fn func(*Frame) error) (goodBytes int64, torn bool, err error) {
	data, rerr := os.ReadFile(path)
	if rerr != nil {
		if os.IsNotExist(rerr) {
			return 0, false, nil
		}
		return 0, false, rerr
	}
	off := 0
	good := 0
	for off < len(data) {
		if len(data)-off < 8 {
			torn = true
			break
		}
		if string(data[off:off+4]) != string(walMagic[:]) {
			torn = true
			break
		}
		n := int(binary.BigEndian.Uint32(data[off+4 : off+8]))
		frameLen := 8 + n + 4
		if n <= 0 || n > 256*1024*1024 || off+frameLen > len(data) {
			torn = true
			break
		}
		payload := data[off+8 : off+8+n]
		crcStored := binary.BigEndian.Uint32(data[off+8+n : off+8+n+4])
		if crc32.ChecksumIEEE(payload) != crcStored {
			torn = true
			break
		}
		fr, derr := DecodePayload(payload)
		if derr != nil {
			torn = true
			break
		}
		off += frameLen
		fr.EndOffset = int64(off)
		good = off
		if fn != nil {
			if cerr := fn(fr); cerr != nil {
				return int64(good), torn, cerr
			}
		}
	}
	return int64(good), torn, nil
}

// TruncateWAL discards bytes after goodBytes (torn tail cleanup).
func TruncateWAL(path string, goodBytes int64) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if fi.Size() == goodBytes {
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(goodBytes); err != nil {
		return err
	}
	return f.Sync()
}
