// Package tsstore implements a durable, MVCC time-series measurement store
// with atomic per-order batch writes, closed-interval erasure, open/close
// snapshots, sorted streaming reads, aligned bucket aggregation and
// crash-safe compaction.
package tsstore

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
)

// Operation kinds.
const (
	KindWrite byte = 1
	KindErase byte = 2
)

// Limits enforced by the service. The resource ceilings from the task
// scenario are kept as constants so stats/self-tests can report them.
const (
	MaxMetricBytes   = 64
	MaxOrderIDBytes  = 256
	MaxBatchPoints   = 2_000_000
	MaxStep          = int64(1_000_000_000_000)
	OpenCompactLimit  = 10 * 1024 * 1024 // 10 MiB, snapshot open
	ClosedCompactLimit = 3 * 1024 * 1024  // 3 MiB, after snapshot closed
	ResidentLimit     = 64 * 1024 * 1024 // 64 MiB resident
)

// APIError carries an HTTP status and a machine-readable error code.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("tsstore: %s (%d): %s", e.Code, e.Status, e.Message)
}

// NewAPIError builds an APIError.
func NewAPIError(status int, code, format string, args ...any) *APIError {
	return &APIError{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

// ErrNotFound is used internally for missing snapshots.
var ErrNotFound = errors.New("not found")

// Point is one validated measurement point. MetricID is assigned by the
// engine when the transaction is committed (0 until then).
type Point struct {
	Metric   string
	MetricID uint32
	TS       int64 // non-negative milliseconds
	Version  int64 // positive
	Value    int64 // signed 64-bit
}

// Range is a closed [Start, End] millisecond interval on one metric.
type Range struct {
	Metric string
	Start  int64
	End    int64
}

// Txn is one validated, atomic order request.
type Txn struct {
	OrderID     string
	Kind        byte
	Points      []Point
	Ranges      []Range
	Fingerprint [32]byte
}

// Count returns the number of logical records in the transaction.
func (t *Txn) Count() int {
	if t.Kind == KindWrite {
		return len(t.Points)
	}
	return len(t.Ranges)
}

// ComputeFingerprint returns the canonical parameter fingerprint of the
// transaction. Two requests with the same order id and identical normalized
// parameters share a fingerprint; formatting/alias differences do not matter.
func (t *Txn) ComputeFingerprint() [32]byte {
	h := sha256.New()
	var buf [8]byte
	wstr := func(s string) {
		binary.BigEndian.PutUint16(buf[:2], uint16(len(s)))
		h.Write(buf[:2])
		h.Write([]byte(s))
	}
	wint := func(v int64) {
		binary.BigEndian.PutUint64(buf[:], uint64(v))
		h.Write(buf[:])
	}
	h.Write([]byte{ t.Kind })
	if t.Kind == KindWrite {
		binary.BigEndian.PutUint32(buf[:4], uint32(len(t.Points)))
		h.Write(buf[:4])
		for _, p := range t.Points {
			wstr(p.Metric)
			wint(p.TS)
			wint(p.Version)
			wint(p.Value)
		}
	} else {
		binary.BigEndian.PutUint32(buf[:4], uint32(len(t.Ranges)))
		h.Write(buf[:4])
		for _, r := range t.Ranges {
			wstr(r.Metric)
			wint(r.Start)
			wint(r.End)
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// CKey is the conflict namespace identity of a versioned point:
// (metric, timestamp, version).
type CKey struct {
	Metric uint32
	TS     int64
	Ver    int64
}

// OrderRec is the durable idempotency record for one order.
type OrderRec struct {
	Seq         uint64
	FP          [32]byte
	Op          string
	Items       int
}

// PointOut is the API representation of a visible point.
type PointOut struct {
	Metric  string `json:"metric"`
	TS      int64  `json:"ts"`
	Version int64  `json:"version"`
	Value   int64  `json:"value"`
}

// BucketOut is one non-empty aligned bucket aggregation.
type BucketOut struct {
	Bucket int64           `json:"bucket"`
	Count  int64           `json:"count"`
	Min    int64           `json:"min"`
	Max    int64           `json:"max"`
	Sum    json.RawMessage `json:"sum"`
}
