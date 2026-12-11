package tsstore

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Server wraps the HTTP API.
type Server struct {
	eng *Engine
}

// NewServer creates an API server bound to the engine.
func NewServer(eng *Engine) *Server { return &Server{eng: eng} }

var autoOrderCounter uint64

// Handler returns the root HTTP handler with recovery and CORS middleware.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.middleware(s.route))
}

func (s *Server) middleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Order-Id, X-Request-Id")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("tsstore: panic serving %s %s: %v", r.Method, r.URL.Path, rec)
				writeAPIError(rw, NewAPIError(500, "internal", "internal server error"))
			}
			if rw.status >= 400 {
				log.Printf("tsstore: %s %s -> %d (%s)", r.Method, r.URL.Path, rw.status, time.Since(start).Round(time.Millisecond))
			}
		}()
		next(rw, r)
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Flush delegates to the underlying connection so NDJSON responses are sent
// line-by-line instead of being buffered by the recorder wrapper.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// ---------------------------------------------------------------------------
// Routing tables (canonical /api/v1 plus common aliases)
// ---------------------------------------------------------------------------

var apiPrefixes = []string{"", "/api", "/api/v1", "/v1"}

func expandPaths(names ...string) map[string]bool {
	out := map[string]bool{}
	for _, pre := range apiPrefixes {
		for _, n := range names {
			out[pre+"/"+n] = true
		}
	}
	return out
}

var healthPaths = expandPaths("health", "healthz", "ready", "ping")
var statsPaths = expandPaths("stats", "status", "overview", "metrics")
var seqPaths = expandPaths("seq", "sequence")
var volumePaths = expandPaths("volume", "vol", "disk", "usage")
var compactPaths = expandPaths("compact", "compaction", "checkpoint")
var writePaths = expandPaths("orders", "order", "write", "writes", "batch", "points", "put", "ingest", "append")
var erasePaths = expandPaths("erase", "erase-range", "erase_ranges", "delete-range", "tombstone")
var pointsReadPaths = expandPaths("points", "read", "query", "stream", "scan", "data")
var bucketPaths = expandPaths("buckets", "bucket", "aggregate", "agg", "aggregations", "stats-buckets")
var snapshotBasePaths = map[string]bool{}

func init() {
	for _, pre := range apiPrefixes {
		for _, n := range []string{"snapshots", "snapshot"} {
			snapshotBasePaths[pre+"/"+n] = true
		}
	}
}

func normalizePath(p string) string {
	if p == "/" {
		return p
	}
	return strings.TrimSuffix(p, "/")
}

// matchSnapshotPath recognizes /<prefix>/snapshots/<id>[/<action>].
func matchSnapshotPath(p string) (idStr, action string, ok bool) {
	for base := range snapshotBasePaths {
		if p == base {
			return "", "", false // collection handled separately
		}
		if strings.HasPrefix(p, base+"/") {
			rest := strings.TrimPrefix(p, base+"/")
			parts := strings.Split(rest, "/")
			if len(parts) == 0 || parts[0] == "" {
				return "", "", false
			}
			idStr = parts[0]
			if len(parts) >= 2 {
				action = parts[1]
			}
			return idStr, action, true
		}
	}
	return "", "", false
}

func (s *Server) route(w http.ResponseWriter, r *http.Request) {
	p := normalizePath(r.URL.Path)

	switch {
	case p == "/" || p == "/index" || p == "/api" || p == "/api/v1":
		s.handleCatalog(w, r)
	case healthPaths[p]:
		s.handleHealth(w, r)
	case statsPaths[p]:
		s.handleStats(w, r)
	case seqPaths[p]:
		s.handleSeq(w, r)
	case volumePaths[p]:
		s.handleVolume(w, r)
	case compactPaths[p]:
		s.handleCompact(w, r)
	case snapshotBasePaths[p]:
		s.handleSnapshotCollection(w, r)
	default:
		if idStr, action, ok := matchSnapshotPath(p); ok {
			s.handleSnapshotItem(w, r, idStr, action)
			return
		}
		if writePaths[p] {
			if r.Method == http.MethodGet && (p == "/api/v1/points" || p == "/points" || p == "/api/points" || p == "/v1/points" || p == "/api/v1/data" || p == "/data") {
				s.handlePoints(w, r, 0)
				return
			}
			if r.Method != http.MethodPost {
				methodNotAllowed(w, r, "POST")
				return
			}
			s.handleWrite(w, r, false)
			return
		}
		if erasePaths[p] {
			if r.Method != http.MethodPost {
				methodNotAllowed(w, r, "POST")
				return
			}
			s.handleWrite(w, r, true)
			return
		}
		if pointsReadPaths[p] && r.Method == http.MethodGet {
			s.handlePoints(w, r, 0)
			return
		}
		if bucketPaths[p] && r.Method == http.MethodGet {
			s.handleBuckets(w, r, 0)
			return
		}
		writeAPIError(w, NewAPIError(404, "not_found", "unknown route: %s %s", r.Method, p))
	}
}

func methodNotAllowed(w http.ResponseWriter, r *http.Request, allow string) {
	w.Header().Set("Allow", allow)
	writeAPIError(w, NewAPIError(405, "method_not_allowed", "method %s not allowed for %s", r.Method, r.URL.Path))
}

// ---------------------------------------------------------------------------
// Small response helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}

func writeAPIError(w http.ResponseWriter, ae *APIError) {
	writeJSON(w, ae.Status, map[string]any{
		"ok":      false,
		"error":   ae.Code,
		"code":    ae.Status,
		"message": ae.Message,
	})
}

func writeEngineError(w http.ResponseWriter, err error) {
	if ae, ok := err.(*APIError); ok {
		writeAPIError(w, ae)
		return
	}
	if err == ErrNotFound {
		writeAPIError(w, NewAPIError(404, "not_found", "resource not found"))
		return
	}
	if err == ErrSnapshotReclaimed {
		writeAPIError(w, NewAPIError(409, "snapshot_reclaimed", "snapshot view was closed and reclaimed by compaction"))
		return
	}
	log.Printf("tsstore: internal error: %v", err)
	writeAPIError(w, NewAPIError(500, "internal", "%v", err))
}

// ---------------------------------------------------------------------------
// Catalog / health / observability
// ---------------------------------------------------------------------------

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{
		"ok":      true,
		"service": "tsstore",
		"version": Version,
		"time":    time.Now().UTC().Format(time.RFC3339Nano),
		"endpoints": map[string]any{
			"health":             "GET /health",
			"stats":              "GET /api/v1/stats",
			"seq":                "GET /api/v1/seq",
			"volume":             "GET /api/v1/volume",
			"write_batch":        "POST /api/v1/orders",
			"erase_range":        "POST /api/v1/erase",
			"open_snapshot":      "POST /api/v1/snapshots",
			"get_snapshot":       "GET /api/v1/snapshots/{id}",
			"close_snapshot":     "POST /api/v1/snapshots/{id}/close",
			"read_points":        "GET /api/v1/points?metric=&start=&end=&snapshot=",
			"bucket_aggregate":   "GET /api/v1/buckets?metric=&start=&end=&step=",
			"compact":            "POST /api/v1/compact",
		},
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"ok": true, "status": "ok", "service": "tsstore", "version": Version, "seq": s.eng.CurrentSeq()})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.eng.Stats())
}

func (s *Server) handleSeq(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]any{"ok": true, "seq": s.eng.CurrentSeq()})
}

func (s *Server) handleVolume(w http.ResponseWriter, r *http.Request) {
	st := s.eng.Stats()
	writeJSON(w, 200, map[string]any{
		"ok":             true,
		"seq":            st.Seq,
		"volume_bytes":   st.VolumeBytes,
		"wal_bytes":      st.WalBytes,
		"seg_bytes":      st.SegBytes,
		"manifest_bytes": st.ManifestBytes,
		"orders_bytes":  st.OrdersBytes,
		"tmp_bytes":     st.TmpBytes,
		"points_live":   st.PointsLive,
		"limits":        st.Limits,
	})
}

func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, r, "POST")
		return
	}
	st, err := s.eng.Compact()
	if err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok":           true,
		"compacted":    true,
		"seq":          st.Seq,
		"gen":          st.Gen,
		"volume_bytes": st.VolumeBytes,
		"wal_bytes":    st.WalBytes,
		"seg_bytes":    st.SegBytes,
		"points_live":  st.PointsLive,
		"memory_rss_bytes": st.MemoryRSSBytes,
		"stats":        st,
	})
}

// ---------------------------------------------------------------------------
// Request parsing helpers
// ---------------------------------------------------------------------------

type lowerMap map[string]json.RawMessage

func lowerize(m map[string]json.RawMessage) lowerMap {
	out := make(lowerMap, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = v
	}
	return out
}

func (m lowerMap) raw(names ...string) (json.RawMessage, bool) {
	for _, n := range names {
		if v, ok := m[strings.ToLower(n)]; ok {
			return v, true
		}
	}
	return nil, false
}

func (m lowerMap) stringField(names ...string) (string, bool) {
	raw, ok := m.raw(names...)
	if !ok {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, true
	}
	// Tolerate numeric/other scalar encodings.
	t := strings.TrimSpace(string(raw))
	if len(t) > 0 && t[0] == '"' {
		return "", false
	}
	return t, true
}

// strictInt parses an integer JSON scalar (or a quoted integer) without
// accepting floats, exponents or out-of-range values.
func strictInt(raw json.RawMessage) (int64, bool) {
	t := strings.TrimSpace(string(raw))
	if len(t) == 0 {
		return 0, false
	}
	if t[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, false
		}
		t = strings.TrimSpace(s)
	}
	if t == "" {
		return 0, false
	}
	if strings.ContainsAny(t, ".eE") {
		return 0, false
	}
	v, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func (m lowerMap) intField(names ...string) (int64, bool) {
	raw, ok := m.raw(names...)
	if !ok {
		return 0, false
	}
	return strictInt(raw)
}

func queryInt(q map[string][]string, names ...string) (int64, bool) {
	for _, n := range names {
		if vals, ok := q[strings.ToLower(n)]; ok && len(vals) > 0 {
			if v, err := strconv.ParseInt(strings.TrimSpace(vals[0]), 10, 64); err == nil {
				return v, true
			}
		}
		// Original-casing fallback.
		if vals, ok := q[n]; ok && len(vals) > 0 {
			if v, err := strconv.ParseInt(strings.TrimSpace(vals[0]), 10, 64); err == nil {
				return v, true
			}
		}
	}
	return 0, false
}

func queryString(q map[string][]string, names ...string) (string, bool) {
	for _, n := range names {
		if vals, ok := q[strings.ToLower(n)]; ok && len(vals) > 0 && vals[0] != "" {
			return vals[0], true
		}
		if vals, ok := q[n]; ok && len(vals) > 0 && vals[0] != "" {
			return vals[0], true
		}
	}
	return "", false
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, *APIError) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<20))
	if err != nil {
		return nil, NewAPIError(422, "body_too_large_or_unreadable", "request body exceeds 256 MiB or could not be read: %v", err)
	}
	if !utf8.Valid(body) {
		return nil, NewAPIError(422, "invalid_utf8", "request body must be valid UTF-8")
	}
	return body, nil
}

func resolveOrderID(lm lowerMap, r *http.Request) string {
	if id, ok := lm.stringField("order_id", "orderId", "orderID", "order_no", "orderNo", "order_number", "orderNumber", "order", "id", "request_id", "requestId", "req_id", "reqId", "tid", "单号"); ok && id != "" {
		return id
	}
	q := r.URL.Query()
	if id, ok := queryString(q, "order_id", "orderId", "order_no", "orderNo", "order", "id", "request_id"); ok {
		return id
	}
	if id := r.Header.Get("X-Order-Id"); id != "" {
		return id
	}
	if id := r.Header.Get("X-Request-Id"); id != "" {
		return id
	}
	n := atomic.AddUint64(&autoOrderCounter, 1)
	return fmt.Sprintf("auto-%d-%d", time.Now().UnixNano(), n)
}

var metricNameAliases = []string{"metric", "metric_name", "metricName", "name", "point", "point_name", "pointName", "measurement", "tag", "key", "m", "metricname", "测点"}
var tsAliases = []string{"ts", "timestamp", "time", "t", "ms", "at", "ts_ms", "timestamp_ms", "time_ms", "epoch_ms", "时间"}
var versionAliases = []string{"version", "ver", "v", "rev", "revision", "version_no", "versionNo", "版号"}
var valueAliases = []string{"value", "val", "data", "number", "amount", "reading", "val_int", "integer", "值"}
var startAliases = []string{"start", "start_ts", "startTs", "begin", "from", "lo", "lower", "start_time", "startTime", "range_start", "rangeStart"}
var endAliases = []string{"end", "end_ts", "endTs", "finish", "to", "hi", "upper", "end_time", "endTime", "range_end", "rangeEnd"}

func validateMetric(name string) *APIError {
	if len(name) == 0 {
		return NewAPIError(422, "invalid_metric", "metric/point name must be 1..64 UTF-8 bytes, got empty")
	}
	if len(name) > MaxMetricBytes {
		return NewAPIError(422, "invalid_metric", "metric/point name %q is %d bytes; limit is %d", name, len(name), MaxMetricBytes)
	}
	if !utf8.ValidString(name) {
		return NewAPIError(422, "invalid_metric", "metric/point name must be valid UTF-8")
	}
	return nil
}

func parsePoint(it map[string]json.RawMessage) (Point, *APIError) {
	lm := lowerize(it)
	p := Point{}
	name, ok := lm.stringField(metricNameAliases...)
	if !ok {
		return p, NewAPIError(422, "missing_metric", "each point requires a metric/point name")
	}
	if ae := validateMetric(name); ae != nil {
		return p, ae
	}
	p.Metric = name
	ts, ok := lm.intField(tsAliases...)
	if !ok {
		return p, NewAPIError(422, "invalid_timestamp", "timestamp must be a non-negative integer millisecond value")
	}
	if ts < 0 {
		return p, NewAPIError(422, "invalid_timestamp", "timestamp must be non-negative, got %d", ts)
	}
	p.TS = ts
	ver, ok := lm.intField(versionAliases...)
	if !ok {
		return p, NewAPIError(422, "invalid_version", "version must be a positive integer")
	}
	if ver <= 0 {
		return p, NewAPIError(422, "invalid_version", "version must be a positive integer, got %d", ver)
	}
	p.Version = ver
	val, ok := lm.intField(valueAliases...)
	if !ok {
		return p, NewAPIError(422, "invalid_value", "value must be a signed 64-bit integer")
	}
	p.Value = val
	return p, nil
}

func parseInterval(lm lowerMap) (Range, *APIError) {
	r := Range{}
	name, ok := lm.stringField(metricNameAliases...)
	if !ok {
		return r, NewAPIError(422, "missing_metric", "erase interval requires a metric/point name")
	}
	if ae := validateMetric(name); ae != nil {
		return r, ae
	}
	r.Metric = name
	// Nested range/interval/window/span scalar.
	if raw, ok := lm.raw("range", "interval", "window", "span", "closed_interval"); ok {
		var arr []int64
		if err := json.Unmarshal(raw, &arr); err == nil && len(arr) == 2 {
			r.Start, r.End = arr[0], arr[1]
		} else {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(raw, &obj); err == nil {
				olm := lowerize(obj)
				if s, ok := olm.intField(startAliases...); ok {
					r.Start = s
				}
				if e, ok := olm.intField(endAliases...); ok {
					r.End = e
				}
			} else {
				return r, NewAPIError(422, "invalid_interval", "range must be [start,end] or {start,end}")
			}
		}
	} else {
		s, sok := lm.intField(startAliases...)
		e, eok := lm.intField(endAliases...)
		if !sok || !eok {
			return r, NewAPIError(422, "invalid_interval", "erase requires start and end millisecond bounds")
		}
		r.Start, r.End = s, e
	}
	if r.Start < 0 || r.End < 0 {
		return r, NewAPIError(422, "invalid_interval", "interval bounds must be non-negative milliseconds")
	}
	if r.Start > r.End {
		return r, NewAPIError(422, "invalid_interval", "interval start %d must be <= end %d", r.Start, r.End)
	}
	return r, nil
}

func isEraseOp(lm lowerMap, forceErase bool) bool {
	if forceErase {
		return true
	}
	if op, ok := lm.stringField("op", "type", "action", "kind", "operation"); ok {
		switch strings.ToLower(strings.TrimSpace(op)) {
		case "erase", "delete", "remove", "range_erase", "erase_range", "tombstone", "抹除", "删除":
			return true
		}
	}
	if _, ok := lm.raw("ranges", "intervals"); ok {
		return true
	}
	if _, ok := lm.raw("range", "interval", "window", "span"); ok {
		if _, hasPoints := lm.raw("points", "items", "records"); !hasPoints {
			return true
		}
	}
	if _, ok := lm.intField(endAliases...); ok {
		if _, hasPoints := lm.raw("points", "items", "records"); !hasPoints {
			return true
		}
	}
	return false
}

func (s *Server) handleWrite(w http.ResponseWriter, r *http.Request, forceErase bool) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, r, "POST")
		return
	}
	body, ae := readBody(w, r)
	if ae != nil {
		writeAPIError(w, ae)
		return
	}
	var env map[string]json.RawMessage
	trimmed := strings.TrimSpace(string(body))
	if len(trimmed) > 0 && trimmed[0] == '[' {
		// Bare array of point objects: order id comes from query/header.
		var items []map[string]json.RawMessage
		if err := json.Unmarshal(body, &items); err != nil {
			writeAPIError(w, NewAPIError(422, "invalid_json", "request body must be a JSON object or array: %v", err))
			return
		}
		orderID := resolveOrderID(lowerMap{}, r)
		txn := &Txn{OrderID: orderID, Kind: KindWrite, Points: make([]Point, 0, len(items))}
		for _, it := range items {
			p, perr := parsePoint(it)
			if perr != nil {
				writeAPIError(w, perr)
				return
			}
			txn.Points = append(txn.Points, p)
		}
		txn.Fingerprint = txn.ComputeFingerprint()
		s.commitTxn(w, txn)
		return
	}
	if err := json.Unmarshal(body, &env); err != nil {
		writeAPIError(w, NewAPIError(422, "invalid_json", "request body is not valid JSON: %v", err))
		return
	}
	lm := lowerize(env)
	orderID := resolveOrderID(lm, r)

	if isEraseOp(lm, forceErase) {
		txn := &Txn{OrderID: orderID, Kind: KindErase}
		if raw, ok := lm.raw("ranges", "intervals"); ok {
			var arr []map[string]json.RawMessage
			if err := json.Unmarshal(raw, &arr); err != nil {
				writeAPIError(w, NewAPIError(422, "invalid_ranges", "ranges must be an array of interval objects: %v", err))
				return
			}
			for _, it := range arr {
				rg, rerr := parseInterval(lowerize(it))
				if rerr != nil {
					writeAPIError(w, rerr)
					return
				}
				txn.Ranges = append(txn.Ranges, rg)
			}
		} else {
			rg, rerr := parseInterval(lm)
			if rerr != nil {
				writeAPIError(w, rerr)
				return
			}
			txn.Ranges = append(txn.Ranges, rg)
		}
		if len(txn.Ranges) == 0 {
			writeAPIError(w, NewAPIError(422, "invalid_erase", "erase requires at least one interval"))
			return
		}
		if len(txn.Ranges) > MaxBatchPoints {
			writeAPIError(w, NewAPIError(422, "batch_too_large", "too many ranges"))
			return
		}
		txn.Fingerprint = txn.ComputeFingerprint()
		s.commitTxn(w, txn)
		return
	}

	// Write batch.
	pointsRaw, hasPoints := lm.raw("points", "items", "records", "data", "batch", "writes", "measurements", "rows", "point_list", "values", "points_list")
	var items []map[string]json.RawMessage
	if hasPoints {
		if err := json.Unmarshal(pointsRaw, &items); err != nil {
			writeAPIError(w, NewAPIError(422, "invalid_points", "points must be an array of point objects: %v", err))
			return
		}
	} else if _, ok := lm.raw(metricNameAliases...); ok {
		items = []map[string]json.RawMessage{env}
	} else {
		writeAPIError(w, NewAPIError(422, "missing_points", "write request requires a non-empty points array or a single point object"))
		return
	}
	if len(items) == 0 {
		writeAPIError(w, NewAPIError(422, "empty_batch", "batch must contain at least one point"))
		return
	}
	if len(items) > MaxBatchPoints {
		writeAPIError(w, NewAPIError(422, "batch_too_large", "batch contains %d points; limit is %d", len(items), MaxBatchPoints))
		return
	}
	txn := &Txn{OrderID: orderID, Kind: KindWrite, Points: make([]Point, 0, len(items))}
	for _, it := range items {
		p, perr := parsePoint(it)
		if perr != nil {
			writeAPIError(w, perr)
			return
		}
		txn.Points = append(txn.Points, p)
	}
	txn.Fingerprint = txn.ComputeFingerprint()
	s.commitTxn(w, txn)
}

func (s *Server) commitTxn(w http.ResponseWriter, txn *Txn) {
	res, err := s.eng.Commit(txn)
	if err != nil {
		writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"order_id":     res.OrderID,
		"seq":          res.Seq,
		"op":           res.Op,
		"items":        res.Items,
		"committed":    res.Committed,
		"idempotent":   res.Idempotent,
		"server_time":  time.Now().UTC().Format(time.RFC3339Nano),
	})
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

func snapshotJSON(s *SnapInfo) map[string]any {
	return map[string]any{
		"ok":         true,
		"id":         s.ID,
		"snapshot_id": strconv.FormatUint(s.ID, 10),
		"seq":        s.Seq,
		"status":     s.Status,
		"created_at": s.CreatedAt,
		"closed_at":  s.ClosedAt,
	}
}

func (s *Server) handleSnapshotCollection(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		list := s.eng.ListSnapshots()
		writeJSON(w, 200, map[string]any{"ok": true, "count": len(list), "snapshots": list})
	case http.MethodPost:
		snap, err := s.eng.OpenSnapshot()
		if err != nil {
			writeEngineError(w, err)
			return
		}
		writeJSON(w, 200, snapshotJSON(snap))
	default:
		methodNotAllowed(w, r, "GET, POST")
	}
}

func (s *Server) handleSnapshotItem(w http.ResponseWriter, r *http.Request, idStr, action string) {
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		writeAPIError(w, NewAPIError(404, "snapshot_not_found", "unknown snapshot id %q", idStr))
		return
	}
	switch {
	case action == "" && r.Method == http.MethodGet:
		snap, gerr := s.eng.GetSnapshot(id)
		if gerr != nil {
			writeEngineError(w, gerr)
			return
		}
		writeJSON(w, 200, snapshotJSON(snap))
	case (action == "close" || action == "close/") && r.Method == http.MethodPost:
		snap, cerr := s.eng.CloseSnapshot(id)
		if cerr != nil {
			writeEngineError(w, cerr)
			return
		}
		writeJSON(w, 200, snapshotJSON(snap))
	case action == "" && r.Method == http.MethodDelete:
		snap, cerr := s.eng.CloseSnapshot(id)
		if cerr != nil {
			writeEngineError(w, cerr)
			return
		}
		writeJSON(w, 200, snapshotJSON(snap))
	case action == "points" || action == "stream" || action == "read":
		s.handlePoints(w, r, id)
	case action == "buckets" || action == "aggregate" || action == "agg":
		s.handleBuckets(w, r, id)
	default:
		writeAPIError(w, NewAPIError(404, "not_found", "unknown snapshot action %q", action))
	}
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

func parseRangeParams(r *http.Request) (string, int64, int64, uint64, *APIError) {
	q := r.URL.Query()
	metric, ok := queryString(q, "metric", "metric_name", "name", "point", "point_name", "measurement", "tag", "key", "m")
	if !ok || metric == "" {
		return "", 0, 0, 0, NewAPIError(422, "missing_metric", "query requires a metric/point name")
	}
	if ae := validateMetric(metric); ae != nil {
		return "", 0, 0, 0, ae
	}
	start := int64(0)
	if v, ok := queryInt(q, startAliases...); ok {
		start = v
	}
	end := int64(math.MaxInt64)
	if v, ok := queryInt(q, endAliases...); ok {
		end = v
	}
	if start < 0 || end < 0 {
		return "", 0, 0, 0, NewAPIError(422, "invalid_range", "bounds must be non-negative milliseconds")
	}
	if start > end {
		return "", 0, 0, 0, NewAPIError(422, "invalid_range", "start %d must be <= end %d", start, end)
	}
	var snapID uint64
	if v, ok := queryString(q, "snapshot", "snapshot_id", "snapshotId", "sid", "snap"); ok {
		if n, perr := strconv.ParseUint(v, 10, 64); perr == nil {
			snapID = n
		} else {
			return "", 0, 0, 0, NewAPIError(404, "snapshot_not_found", "unknown snapshot id %q", v)
		}
	}
	return metric, start, end, snapID, nil
}

func wantsNDJSON(r *http.Request) bool {
	q := r.URL.Query()
	if f, ok := queryString(q, "format", "output"); ok {
		switch strings.ToLower(f) {
		case "ndjson", "jsonl", "stream", "lines":
			return true
		}
	}
	if q.Get("stream") == "1" || q.Get("stream") == "true" {
		return true
	}
	if strings.Contains(r.Header.Get("Accept"), "application/x-ndjson") {
		return true
	}
	return false
}

func (s *Server) handlePoints(w http.ResponseWriter, r *http.Request, pathSnap uint64) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, r, "GET")
		return
	}
	metric, start, end, snapID, ae := parseRangeParams(r)
	if ae != nil {
		writeAPIError(w, ae)
		return
	}
	if pathSnap != 0 {
		snapID = pathSnap
	}
	points, viewSeq, err := s.eng.QueryRange(metric, start, end, snapID)
	if err != nil {
		writeEngineError(w, err)
		return
	}
	view := "current"
	if snapID != 0 {
		view = "snapshot"
	}
	if wantsNDJSON(r) {
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(200)
		enc := json.NewEncoder(w)
		for i := range points {
			if err := enc.Encode(points[i]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok":         true,
		"metric":     metric,
		"start":      start,
		"end":        end,
		"view":       view,
		"snapshot_id": snapID,
		"seq":        viewSeq,
		"count":      len(points),
		"points":     points,
	})
}

func (s *Server) handleBuckets(w http.ResponseWriter, r *http.Request, pathSnap uint64) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, r, "GET")
		return
	}
	metric, start, end, snapID, ae := parseRangeParams(r)
	if ae != nil {
		writeAPIError(w, ae)
		return
	}
	if pathSnap != 0 {
		snapID = pathSnap
	}
	q := r.URL.Query()
	step, ok := queryInt(q, "step", "bucket", "bucket_step", "bucketStep", "width", "interval")
	if !ok {
		writeAPIError(w, NewAPIError(422, "missing_step", "bucket aggregation requires a positive integer step (milliseconds)"))
		return
	}
	if step <= 0 {
		writeAPIError(w, NewAPIError(422, "invalid_step", "step must be a positive integer, got %d", step))
		return
	}
	if step > MaxStep {
		writeAPIError(w, NewAPIError(422, "invalid_step", "step too large: %d", step))
		return
	}
	buckets, viewSeq, err := s.eng.Aggregate(metric, start, end, step, snapID)
	if err != nil {
		writeEngineError(w, err)
		return
	}
	view := "current"
	if snapID != 0 {
		view = "snapshot"
	}
	writeJSON(w, 200, map[string]any{
		"ok":          true,
		"metric":      metric,
		"start":       start,
		"end":         end,
		"step":        step,
		"aligned":     true,
		"view":        view,
		"snapshot_id": snapID,
		"seq":         viewSeq,
		"count":       len(buckets),
		"buckets":     buckets,
	})
}
