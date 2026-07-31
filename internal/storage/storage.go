// Package storage is the trace store: append-only JSONL segments, an
// in-memory trace index, and byte-level cost accounting per tenant.
//
// Layout: one line per stored trace-part (a decision's worth of spans),
// {"traceId":..,"tenant":..,"class":[..],"spans":[..]}. The active segment
// is uncompressed and offset-indexed for reads; when it reaches the size
// threshold it is sealed — gzipped, the raw file removed — because sealed
// segments are read rarely (queries) and stored forever (cost). Reads from
// sealed segments scan the gzip stream; that trade is deliberate and
// measured, not hidden: the store's job in this project is bounded cost with
// queryability, not sub-millisecond point reads.
//
// Cost accounting distinguishes:
//
//	eligible bytes  wire size of every span that arrived (kept or dropped)
//	stored bytes    raw JSONL bytes actually written after sampling and
//	                payload policy
//	sealed bytes    gzip bytes on disk after sealing
//
// eligible vs stored is the sampler's and payload policy's doing; stored vs
// sealed is compression's. The reduction numbers in results/ come from these
// counters, so they are measured, not estimated.
package storage

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/harsha-moparthy/tailpipe/internal/otlp"
)

// Line is one stored record.
type Line struct {
	TraceID  otlp.TraceID `json:"traceId"`
	Tenant   string       `json:"tenant"`
	Class    []string     `json:"class,omitempty"`
	Salvaged bool         `json:"salvaged,omitempty"`
	Spans    []*otlp.Span `json:"spans"`
}

type loc struct {
	segment int
	offset  int64 // byte offset in raw segment; -1 once sealed
	length  int
}

// TenantBytes is the per-tenant accounting cell.
type TenantBytes struct {
	EligibleBytes int64 `json:"eligible_bytes"`
	EligibleSpans int64 `json:"eligible_spans"`
	StoredBytes   int64 `json:"stored_bytes"`
	StoredSpans   int64 `json:"stored_spans"`
	StoredTraces  int64 `json:"stored_traces"`
}

// Stats is the store-wide accounting snapshot.
type Stats struct {
	Segments       int                    `json:"segments"`
	SealedBytes    int64                  `json:"sealed_gzip_bytes"`
	ActiveRawBytes int64                  `json:"active_raw_bytes"`
	StoredBytes    int64                  `json:"stored_raw_bytes_total"`
	EligibleBytes  int64                  `json:"eligible_wire_bytes_total"`
	ByTenant       map[string]TenantBytes `json:"by_tenant"`
}

// Store is the segment store. WriteTrace is single-writer (the pipeline's
// store stage); reads are concurrent with writes.
type Store struct {
	dir         string
	sealAtBytes int64

	mu      sync.RWMutex
	seg     *os.File
	segW    *bufio.Writer
	segIdx  int
	segSize int64
	index   map[otlp.TraceID][]loc
	sealed  map[int]string // segment -> sealed path
	stats   Stats
}

// Open creates/opens a store rooted at dir. Existing segments are not
// re-indexed on open; this store's lifecycle is one pipeline run (the
// project measures a pipeline, not a database restart path). That limitation
// is stated in the README.
func Open(dir string, sealAtBytes int64) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dir:         dir,
		sealAtBytes: sealAtBytes,
		index:       make(map[otlp.TraceID][]loc),
		sealed:      make(map[int]string),
	}
	s.stats.ByTenant = make(map[string]TenantBytes)
	if err := s.openSegment(0); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) segPath(i int) string {
	return filepath.Join(s.dir, fmt.Sprintf("segment-%06d.jsonl", i))
}

func (s *Store) openSegment(i int) error {
	f, err := os.OpenFile(s.segPath(i), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	s.seg = f
	s.segW = bufio.NewWriterSize(f, 1<<20)
	s.segIdx = i
	s.segSize = 0
	s.stats.Segments = i + 1
	return nil
}

// AccountEligible records wire bytes that arrived, kept or not. Called by
// the pipeline at decision time for every trace.
func (s *Store) AccountEligible(tenant string, spans int, wireBytes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tb := s.stats.ByTenant[tenant]
	tb.EligibleBytes += int64(wireBytes)
	tb.EligibleSpans += int64(spans)
	s.stats.ByTenant[tenant] = tb
	s.stats.EligibleBytes += int64(wireBytes)
}

// WriteTrace appends one decision's spans. Returns stored raw bytes.
func (s *Store) WriteTrace(l Line) (int, error) {
	b, err := json.Marshal(l)
	if err != nil {
		return 0, err
	}
	b = append(b, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	off := s.segSize
	if _, err := s.segW.Write(b); err != nil {
		return 0, err
	}
	s.segSize += int64(len(b))
	s.index[l.TraceID] = append(s.index[l.TraceID], loc{segment: s.segIdx, offset: off, length: len(b)})
	tb := s.stats.ByTenant[l.Tenant]
	tb.StoredBytes += int64(len(b))
	tb.StoredSpans += int64(len(l.Spans))
	tb.StoredTraces++
	s.stats.ByTenant[l.Tenant] = tb
	s.stats.StoredBytes += int64(len(b))
	s.stats.ActiveRawBytes = s.segSize

	if s.segSize >= s.sealAtBytes {
		if err := s.sealLocked(); err != nil {
			return len(b), fmt.Errorf("seal segment %d: %w", s.segIdx, err)
		}
	}
	return len(b), nil
}

// sealLocked gzips the active segment, removes the raw file, opens the next.
func (s *Store) sealLocked() error {
	if err := s.segW.Flush(); err != nil {
		return err
	}
	if err := s.seg.Close(); err != nil {
		return err
	}
	raw := s.segPath(s.segIdx)
	gz := raw + ".gz"
	if err := gzipFile(raw, gz); err != nil {
		return err
	}
	fi, err := os.Stat(gz)
	if err != nil {
		return err
	}
	if err := os.Remove(raw); err != nil {
		return err
	}
	s.sealed[s.segIdx] = gz
	s.stats.SealedBytes += fi.Size()
	// Sealed lines are found by scan, not offset.
	for id, locs := range s.index {
		for i := range locs {
			if locs[i].segment == s.segIdx {
				locs[i].offset = -1
			}
		}
		s.index[id] = locs
	}
	return s.openSegment(s.segIdx + 1)
}

func gzipFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	zw, _ := gzip.NewWriterLevel(out, gzip.BestSpeed)
	if _, err := io.Copy(zw, in); err != nil {
		out.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// Flush forces buffered writes to disk (before queries / at shutdown).
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segW.Flush()
}

// Get returns all stored parts of a trace (a salvaged trace has several).
func (s *Store) Get(id otlp.TraceID) ([]Line, error) {
	s.mu.RLock()
	locs := append([]loc(nil), s.index[id]...)
	segIdx := s.segIdx
	sealed := make(map[int]string, len(s.sealed))
	for k, v := range s.sealed {
		sealed[k] = v
	}
	s.mu.RUnlock()
	if len(locs) == 0 {
		return nil, nil
	}
	if err := s.Flush(); err != nil {
		return nil, err
	}

	var out []Line
	scanSegs := map[int]bool{}
	for _, lc := range locs {
		if lc.offset >= 0 && lc.segment == segIdx {
			f, err := os.Open(s.segPath(lc.segment))
			if err != nil {
				return nil, err
			}
			buf := make([]byte, lc.length)
			_, err = f.ReadAt(buf, lc.offset)
			f.Close()
			if err != nil {
				return nil, err
			}
			var l Line
			if err := json.Unmarshal(buf, &l); err != nil {
				return nil, err
			}
			out = append(out, l)
		} else {
			scanSegs[lc.segment] = true
		}
	}
	for seg := range scanSegs {
		path, ok := sealed[seg]
		if !ok {
			continue
		}
		lines, err := scanSealed(path, id)
		if err != nil {
			return nil, err
		}
		out = append(out, lines...)
	}
	return out, nil
}

func scanSealed(path string, id otlp.TraceID) ([]Line, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	sc := bufio.NewScanner(zr)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	var out []Line
	for sc.Scan() {
		var l Line
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			return nil, err
		}
		if l.TraceID == id {
			out = append(out, l)
		}
	}
	return out, sc.Err()
}

// Snapshot returns accounting stats.
func (s *Store) Snapshot() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.stats
	st.ActiveRawBytes = s.segSize
	st.ByTenant = make(map[string]TenantBytes, len(s.stats.ByTenant))
	for k, v := range s.stats.ByTenant {
		st.ByTenant[k] = v
	}
	return st
}

// Tenants returns tenant names present, sorted (for reports).
func (s *Store) Tenants() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.stats.ByTenant))
	for t := range s.stats.ByTenant {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// Close flushes and closes the active segment.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.segW.Flush(); err != nil {
		return err
	}
	return s.seg.Close()
}

// Dir returns the storage root (for the leak scanner).
func (s *Store) Dir() string { return s.dir }
