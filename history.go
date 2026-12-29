package main

import (
	"fmt"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	parquet "github.com/parquet-go/parquet-go"
)

// historyResolution is how far apart samples kept in memory are.  Frames arrive from the
// PLC faster than this; the parquet files still get every one of them.
const historyResolution = time.Second

// historyGap is how long to go without a sample before a graph shows a break in the line.
const historyGap = 10 * time.Second

// history keeps the last few hours of every configured field in memory so graphs can be
// drawn without touching the parquet files.  A missing value is NaN.
type history struct {
	mu     sync.RWMutex
	gap    time.Duration // 0 = historyGap
	fields []FieldDef
	times  []int64 // unix milliseconds, always increasing
	vals   [][]float32
}

var hist history

// point is one graph point: time in unix milliseconds, and the value or nil for a gap.
type point struct {
	T int64
	V *float64
}

func (p point) MarshalJSON() ([]byte, error) {
	if p.V == nil {
		return fmt.Appendf(nil, "[%d,null]", p.T), nil
	}
	return fmt.Appendf(nil, "[%d,%g]", p.T, *p.V), nil
}

// Add records one raw IO frame.
func (h *history) Add(now time.Time, raw []byte, cfg Config) {
	if cfg.HistoryHours <= 0 {
		return
	}
	h.addRow(now, cfg, cfg.Fields, func(i int) float32 { return toFloat(encodeValue(raw, cfg.Fields[i])) })
}

func (h *history) addRow(now time.Time, cfg Config, fields []FieldDef, value func(i int) float32) {
	if cfg.HistoryHours <= 0 {
		return
	}
	t := now.UnixMilli()

	h.mu.Lock()
	defer h.mu.Unlock()
	h.setFields(fields)

	// If the clock was set back, what was recorded "after" now can't be placed anymore.
	for n := len(h.times); n > 0 && h.times[n-1] > t; n = len(h.times) {
		h.truncate(n - 1)
	}
	res := historyResolution.Milliseconds()
	if n := len(h.times); n > 0 && h.times[n-1]/res == t/res {
		return
	}

	h.times = append(h.times, t)
	for i := range h.fields {
		h.vals[i] = append(h.vals[i], value(i))
	}
	h.trim(t - historyWindow(cfg).Milliseconds())
}

func (h *history) gapMillis() int64 {
	if h.gap > 0 {
		return h.gap.Milliseconds()
	}
	return historyGap.Milliseconds()
}

func historyWindow(cfg Config) time.Duration {
	return time.Duration(cfg.HistoryHours * float64(time.Hour))
}

func (h *history) truncate(n int) {
	h.times = h.times[:n]
	for i := range h.vals {
		h.vals[i] = h.vals[i][:n]
	}
}

// trim drops samples older than cutoff.  It waits for a batch of them to build up because
// everything after them has to be moved.
func (h *history) trim(cutoff int64) {
	n := sort.Search(len(h.times), func(i int) bool { return h.times[i] >= cutoff })
	if n < 600 {
		return
	}
	h.times = slices.Delete(h.times, 0, n)
	for i := range h.vals {
		h.vals[i] = slices.Delete(h.vals[i], 0, n)
	}
}

// setFields matches the stored columns to the configured fields.  Fields that didn't change
// keep their history.
func (h *history) setFields(fields []FieldDef) {
	if slices.Equal(h.fields, fields) {
		return
	}
	vals := make([][]float32, len(fields))
	for i, f := range fields {
		if old := slices.Index(h.fields, f); old >= 0 {
			vals[i] = slices.Clone(h.vals[old])
			continue
		}
		vals[i] = make([]float32, len(h.times))
		for j := range vals[i] {
			vals[i][j] = float32(math.NaN())
		}
	}
	h.fields = slices.Clone(fields)
	h.vals = vals
}

// Query returns one field between two times.  When there is more data than points to show,
// the lowest and highest value of each interval are kept so short spikes stay visible.
// With average set, each value is the mean of that much time leading up to it.
func (h *history) Query(name string, since, until time.Time, points int, average time.Duration) ([]point, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	col := slices.IndexFunc(h.fields, func(f FieldDef) bool { return f.Name == name })
	if col < 0 {
		return nil, fmt.Errorf("no field named %q", name)
	}
	vals := h.vals[col]
	start, end := since.UnixMilli(), until.UnixMilli()
	width := max((end-start)/int64(points), 1)

	type sample struct {
		t int64
		v float64
	}
	out := make([]point, 0, 2*points)
	add := func(s sample) { out = append(out, point{s.t, &s.v}) }
	var lo, hi sample // lowest and highest value in this interval
	have := false
	flush := func() {
		if !have {
			return
		}
		have = false
		if lo.t > hi.t {
			lo, hi = hi, lo
		}
		add(lo)
		if lo.t != hi.t {
			add(hi)
		}
	}

	// Start early enough that the first average is a full one.
	window := average.Milliseconds()
	first := sort.Search(len(h.times), func(i int) bool { return h.times[i] >= start-window })
	mean := runningMean{times: h.times, vals: vals, window: window, gap: h.gapMillis()}
	bucket, last := int64(-1), int64(0)
	for i := first; i < len(h.times) && h.times[i] <= end; i++ {
		if !usable(vals[i]) {
			continue
		}
		s := sample{h.times[i], float64(vals[i])}
		if window > 0 {
			s.v = mean.add(i)
		}
		if s.t < start {
			continue
		}
		if last != 0 && s.t-last > h.gapMillis() {
			flush()
			out = append(out, point{T: last + 1})
		}
		if b := (s.t - start) / width; b != bucket {
			flush()
			bucket = b
		}
		if !have || s.v < lo.v {
			lo = s
		}
		if !have || s.v > hi.v {
			hi = s
		}
		have = true
		last = s.t
	}
	flush()
	return out, nil
}

func usable(v float32) bool {
	return !math.IsNaN(float64(v)) && !math.IsInf(float64(v), 0)
}

// runningMean averages the samples of the last window milliseconds.  It starts over after a gap.
type runningMean struct {
	times  []int64
	vals   []float32
	window int64
	gap    int64

	oldest, newest int // sample numbers
	count          int
	sum            float64
}

// add includes sample i, which has to be usable, and returns the new mean.
func (m *runningMean) add(i int) float64 {
	if m.count > 0 && m.times[i]-m.times[m.newest] > m.gap {
		m.count = 0
	}
	if m.count == 0 {
		m.oldest, m.sum = i, 0
	}
	m.newest = i
	m.sum += float64(m.vals[i])
	m.count++
	for ; m.times[m.oldest] <= m.times[i]-m.window && m.oldest < i; m.oldest++ {
		if usable(m.vals[m.oldest]) {
			m.sum -= float64(m.vals[m.oldest])
			m.count--
		}
	}
	return m.sum / float64(m.count)
}

// Latest returns the time of the newest sample, or the zero time if there aren't any.
func (h *history) Latest() time.Time {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.times) == 0 {
		return time.Time{}
	}
	return time.UnixMilli(h.times[len(h.times)-1])
}

// Preload fills in the time before the program started from the recorded files.  Samples can
// keep being added while it runs.
//
// Everything goes at the time it was recorded.  The time that the program wasn't running shows up as a
// break in the line, like any other time without samples.
func (h *history) Preload() {
	if waitForDataDir(func() bool { return false }) {
		cfg := GetConfig()
		h.preload(cfg, cfg.Fields, cfg.OutputDir)
	}
}

func (h *history) preload(cfg Config, fields []FieldDef, dir string) {
	if cfg.HistoryHours <= 0 {
		return
	}
	begin := time.Now()
	recoverDir(dir)
	old := history{}
	old.setFields(fields)
	for _, path := range recentFiles(dir, begin.Add(-historyWindow(cfg))) {
		if _, open := openFiles.Load(path); open {
			continue // can't be read yet, and what is in it is in memory already
		}
		if err := old.loadFile(path, begin.Add(-historyWindow(cfg))); err != nil {
			log.Printf("history: skipping %s: %v", path, err)
		}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.fields) > 0 {
		old.setFields(h.fields) // they can have changed while the files were loading
	} else {
		h.setFields(fields)
	}
	n := len(old.times)
	if len(h.times) > 0 {
		n = sort.Search(n, func(i int) bool { return old.times[i] >= h.times[0] })
	}
	old.truncate(n)
	h.times = append(old.times, h.times...)
	for i := range h.vals {
		h.vals[i] = append(old.vals[i], h.vals[i]...)
	}
	log.Printf("history: loaded %d samples from files in %s in %v", n, dir, time.Since(begin).Round(time.Millisecond))
}

// recentFiles lists parquet files modified after cutoff, oldest first.  Subdirectories are included,
// except for the one with the recorded tags.
func recentFiles(dir string, cutoff time.Time) []string {
	type file struct {
		path string
		mod  time.Time
	}
	var files []file
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil // nothing recorded yet
	}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path == filepath.Join(dir, tagsDir) {
			return filepath.SkipDir
		}
		if d.IsDir() || filepath.Ext(path) != ".parquet" {
			return nil
		}
		if info, err := d.Info(); err == nil && info.ModTime().After(cutoff) {
			files = append(files, file{path, info.ModTime()})
		}
		return nil
	})
	if err != nil {
		log.Printf("history: listing %q: %v", dir, err)
	}
	slices.SortFunc(files, func(a, b file) int { return a.mod.Compare(b.mod) })
	paths := make([]string, len(files))
	for i := range files {
		paths[i] = files[i].path
	}
	return paths
}

func (h *history) loadFile(path string, cutoff time.Time) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return err
	}

	// Work out which field each column in the file belongs to.  Files keep the fields they
	// were made with so they don't have to match the current config.
	columns := pf.Schema().Columns()
	field := make([]int, len(columns))
	tsCol := -1
	for c, p := range columns {
		name := p[len(p)-1]
		field[c] = slices.IndexFunc(h.fields, func(f FieldDef) bool { return f.Name == name })
		if name == "prevTimestamp" {
			tsCol = c
		}
	}
	if tsCol < 0 {
		return fmt.Errorf("no timestamp column")
	}

	r := parquet.NewReader(pf)
	defer r.Close()
	rows := make([]parquet.Row, 512)
	res := historyResolution.Milliseconds()
	for {
		n, err := r.ReadRows(rows)
		for _, row := range rows[:n] {
			var t int64
			for _, v := range row {
				if v.Column() == tsCol {
					t = v.Int64() / int64(time.Millisecond)
				}
			}
			if t < cutoff.UnixMilli() {
				continue
			}
			if k := len(h.times); k > 0 && t/res <= h.times[k-1]/res {
				continue
			}
			h.times = append(h.times, t)
			for i := range h.vals {
				h.vals[i] = append(h.vals[i], float32(math.NaN()))
			}
			for _, v := range row {
				if i := field[v.Column()]; i >= 0 {
					h.vals[i][len(h.times)-1] = toFloat(v)
				}
			}
		}
		if err != nil || n == 0 {
			break // io.EOF, or a damaged file: keep what was readable
		}
	}
	return nil
}

func toFloat(v parquet.Value) float32 {
	if v.IsNull() {
		return float32(math.NaN())
	}
	switch v.Kind() {
	case parquet.Boolean:
		if v.Boolean() {
			return 1
		}
		return 0
	case parquet.Int32:
		return float32(v.Int32())
	case parquet.Int64:
		return float32(v.Int64())
	case parquet.Float:
		return v.Float()
	case parquet.Double:
		return float32(v.Double())
	}
	return float32(math.NaN())
}
