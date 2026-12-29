package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/danomagnum/gologix"
	"github.com/parquet-go/parquet-go"
)

const (
	// tagsDir is where the files for recorded tags go, inside of the output directory.
	tagsDir = "tags"

	plcRetry = 10 * time.Second
)

// tagManager records the tags in the configuration.  Each one has its own files and history, since
// they all have their own rate.
type tagManager struct {
	mu      sync.Mutex // held while anything is started or stopped
	srv     *gologix.Server
	stopped bool
	sources map[string]*tagSource

	streamsMu sync.RWMutex // only for the map, so that looking at values never has to wait for a PLC
	streams   map[string]*tagStream
}

var tags = tagManager{sources: map[string]*tagSource{}, streams: map[string]*tagStream{}}

// Start begins recording.  srv is what consumed data arrives through.
func (m *tagManager) Start(srv *gologix.Server) {
	m.mu.Lock()
	m.srv = srv
	m.mu.Unlock()
	m.apply()
}

// Stop ends everything and closes the files.
func (m *tagManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopped = true
	m.keepSources(nil)
	var wg sync.WaitGroup
	for _, s := range m.list() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.stopWriter()
		}()
	}
	wg.Wait()
}

// Rotate makes every tag start a new file.
func (m *tagManager) Rotate() {
	for _, s := range m.list() {
		signalChan(s.rotate)
	}
}

// SettingsChanged makes every tag start a new file with the new settings.
func (m *tagManager) SettingsChanged() {
	for _, s := range m.list() {
		signalChan(s.change)
	}
}

func signalChan(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (m *tagManager) list() []*tagStream {
	m.streamsMu.RLock()
	defer m.streamsMu.RUnlock()
	list := make([]*tagStream, 0, len(m.streams))
	for _, s := range m.streams {
		list = append(list, s)
	}
	slices.SortFunc(list, func(a, b *tagStream) int { return strings.Compare(a.name, b.name) })
	return list
}

func (m *tagManager) get(name string) *tagStream {
	m.streamsMu.RLock()
	defer m.streamsMu.RUnlock()
	return m.streams[name]
}

// apply starts and stops things to match the configuration.
func (m *tagManager) apply() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped || m.srv == nil {
		return
	}
	cfg := GetConfig()

	// Polled tags share a connection for each PLC.  Consumed ones each have their own.
	want := make(map[string][]TagDef)
	for _, def := range cfg.Tags {
		key := "poll " + def.PLC + " " + def.Path
		if def.Mode == modeConsume {
			key = "consume " + def.Name
		}
		want[key] = append(want[key], def)
	}
	m.keepSources(want)

	for _, s := range m.list() {
		if !slices.ContainsFunc(cfg.Tags, func(d TagDef) bool { return d.Name == s.name }) {
			m.streamsMu.Lock()
			delete(m.streams, s.name)
			m.streamsMu.Unlock()
			s.stopWriter()
		}
	}
	for _, def := range cfg.Tags {
		s := m.get(def.Name)
		if s == nil {
			s = newTagStream(def)
			m.streamsMu.Lock()
			m.streams[def.Name] = s
			m.streamsMu.Unlock()
			go func() {
				if waitForDataDir(func() bool { return m.get(s.name) != s }) {
					cfg := GetConfig()
					s.hist.preload(cfg, historyFields(s.currentFields()), s.dir(cfg))
				}
			}()
		}
		s.setRate(def.Rate())
	}

	for key, defs := range want {
		if m.sources[key] != nil {
			continue
		}
		streams := make([]*tagStream, len(defs))
		for i, def := range defs {
			streams[i] = m.get(def.Name)
		}
		run := func(ctx context.Context) error { return pollTags(ctx, defs, streams) }
		if defs[0].Mode == modeConsume {
			run = func(ctx context.Context) error { return consumeTag(ctx, m.srv, defs[0], streams[0]) }
		}
		m.sources[key] = startSource(defs, streams, run)
	}
}

// keepSources stops all sources that aren't exactly what is wanted.
func (m *tagManager) keepSources(want map[string][]TagDef) {
	var stop []*tagSource
	for key, src := range m.sources {
		if !slices.EqualFunc(src.defs, want[key], sameSource) {
			src.cancel()
			stop = append(stop, src)
			delete(m.sources, key)
		}
	}
	for _, src := range stop {
		<-src.done
	}
}

func sameSource(a, b TagDef) bool {
	return a.Name == b.Name && a.PLC == b.PLC && a.Path == b.Path && a.Tag == b.Tag && a.Mode == b.Mode && a.RateMs == b.RateMs
}

// Fields lists everything that can be graphed.
func (m *tagManager) Fields() []fieldInfo {
	var list []fieldInfo
	for _, s := range m.list() {
		for _, f := range s.currentFields() {
			if f.Type != "string" {
				list = append(list, fieldInfo{f.Name, f.Type})
			}
		}
	}
	return list
}

// Find gets a field and the history its values are in.
func (m *tagManager) Find(name string) (fieldInfo, *history, bool) {
	for _, s := range m.list() {
		for _, f := range s.currentFields() {
			if f.Name == name && f.Type != "string" {
				return fieldInfo{f.Name, f.Type}, &s.hist, true
			}
		}
	}
	return fieldInfo{}, nil, false
}

// tagSource is something running in the background that gets values for one or more tags.
type tagSource struct {
	defs   []TagDef
	cancel context.CancelFunc
	done   chan struct{}
}

// startSource keeps run going until the source is cancelled.
func startSource(defs []TagDef, streams []*tagStream, run func(context.Context) error) *tagSource {
	ctx, cancel := context.WithCancel(context.Background())
	src := &tagSource{defs: defs, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(src.done)
		for {
			err := run(ctx)
			if ctx.Err() != nil {
				return
			}
			for _, s := range streams {
				s.setError(err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(plcRetry):
			}
		}
	}()
	return src
}

// pollTags reads tags from one PLC until the connection fails.
func pollTags(ctx context.Context, defs []TagDef, streams []*tagStream) error {
	c, err := connectPLC(ctx, defs[0].PLC, defs[0].Path)
	if err != nil {
		return err
	}
	defer c.Disconnect()

	known := make([]*gologix.KnownTag, len(defs))
	next := make([]time.Time, len(defs))
	for i := range next {
		next[i] = time.Now()
	}
	poll := func(i int) error {
		if known[i] == nil {
			tag, err := lookupTag(c, defs[i].Tag)
			if err != nil {
				// It may have been added since the list was made.
				if err := c.ListAllTagsWithContext(ctx, 0); err != nil {
					return err
				}
				if tag, err = lookupTag(c, defs[i].Tag); err != nil {
					return err
				}
			}
			if err := streams[i].setType(tag); err != nil {
				return err
			}
			known[i] = &tag
		}
		data, err := readTag(ctx, c, *known[i])
		if err != nil {
			return err
		}
		return streams[i].record(time.Now(), *known[i], data)
	}

	for {
		i := 0
		for j := range next {
			if next[j].Before(next[i]) {
				i = j
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(next[i])):
		}

		err := poll(i)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !c.Connected() {
			return err
		}
		now, rate := time.Now(), defs[i].Rate()
		if err != nil {
			// Something is wrong with this tag only.
			streams[i].setError(err)
			next[i] = now.Add(max(rate, plcRetry))
			continue
		}
		next[i] = next[i].Add(rate)
		if late := now.Sub(next[i]); late > 0 {
			next[i] = next[i].Add(late.Truncate(rate) + rate) // skip what was missed, but stay on schedule
		}
	}
}

// consumeTag receives a produced tag until the connection fails.
func consumeTag(ctx context.Context, srv *gologix.Server, def TagDef, s *tagStream) error {
	c, err := connectPLC(ctx, def.PLC, def.Path)
	if err != nil {
		return err
	}
	defer c.Disconnect()
	tag, err := lookupTag(c, def.Tag)
	if err != nil {
		return err
	}
	if err := s.setType(tag); err != nil {
		return err
	}
	c.KeepAlive() // the data doesn't use this connection, but closing it properly later does

	ctx, cancel := context.WithCancel(ctx)
	sub, err := openConsume(ctx, c, srv, tag, def.Rate())
	if err != nil {
		cancel()
		return err
	}
	defer func() {
		cancel()
		<-sub.Done()
	}()

	err = receive(sub.C, max(2*def.Rate(), time.Second), func(now time.Time, data []byte) error {
		return s.record(now, tag, data)
	})
	if err == nil {
		err = noDataError(tag.Name, sub.Err())
	}
	return err
}

// receive records values until there aren't any more.
//
// Nothing is delivered when the producer has no new data.  As long as the connection is up the last
// value is still the right one, so after hold that is recorded again to not leave a gap.
func receive(values <-chan gologix.ConsumedData, hold time.Duration, record func(time.Time, []byte) error) error {
	var last []byte
	for {
		now := time.Time{}
		select {
		case v, ok := <-values:
			if !ok {
				return nil
			}
			now, last = v.Time, v.Data
		case now = <-time.After(hold):
			if last == nil {
				continue
			}
		}
		if err := record(now, last); err != nil {
			return err
		}
	}
}

// tagSample is all the values of a tag at one time.
type tagSample struct {
	time   time.Time
	values []tagValue
}

// tagStream is what has been recorded of one tag.
type tagStream struct {
	name           string
	hist           history
	change, rotate chan struct{}

	mu     sync.Mutex
	fields []TagField
	err    string
	last   *tagSample
	count  int

	// Only used by the source, or when there is none.
	samples    chan tagSample
	writerStop chan struct{}
	writerDone chan struct{}
}

func newTagStream(def TagDef) *tagStream {
	return &tagStream{
		name:   def.Name,
		fields: def.Fields,
		change: make(chan struct{}, 1),
		rotate: make(chan struct{}, 1),
	}
}

func (s *tagStream) dir(cfg Config) string {
	return filepath.Join(cfg.OutputDir, tagsDir, tagDirName(s.name))
}

// tagDirName makes a tag's name usable for a directory.
func tagDirName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-', r == '.':
			return r
		}
		return '_'
	}, name)
}

func (s *tagStream) setRate(rate time.Duration) {
	s.hist.mu.Lock()
	defer s.hist.mu.Unlock()
	s.hist.gap = max(historyGap, 3*rate)
}

func (s *tagStream) currentFields() []TagField {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fields
}

func (s *tagStream) setError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != err.Error() {
		log.Printf("tags: %s: %v", s.name, err)
	}
	s.err = err.Error()
}

// setType is called whenever a tag's type was looked up, which has to be before anything is recorded.
func (s *tagStream) setType(tag gologix.KnownTag) error {
	fields, err := tagFields(tag, s.name)
	if err != nil {
		return err
	}
	if !slices.Equal(fields, s.currentFields()) {
		log.Printf("tags: the type of %s changed", s.name)
		s.stopWriter()
		s.mu.Lock()
		s.fields = fields
		s.mu.Unlock()
		err := UpdateTags(func(defs []TagDef) ([]TagDef, error) {
			for i := range defs {
				if defs[i].Name == s.name {
					defs[i].Fields = fields
				}
			}
			return defs, nil
		})
		if err != nil {
			log.Printf("tags: could not save the new type of %s: %v", s.name, err)
		}
	}
	if s.samples == nil {
		s.samples = make(chan tagSample, 1024)
		s.writerStop = make(chan struct{})
		s.writerDone = make(chan struct{})
		go s.write(s.samples, s.writerStop, s.writerDone, fields)
	}
	return nil
}

func (s *tagStream) record(now time.Time, tag gologix.KnownTag, data []byte) error {
	values, err := decodeTag(tag, s.name, data)
	if err != nil {
		return err
	}
	fields := s.currentFields()
	if len(values) != len(fields) {
		return fmt.Errorf("%s doesn't match its type", tag.Name)
	}
	sample := tagSample{now, values}
	cfg := GetConfig()
	s.hist.addRow(now, cfg, historyFields(fields), func(i int) float32 { return toFloat(parquetValue(values[i].value)) })
	select {
	case s.samples <- sample:
	default:
		log.Printf("tags: %s: buffer full, dropping sample", s.name)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != "" {
		log.Printf("tags: %s: recording again", s.name)
	}
	s.err = ""
	s.last = &sample
	s.count++
	return nil
}

func historyFields(fields []TagField) []FieldDef {
	defs := make([]FieldDef, len(fields))
	for i, f := range fields {
		defs[i] = FieldDef{Name: f.Name, Type: f.Type}
	}
	return defs
}

// stopWriter finishes the file.  Nothing can be recorded until the next setType.
func (s *tagStream) stopWriter() {
	if s.samples == nil {
		return
	}
	close(s.writerStop)
	close(s.samples)
	<-s.writerDone
	s.samples = nil
}

// write puts samples in files until it is stopped and has written all of them.
func (s *tagStream) write(samples <-chan tagSample, stop <-chan struct{}, done chan<- struct{}, fields []TagField) {
	defer close(done)
	var first []tagSample
	for {
		// Don't leave empty files behind while there is nothing to record.
		if len(first) == 0 {
			sample, ok := <-samples
			if !ok {
				return
			}
			first = []tagSample{sample}
		}
		cfg := GetConfig()
		finished := recording[tagSample]{
			dir:    s.dir(cfg),
			fields: fields,
			ch:     samples,
			change: s.change,
			rotate: s.rotate,
			stop:   stop,
			row:    tagRow,
			first:  &first,
		}.writeFile(cfg)
		cleanupDataDir(cfg)
		if finished {
			return
		}
	}
}

func tagRow(sample tagSample, colMap map[string]int, numCols int) parquet.Row {
	row := make(parquet.Row, numCols)
	ts := colMap["prevTimestamp"]
	row[ts] = parquet.Int64Value(sample.time.UnixNano()).Level(0, 0, ts)
	for _, v := range sample.values {
		if i, ok := colMap[v.name]; ok {
			row[i] = parquetValue(v.value).Level(0, 0, i)
		}
	}
	return row
}
