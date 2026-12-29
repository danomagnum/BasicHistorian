package main

import (
	"encoding/binary"
	"math"
	"os"
	"testing"
	"time"
)

func testConfig(dir string) Config {
	cfg := defaults()
	cfg.OutputDir = dir
	cfg.HistoryHours = 1
	cfg.Fields = []FieldDef{
		{Name: "Temp", Type: "real", Offset: 0},
		{Name: "On", Type: "bool", Offset: 4, BitPos: 1},
	}
	return cfg
}

func frame(temp float32, on bool) (raw [496]byte) {
	binary.LittleEndian.PutUint32(raw[:], math.Float32bits(temp))
	if on {
		raw[4] = 2
	}
	return raw
}

func add(h *history, cfg Config, t time.Time, temp float32) {
	raw := frame(temp, true)
	h.Add(t, raw[:], cfg)
}

func TestHistoryKeepsOneSamplePerSecondAndTrims(t *testing.T) {
	var h history
	cfg := testConfig("")
	start := time.Unix(1_800_000_000, 0)
	for i := range 2 * 3600 * 10 { // two hours at 10 Hz
		add(&h, cfg, start.Add(time.Duration(i)*100*time.Millisecond), float32(i))
	}
	if n := len(h.times); n < 3600 || n > 3600+600 {
		t.Errorf("expected about an hour of samples, got %d", n)
	}
	for i := range h.vals {
		if len(h.vals[i]) != len(h.times) {
			t.Errorf("column %d has %d values for %d times", i, len(h.vals[i]), len(h.times))
		}
	}
}

func TestQueryKeepsSpikesAndShowsGaps(t *testing.T) {
	var h history
	cfg := testConfig("")
	start := time.Unix(1_800_000_000, 0)
	for i := range 1000 {
		if i >= 500 && i < 600 {
			continue
		}
		v := float32(10)
		if i == 333 {
			v = 99
		}
		add(&h, cfg, start.Add(time.Duration(i)*time.Second), v)
	}
	pts, err := h.Query("Temp", start, start.Add(1000*time.Second), 20, 0)
	if err != nil {
		t.Fatal(err)
	}
	spike, gaps := false, 0
	for i, p := range pts {
		if p.V == nil {
			gaps++
		} else if *p.V == 99 {
			spike = true
		}
		if i > 0 && p.T < pts[i-1].T {
			t.Errorf("points out of order at %d", i)
		}
	}
	if !spike || gaps != 1 || len(pts) > 50 {
		t.Errorf("spike=%v gaps=%d points=%d", spike, gaps, len(pts))
	}
	if _, err := h.Query("Nope", start, start, 20, 0); err == nil {
		t.Error("expected an error for an unknown field")
	}
}

func TestClockSetBackAndFieldChange(t *testing.T) {
	var h history
	cfg := testConfig("")
	start := time.Unix(1_800_000_000, 0)
	for i := range 100 {
		add(&h, cfg, start.Add(time.Duration(i)*time.Second), 1)
	}
	cfg.Fields = append([]FieldDef{{Name: "New", Type: "bool", Offset: 4}}, cfg.Fields...)
	add(&h, cfg, start.Add(50*time.Second+time.Millisecond), 7)
	if n := len(h.times); n != 51 && n != 52 {
		t.Errorf("got %d samples after clock change", n)
	}
	if h.vals[1][0] != 1 || !math.IsNaN(float64(h.vals[0][0])) {
		t.Errorf("history not carried over to the new field list: %v %v", h.vals[1][0], h.vals[0][0])
	}
}

// Goes through the real file writer so the reader can't drift away from it.
func TestPreloadFromRecordedFile(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	ch := make(chan [496]byte, 1)
	done := make(chan bool)
	go func() { done <- writeFile(ch, cfg) }()
	ch <- frame(12.5, true)
	time.Sleep(1100 * time.Millisecond)
	ch <- frame(13.5, false)
	close(ch)
	<-done
	if err := os.WriteFile(dir+"/broken.parquet", []byte("not finished"), 0644); err != nil {
		t.Fatal(err)
	}

	var h history
	add(&h, cfg, time.Now().Add(2*time.Second), 20) // arrived while loading
	h.preload(cfg, cfg.Fields, cfg.OutputDir)
	if len(h.times) != 3 {
		t.Fatalf("expected 3 samples, got %d", len(h.times))
	}
	if h.vals[0][0] != 12.5 || h.vals[0][1] != 13.5 || h.vals[0][2] != 20 || h.vals[1][0] != 1 || h.vals[1][1] != 0 {
		t.Errorf("wrong values: %v", h.vals)
	}
}

func TestQueryAverage(t *testing.T) {
	var h history
	cfg := testConfig("")
	start := time.Unix(1_800_000_000, 0)
	for i := range 300 {
		if i >= 200 && i < 250 {
			continue
		}
		v := float32(i % 2 * 10) // averages to 5
		if i >= 250 {
			v = 100
		}
		add(&h, cfg, start.Add(time.Duration(i)*time.Second), v)
	}
	// Starting after the first minute, the very first average should already be a full one.
	pts, err := h.Query("Temp", start.Add(100*time.Second), start.Add(300*time.Second), 1000, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != 151 { // one for each second plus the gap
		t.Errorf("got %d points", len(pts))
	}
	for i, p := range pts {
		want := 5.0
		if i > 100 {
			want = 100 // nothing from before the gap
		}
		if i == 100 {
			if p.V != nil {
				t.Errorf("no gap")
			}
		} else if p.V == nil || math.Abs(*p.V-want) > 1e-9 {
			t.Errorf("point %d is wrong, expected %g", i, want)
		}
	}
}
