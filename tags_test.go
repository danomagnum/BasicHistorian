package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/danomagnum/gologix"
	"github.com/parquet-go/parquet-go"
)

func atomicTag(name string, typ gologix.CIPType, dims ...int) gologix.KnownTag {
	tag := gologix.KnownTag{Name: name, Array_Order: dims}
	tag.Info.Type = typ
	return tag
}

// withConfig sets the configuration for one test, without touching the real file.
func withConfig(t *testing.T, cfg Config) {
	t.Helper()
	t.Chdir(t.TempDir())
	old := current
	current = cfg
	t.Cleanup(func() { current = old })
}

func TestFlattenNamesEveryValue(t *testing.T) {
	got := flatten(nil, "T", map[string]any{
		"b": []map[string]any{{"x": int32(1)}, {"x": int32(2)}},
		"a": map[string]any{"s": "hi", "on": []bool{true}},
	})
	want := []tagValue{{"T.a.on[0]", true}, {"T.a.s", "hi"}, {"T.b[0].x", int32(1)}, {"T.b[1].x", int32(2)}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestTagFields(t *testing.T) {
	fields, err := tagFields(atomicTag("Speeds", gologix.CIPTypeREAL, 2), "Wind")
	if want := []TagField{{"Wind[0]", "real"}, {"Wind[1]", "real"}}; err != nil || !slices.Equal(fields, want) {
		t.Errorf("got %v, %v", fields, err)
	}
	fields, err = tagFields(atomicTag("On", gologix.CIPTypeBOOL), "On")
	if want := []TagField{{"On", "bool"}}; err != nil || !slices.Equal(fields, want) {
		t.Errorf("got %v, %v", fields, err)
	}
	if _, err := tagFields(atomicTag("Big", gologix.CIPTypeDINT, maxTagFields+1), "Big"); err == nil {
		t.Error("no error for a tag that is too big")
	}
	if _, err := tagFields(atomicTag("Odd", 0x42), "Odd"); err == nil {
		t.Error("no error for an unknown type")
	}
}

// Every type has to survive being written to a file and loaded back for the graphs.
func TestRecordTagToFileAndBack(t *testing.T) {
	cfg := defaults()
	withConfig(t, cfg)
	types := []struct {
		typ   gologix.CIPType
		value any
		want  float32
	}{
		{gologix.CIPTypeBOOL, true, 1},
		{gologix.CIPTypeSINT, int8(-3), -3},
		{gologix.CIPTypeINT, int16(-300), -300},
		{gologix.CIPTypeDINT, int32(-70000), -70000},
		{gologix.CIPTypeLINT, int64(-1 << 40), -1 << 40},
		{gologix.CIPTypeUSINT, uint8(200), 200},
		{gologix.CIPTypeUINT, uint16(60000), 60000},
		{gologix.CIPTypeUDINT, uint32(1 << 31), 1 << 31},
		{gologix.CIPTypeULINT, uint64(1 << 40), 1 << 40},
		{gologix.CIPTypeREAL, float32(1.5), 1.5},
		{gologix.CIPTypeLREAL, 2.5, 2.5},
	}
	for i, tt := range types {
		name := fmt.Sprintf("program:P.Tag%d", i)
		s := newTagStream(TagDef{Name: name})
		tag := atomicTag("x", tt.typ)
		if err := s.setType(tag); err != nil {
			t.Fatal(err)
		}
		var data bytes.Buffer
		binary.Write(&data, binary.LittleEndian, tt.value)
		if err := s.record(time.Now(), tag, data.Bytes()); err != nil {
			t.Fatal(err)
		}
		s.stopWriter()

		loaded := history{}
		loaded.preload(cfg, historyFields(s.fields), s.dir(cfg))
		for _, h := range []*history{&s.hist, &loaded} {
			if len(h.vals) != 1 || len(h.vals[0]) != 1 || h.vals[0][0] != tt.want {
				t.Errorf("%T: got %v, want %v", tt.value, h.vals, tt.want)
			}
		}
	}
	// None of that belongs to the IO data.
	if files := recentFiles(cfg.OutputDir, time.Time{}); len(files) != 0 {
		t.Errorf("tag files mixed up with the IO data: %v", files)
	}
}

func TestTypeChangeStartsANewFile(t *testing.T) {
	cfg := defaults()
	cfg.Tags = []TagDef{{Name: "A", Mode: modePoll, RateMs: 1000}, {Name: "B"}}
	withConfig(t, cfg)
	s := newTagStream(cfg.Tags[0])
	for _, tag := range []gologix.KnownTag{atomicTag("A", gologix.CIPTypeDINT), atomicTag("A", gologix.CIPTypeREAL, 2)} {
		if err := s.setType(tag); err != nil {
			t.Fatal(err)
		}
		if err := s.record(time.Now(), tag, make([]byte, tag.DataSize())); err != nil {
			t.Fatal(err)
		}
	}
	s.stopWriter()
	files, _ := filepath.Glob(filepath.Join(s.dir(cfg), "*.parquet"))
	if len(files) != 2 {
		t.Fatalf("expected 2 files, got %v", files)
	}
	for _, file := range files {
		f, _ := os.Open(file)
		defer f.Close()
		info, _ := f.Stat()
		pf, err := parquet.OpenFile(f, info.Size())
		if err != nil || pf.NumRows() != 1 {
			t.Errorf("%s: %v", file, err)
		}
	}
	// The new type is saved, and only for that tag.
	if got := GetConfig().Tags; len(got[0].Fields) != 2 || got[0].Fields[0].Name != "A[0]" || got[1].Fields != nil {
		t.Errorf("saved %v", got)
	}
}

func TestReceiveHoldsTheLastValue(t *testing.T) {
	values := make(chan gologix.ConsumedData, 1)
	values <- gologix.ConsumedData{Time: time.Now(), Data: []byte{1}}
	var got []byte
	stop := errors.New("enough")
	err := receive(values, 5*time.Millisecond, func(now time.Time, data []byte) error {
		if now.IsZero() {
			t.Error("no time")
		}
		if got = append(got, data[0]); len(got) == 5 {
			return stop
		}
		if len(got) == 3 {
			values <- gologix.ConsumedData{Time: time.Now(), Data: []byte{2}}
		}
		return nil
	})
	if err != stop {
		t.Fatalf("ended with %v", err)
	}
	if !slices.Equal(got, []byte{1, 1, 1, 2, 2}) {
		t.Errorf("got %v", got)
	}
}

func TestCheckTagName(t *testing.T) {
	cfg := Config{
		Fields: []FieldDef{{Name: "Temp"}, {Name: "U.x"}},
		Tags:   []TagDef{{Name: "program:A.B", Fields: []TagField{{Name: "program:A.B"}}}},
	}
	tests := []struct {
		name   string
		fields []TagField
		ok     bool
	}{
		{"New", nil, true},
		{"Temp", nil, false},
		{"U", []TagField{{Name: "U.x"}}, false},
		{"program:A.B", nil, false},
		{"PROGRAM_a.b", nil, false}, // same directory
		{"..", nil, false},
		{"", nil, true}, // replaced by the tag's name before it gets here
		{"prevTimestamp", nil, false},
	}
	for _, tt := range tests {
		if err := checkTagName(TagDef{Name: tt.name, Fields: tt.fields}, cfg); (err == nil) != tt.ok {
			t.Errorf("%q: %v", tt.name, err)
		}
	}
}

func TestSavingSettingsKeepsTags(t *testing.T) {
	cfg := defaults()
	cfg.Tags = []TagDef{{Name: "A"}}
	withConfig(t, cfg)
	if err := SaveConfig(defaults()); err != nil {
		t.Fatal(err)
	}
	<-ChangeCh
	if err := LoadConfig(); err != nil || len(GetConfig().Tags) != 1 {
		t.Errorf("tags are gone: %v", err)
	}
}

func TestCleanupCountsEachTagSeparately(t *testing.T) {
	cfg := Config{OutputDir: t.TempDir(), MaxFileCount: 2}
	make3 := func(dir string, age time.Duration) {
		os.MkdirAll(dir, 0755)
		for i := range 3 {
			name := filepath.Join(dir, fmt.Sprintf("data_%d.parquet", i))
			os.WriteFile(name, make([]byte, 10), 0644)
			when := time.Now().Add(time.Duration(i)*time.Second - age)
			os.Chtimes(name, when, when)
		}
	}
	make3(cfg.OutputDir, time.Hour)
	make3(filepath.Join(cfg.OutputDir, tagsDir, "A"), 2*time.Hour)
	left := func(dir string) (names []string) {
		files, _ := filepath.Glob(filepath.Join(dir, "*.parquet"))
		for _, f := range files {
			names = append(names, filepath.Base(f))
		}
		return names
	}
	cleanupDataDir(cfg)
	for _, dir := range dataDirs(cfg) {
		if got := left(dir); !slices.Equal(got, []string{"data_1.parquet", "data_2.parquet"}) {
			t.Errorf("%s: %v left", dir, got)
		}
	}
	// The size is for everything together, oldest first.
	cfg.MaxTotalSizeBytes = 30
	cleanupDataDir(cfg)
	if io, tag := left(cfg.OutputDir), left(filepath.Join(cfg.OutputDir, tagsDir, "A")); len(io) != 2 || len(tag) != 1 {
		t.Errorf("left %v and %v", io, tag)
	}
}
