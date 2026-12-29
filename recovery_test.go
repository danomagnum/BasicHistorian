package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	parquet "github.com/parquet-go/parquet-go"
)

var recoveryFields = []TagField{{"S", "string"}, {"D", "lreal"}, {"B", "bool"}, {"I", "dint"}, {"U", "ulint"}}

// crash writes rows a second apart and leaves the files the way a crash would, with only the first
// saved rows flushed.
func crash(t *testing.T, dir string, start time.Time, rows, saved int) string {
	t.Helper()
	schema, colMap, err := buildSchema(recoveryFields)
	if err != nil {
		t.Fatal(err)
	}
	out, err := openDataFile(dir, schema, recoveryFields, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		sample := tagSample{start.Add(time.Duration(i) * time.Second), []tagValue{
			{"S", string(rune('a' + i%26))}, {"D", float64(i) / 4}, {"B", i%2 == 1}, {"I", int32(-i)}, {"U", uint64(i)}}}
		if err := out.write(tagRow(sample, colMap, len(schema.Columns()))); err != nil {
			t.Fatal(err)
		}
		if i == saved-1 {
			if err := out.flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	out.f.Close()
	out.recovery.f.Close()
	openFiles.Delete(out.f.Name())
	return out.f.Name()
}

func readAll(t *testing.T, path string) []parquet.Row {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]parquet.Row, f.NumRows()+1)
	n, _ := parquet.NewReader(f).ReadRows(rows)
	return rows[:n]
}

func files(dir string) (names []string) {
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestRecoverAfterCrash(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-time.Hour).Truncate(time.Second)
	path := crash(t, dir, start, 100, 80)
	if _, complete := countRows(path); complete {
		t.Fatal("the file was finished, so this doesn't test anything")
	}

	// Not while it is being written.
	openFiles.Store(path, true)
	recoverDir(dir)
	openFiles.Delete(path)
	if len(files(dir)) != 2 {
		t.Fatalf("touched a file that is open: %v", files(dir))
	}

	recoverDir(dir)
	rows := readAll(t, path)
	if len(rows) != 80 || len(files(dir)) != 1 {
		t.Fatalf("got %d rows, files %v", len(rows), files(dir))
	}
	_, colMap, _ := buildSchema(recoveryFields)
	for i, row := range rows {
		if row[colMap["S"]].String() != string(rune('a'+i%26)) || row[colMap["D"]].Double() != float64(i)/4 ||
			row[colMap["B"]].Boolean() != (i%2 == 1) || row[colMap["I"]].Int32() != int32(-i) || row[colMap["U"]].Uint64() != uint64(i) ||
			row[colMap["prevTimestamp"]].Int64() != start.Add(time.Duration(i)*time.Second).UnixNano() {
			t.Fatalf("row %d is wrong: %v", i, row)
		}
	}
	if info, _ := os.Stat(path); !info.ModTime().Equal(start.Add(79 * time.Second)) {
		t.Errorf("file is from %v", info.ModTime())
	}
}

func TestRecoverDamagedFiles(t *testing.T) {
	start := time.Now().Add(-time.Hour)
	change := func(change func([]byte) []byte) (string, string) {
		dir := t.TempDir()
		path := crash(t, dir, start, 20, 10)
		data, _ := os.ReadFile(path + recoveryExt)
		if err := os.WriteFile(path+recoveryExt, change(data), 0644); err != nil {
			t.Fatal(err)
		}
		recoverDir(dir)
		return dir, path
	}
	// Half of another block at the end, from a crash in the middle of writing it.
	_, path := change(func(b []byte) []byte { return append(b, 200, 0, 0, 0, 1, 2, 3, 4, 5) })
	if n := len(readAll(t, path)); n != 10 {
		t.Errorf("got %d rows before the bad end", n)
	}
	// Crashed before anything was saved.
	if dir, _ := change(func(b []byte) []byte { return nil }); len(files(dir)) != 0 {
		t.Errorf("left %v", files(dir))
	}
	// Kept for someone to look at, but not tried again.
	if dir, path := change(func(b []byte) []byte { b[10] ^= 0xFF; return b }); len(files(dir)) != 2 || filepath.Base(path)+".damaged" != files(dir)[1] {
		t.Errorf("left %v", files(dir))
	}
}

// A file that was finished has everything, while its recovery file can be behind.
func TestRecoverKeepsFinishedFile(t *testing.T) {
	dir := t.TempDir()
	path := crash(t, dir, time.Now(), 20, 10)
	old, _ := os.ReadFile(path + recoveryExt)
	recoverDir(dir)
	full, _ := os.ReadFile(path)
	head, _ := createRecoveryFile(path, recoveryFields) // no samples in it
	head.f.Close()
	recoverDir(dir)
	if now, _ := os.ReadFile(path); !bytes.Equal(now, full) || len(files(dir)) != 1 || len(old) == 0 {
		t.Errorf("changed a finished file, left %v", files(dir))
	}
}

func TestGraphsAfterCrashShowTheDowntime(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(dir)
	now := time.Now().Truncate(time.Second)
	crash(t, dir, now.Add(-10*time.Minute), 300, 300) // the last one is 5 minutes ago
	fields := historyFields([]TagField{{"I", "dint"}})

	var h history
	h.addRow(now, cfg, fields, func(int) float32 { return 5 }) // recorded since the restart
	h.preload(cfg, fields, dir)
	pts, err := h.Query("I", now.Add(-time.Hour), now.Add(time.Second), 5000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(pts) != 302 {
		t.Fatalf("got %d points", len(pts))
	}
	if last := pts[299]; last.T != now.Add(-10*time.Minute+299*time.Second).UnixMilli() || *last.V != -299 {
		t.Errorf("last point before the crash is %v", last)
	}
	if pts[300].V != nil || pts[301].T != now.UnixMilli() {
		t.Errorf("the downtime isn't a gap: %v %v", pts[300], pts[301])
	}
}

func TestStopWithoutOutputDir(t *testing.T) {
	cfg := defaults()
	withConfig(t, cfg)
	if err := os.WriteFile(cfg.OutputDir, nil, 0644); err != nil { // can't be a directory now
		t.Fatal(err)
	}
	s := newTagStream(TagDef{Name: "A"})
	tag := atomicTag("A", 0xC4)
	if err := s.setType(tag); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if err := s.record(time.Now(), tag, make([]byte, 4)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	begin := time.Now()
	s.stopWriter()
	if d := time.Since(begin); d > time.Second {
		t.Errorf("took %v to stop", d)
	}
}

func TestStopWritesWhatIsWaiting(t *testing.T) {
	cfg := defaults()
	withConfig(t, cfg)
	s := newTagStream(TagDef{Name: "A"})
	tag := atomicTag("A", 0xC4)
	if err := s.setType(tag); err != nil {
		t.Fatal(err)
	}
	for range 500 {
		if err := s.record(time.Now(), tag, make([]byte, 4)); err != nil {
			t.Fatal(err)
		}
	}
	s.stopWriter()
	names := files(s.dir(cfg))
	if len(names) != 1 {
		t.Fatalf("left %v", names)
	}
	if n := len(readAll(t, filepath.Join(s.dir(cfg), names[0]))); n != 500 {
		t.Errorf("wrote %d samples", n)
	}
}
