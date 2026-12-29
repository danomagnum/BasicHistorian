package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestPurgeTakesOldLeftoversAlong(t *testing.T) {
	setup := func(t *testing.T) (dir, tag string) {
		dir = t.TempDir()
		tag = filepath.Join(dir, tagsDir, "A")
		os.MkdirAll(tag, 0755)
		for path, minute := range map[string]int{
			"0.parquet.damaged": 0, "1.parquet": 1, "1.parquet.recovery": 2, // newer, but it belongs to 1.parquet
			"3.parquet.recovery": 3, "4.parquet": 4, "5.parquet.damaged": 5, "6.parquet": 6, "7.parquet": 7,
			"notes.damaged":             0, // not one of ours
			"tags/A/0.parquet.recovery": 0, "tags/A/8.parquet": 8, "tags/A/9.parquet.damaged": 9,
		} {
			path = filepath.Join(dir, path)
			os.WriteFile(path, make([]byte, 10), 0644)
			when := time.Now().Add(time.Duration(minute-60) * time.Minute)
			os.Chtimes(path, when, when)
		}
		return dir, tag
	}
	check := func(t *testing.T, dir string, want ...string) {
		t.Helper()
		got := slices.DeleteFunc(files(dir), func(n string) bool { return n == tagsDir || n == "notes.damaged" })
		if !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", filepath.Base(dir), got, want)
		}
	}

	t.Run("nothing purged", func(t *testing.T) {
		dir, tag := setup(t)
		cleanupDataDir(Config{OutputDir: dir, MaxFileCount: 4, MaxTotalSizeBytes: 50})
		if len(files(dir)) != 10 || len(files(tag)) != 3 {
			t.Errorf("left %v and %v", files(dir), files(tag))
		}
	})
	t.Run("count", func(t *testing.T) {
		dir, tag := setup(t)
		cleanupDataDir(Config{OutputDir: dir, MaxFileCount: 2})
		check(t, dir, "5.parquet.damaged", "6.parquet", "7.parquet")
		check(t, tag, "0.parquet.recovery", "8.parquet", "9.parquet.damaged") // it has a count of its own
	})
	t.Run("size", func(t *testing.T) {
		dir, tag := setup(t)
		cleanupDataDir(Config{OutputDir: dir, MaxTotalSizeBytes: 40})
		check(t, dir, "3.parquet.recovery", "4.parquet", "5.parquet.damaged", "6.parquet", "7.parquet")
		check(t, tag, "8.parquet", "9.parquet.damaged")
	})
	t.Run("open files", func(t *testing.T) {
		dir, _ := setup(t)
		open := filepath.Join(dir, "1.parquet")
		openFiles.Store(open, true)
		defer openFiles.Delete(open)
		cleanupDataDir(Config{OutputDir: dir, MaxFileCount: 2})
		check(t, dir, "1.parquet", "1.parquet.recovery", "7.parquet")
	})
}
