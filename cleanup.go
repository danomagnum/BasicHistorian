package main

import (
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

var cleanupMu sync.Mutex

// cleanupDataDir removes the oldest parquet files when either the total size exceeds
// cfg.MaxTotalSizeBytes or there are more than cfg.MaxFileCount.  Every recorded tag has files of
// its own, so the count is for each of them, but the size is for everything together.
// Limits set to 0 are skipped.
//
// Recovery and damaged files that are older than a removed file go with it.  Files that are still
// being written are never removed.
func cleanupDataDir(cfg Config) {
	if cfg.MaxTotalSizeBytes <= 0 && cfg.MaxFileCount <= 0 {
		return
	}
	cleanupMu.Lock()
	defer cleanupMu.Unlock()

	var all, allLeftovers []dataFileInfo
	for _, dir := range dataDirs(cfg) {
		files, leftovers, err := listDataDir(dir)
		if err != nil {
			log.Printf("cleanup: readdir %q: %v", dir, err)
			continue
		}
		if cfg.MaxFileCount > 0 {
			extra := int64(len(files) - cfg.MaxFileCount)
			files, leftovers = purge(files, leftovers, extra, func(dataFileInfo) int64 { return 1 })
		}
		all = append(all, files...)
		allLeftovers = append(allLeftovers, leftovers...)
	}

	if cfg.MaxTotalSizeBytes > 0 {
		size := func(f dataFileInfo) int64 { return f.size }
		extra := -cfg.MaxTotalSizeBytes
		for _, f := range all {
			extra += f.size
		}
		purge(all, allLeftovers, extra, size)
	}
}

type dataFileInfo struct {
	path    string
	size    int64
	modTime time.Time
}

func (f dataFileInfo) remove() bool {
	if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
		log.Printf("cleanup: remove %q: %v", f.path, err)
		return false
	}
	log.Printf("cleanup: removed %s (%s)", f.path, fmtSize(f.size))
	return true
}

// leftoverExts are what a crash can leave behind next to a parquet file.
var leftoverExts = []string{recoveryExt, damagedExt, tempExt}

// parquetPath gets the parquet file that a file belongs to.
func parquetPath(path string) string {
	if slices.Contains(leftoverExts, filepath.Ext(path)) {
		return strings.TrimSuffix(path, filepath.Ext(path))
	}
	return path
}

// listDataDir gets the parquet files in a directory, and what crashes left behind there.
func listDataDir(dir string) (files, leftovers []dataFileInfo, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, e := range entries {
		path := filepath.Join(dir, e.Name())
		if e.IsDir() || filepath.Ext(parquetPath(path)) != ".parquet" {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		f := dataFileInfo{path, info.Size(), info.ModTime()}
		if parquetPath(path) == path {
			files = append(files, f)
		} else {
			leftovers = append(leftovers, f)
		}
	}
	return files, leftovers, nil
}

// purge removes the oldest files until their amounts add up to extra, along with the leftovers that
// belong to them or are older.  It returns what still exists.
func purge(files, leftovers []dataFileInfo, extra int64, amount func(dataFileInfo) int64) (_, _ []dataFileInfo) {
	files = slices.Clone(files)
	slices.SortFunc(files, func(a, b dataFileInfo) int { return a.modTime.Compare(b.modTime) })
	isOpen := func(f dataFileInfo) bool {
		_, open := openFiles.Load(parquetPath(f.path))
		return open
	}

	var newest time.Time // of the removed files
	removed := map[string]bool{}
	files = slices.DeleteFunc(files, func(f dataFileInfo) bool {
		if extra <= 0 || isOpen(f) || !f.remove() {
			return false
		}
		extra -= amount(f)
		newest = f.modTime
		removed[f.path] = true
		return true
	})
	if len(removed) > 0 {
		leftovers = slices.DeleteFunc(slices.Clone(leftovers), func(f dataFileInfo) bool {
			old := f.modTime.Before(newest) || removed[parquetPath(f.path)]
			return old && !isOpen(f) && f.remove()
		})
	}
	return files, leftovers
}

// dataDirs lists the directories with recorded files: the IO data, then every tag, including ones
// that aren't being recorded anymore.
func dataDirs(cfg Config) []string {
	dirs := []string{cfg.OutputDir}
	entries, _ := os.ReadDir(filepath.Join(cfg.OutputDir, tagsDir)) // not there until a tag is added
	for _, e := range entries {
		if e.IsDir() {
			dirs = append(dirs, filepath.Join(cfg.OutputDir, tagsDir, e.Name()))
		}
	}
	return dirs
}
