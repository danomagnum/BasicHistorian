package main

import (
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

var cleanupMu sync.Mutex

// cleanupDataDir removes the oldest parquet files when either the total size exceeds
// cfg.MaxTotalSizeBytes or there are more than cfg.MaxFileCount.  Every recorded tag has files of
// its own, so the count is for each of them, but the size is for everything together.
// Limits set to 0 are skipped.
func cleanupDataDir(cfg Config) {
	if cfg.MaxTotalSizeBytes <= 0 && cfg.MaxFileCount <= 0 {
		return
	}
	cleanupMu.Lock()
	defer cleanupMu.Unlock()

	type fileInfo struct {
		path    string
		size    int64
		modTime int64 // unix nano for sorting
	}
	remove := func(f fileInfo) bool {
		if err := os.Remove(f.path); err != nil {
			log.Printf("cleanup: remove %q: %v", f.path, err)
			return false
		}
		log.Printf("cleanup: removed %s (%s)", f.path, fmtSize(f.size))
		return true
	}
	// Oldest first so we delete from the front.
	byAge := func(a, b fileInfo) int {
		switch {
		case a.modTime < b.modTime:
			return -1
		case a.modTime > b.modTime:
			return 1
		}
		return 0
	}

	var all []fileInfo
	for _, dir := range dataDirs(cfg) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			log.Printf("cleanup: readdir %q: %v", dir, err)
			continue
		}
		var files []fileInfo
		for _, e := range entries {
			if e.IsDir() || filepath.Ext(e.Name()) != ".parquet" {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			files = append(files, fileInfo{
				path:    filepath.Join(dir, e.Name()),
				size:    info.Size(),
				modTime: info.ModTime().UnixNano(),
			})
		}
		slices.SortFunc(files, byAge)
		for cfg.MaxFileCount > 0 && len(files) > cfg.MaxFileCount {
			remove(files[0])
			files = files[1:]
		}
		all = append(all, files...)
	}

	slices.SortFunc(all, byAge)
	var totalSize int64
	for _, f := range all {
		totalSize += f.size
	}
	for cfg.MaxTotalSizeBytes > 0 && totalSize > cfg.MaxTotalSizeBytes && len(all) > 0 {
		if remove(all[0]) {
			totalSize -= all[0].size
		}
		all = all[1:]
	}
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
