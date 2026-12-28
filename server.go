package main

import (
	"embed"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

//go:embed templates/*.html
var templateFS embed.FS

var tmpl = template.Must(template.ParseFS(templateFS, "templates/*.html"))

type fileEntry struct {
	Name    string
	Size    string
	ModTime string
}

type pageData struct {
	Config  Config
	Files   []fileEntry
	Message string
}

// serveWeb starts the HTTP server on addr (e.g. ":8080"). Blocks until error.
func serveWeb(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", handleIndex)
	mux.HandleFunc("POST /config", handleSaveConfig)
	mux.HandleFunc("POST /rotate", handleRotate)
	mux.HandleFunc("GET /tags", handleTagsPage)
	mux.HandleFunc("GET /api/tags", handleTagStatus)
	mux.HandleFunc("GET /api/plctags", handleListPLCTags)
	mux.HandleFunc("POST /api/tags/add", handleAddTag)
	mux.HandleFunc("POST /api/tags/rate", handleTagRate)
	mux.HandleFunc("POST /api/tags/remove", handleRemoveTag)
	mux.HandleFunc("GET /graph", handleGraph)
	mux.HandleFunc("GET /api/fields", handleFields)
	mux.HandleFunc("GET /api/data", handleData)
	log.Printf("web: listening on %s", addr)
	return http.ListenAndServe(addr, mux)
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	msg := r.URL.Query().Get("saved")
	pd := buildPageData(msg)
	if err := tmpl.ExecuteTemplate(w, "index.html", pd); err != nil {
		log.Printf("web: template error: %v", err)
	}
}

func handleRotate(w http.ResponseWriter, r *http.Request) {
	select {
	case RotateCh <- struct{}{}:
	default:
	}
	tags.Rotate()
	http.Redirect(w, r, "/?saved=rotated", http.StatusSeeOther)
}

func handleSaveConfig(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}

	names := r.Form["fields_name"]
	types := r.Form["fields_type"]
	offsets := r.Form["fields_offset"]
	bitpos := r.Form["fields_bitpos"]

	n := len(names)
	if len(types) < n {
		n = len(types)
	}
	if len(offsets) < n {
		n = len(offsets)
	}

	fields := make([]FieldDef, 0, n)
	for i := 0; i < n; i++ {
		name := names[i]
		if name == "" {
			continue
		}
		off, err := strconv.Atoi(offsets[i])
		if err != nil {
			off = 0
		}
		bp := 0
		if i < len(bitpos) {
			bp, err = strconv.Atoi(bitpos[i])
			if err != nil || bp < 0 || bp > 7 {
				bp = 0
			}
		}
		fields = append(fields, FieldDef{
			Name:   name,
			Type:   types[i],
			Offset: off,
			BitPos: bp,
		})
	}

	maxSize, err := strconv.ParseInt(r.FormValue("max_file_size"), 10, 64)
	if err != nil || maxSize <= 0 {
		maxSize = 100 * 1024 * 1024
	}

	rotateHours, err := strconv.ParseFloat(r.FormValue("rotate_interval_hours"), 64)
	if err != nil || rotateHours < 0 {
		rotateHours = 24
	}

	maxTotalSize, err := strconv.ParseInt(r.FormValue("max_total_size"), 10, 64)
	if err != nil || maxTotalSize < 0 {
		maxTotalSize = 0
	}

	maxFileCount, err := strconv.Atoi(r.FormValue("max_file_count"))
	if err != nil || maxFileCount < 0 {
		maxFileCount = 0
	}

	flushSecs, err := strconv.ParseFloat(r.FormValue("flush_interval_seconds"), 64)
	if err != nil || flushSecs < 0 {
		flushSecs = 60
	}

	historyHours, err := strconv.ParseFloat(r.FormValue("history_hours"), 64)
	if err != nil || !(historyHours >= 0) {
		historyHours = defaultHistoryHours
	}
	historyHours = min(historyHours, 24*31)

	rotateBase := r.FormValue("rotate_base_time")
	if rotateBase == "" {
		rotateBase = "00:00"
	}
	// Normalise: re-format so the stored value is always canonical "HH:MM".
	bh, bm := parseBaseTime(rotateBase)
	rotateBase = fmt.Sprintf("%02d:%02d", bh, bm)

	outputDir := r.FormValue("output_dir")
	if outputDir == "" {
		outputDir = "data"
	}

	cfg := Config{
		Fields:               fields,
		MaxFileSizeBytes:     maxSize,
		OutputDir:            outputDir,
		RotateIntervalHours:  rotateHours,
		RotateBaseTime:       rotateBase,
		MaxTotalSizeBytes:    maxTotalSize,
		MaxFileCount:         maxFileCount,
		FlushIntervalSeconds: flushSecs,
		HistoryHours:         historyHours,
	}

	if err := SaveConfig(cfg); err != nil {
		http.Error(w, fmt.Sprintf("save error: %v", err), http.StatusInternalServerError)
		return
	}

	tags.SettingsChanged()

	http.Redirect(w, r, "/?saved=1", http.StatusSeeOther)
}

func buildPageData(savedMsg string) pageData {
	cfg := GetConfig()
	pd := pageData{Config: cfg}
	if savedMsg == "1" {
		pd.Message = "Configuration saved."
	} else if savedMsg == "rotated" {
		pd.Message = "File rotation requested."
	}
	for _, dir := range dataDirs(cfg) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() || filepath.Ext(e.Name()) != ".parquet" {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			name, err := filepath.Rel(cfg.OutputDir, filepath.Join(dir, e.Name()))
			if err != nil {
				name = e.Name()
			}
			pd.Files = append(pd.Files, fileEntry{
				Name:    name,
				Size:    fmtSize(info.Size()),
				ModTime: info.ModTime().Format(time.DateTime),
			})
		}
	}
	return pd
}

func fmtSize(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}
