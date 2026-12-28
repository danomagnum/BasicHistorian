package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type fieldInfo struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type seriesData struct {
	fieldInfo
	Points []point `json:"points"`
}

type dataResponse struct {
	Now    int64        `json:"now"`    // server time, unix ms
	Start  int64        `json:"start"`  // start of the requested range, unix ms
	Latest int64        `json:"latest"` // newest sample, unix ms, 0 if there are none
	Stale  int64        `json:"stale"`  // how old the newest sample can be before something is wrong, ms
	Series []seriesData `json:"series"`
}

// handleFields lists what can be graphed: GET /api/fields
func handleFields(w http.ResponseWriter, r *http.Request) {
	cfg := GetConfig()
	fields := make([]fieldInfo, 0, len(cfg.Fields))
	for _, f := range cfg.Fields {
		fields = append(fields, fieldInfo{f.Name, f.Type})
	}
	fields = append(fields, tags.Fields()...)
	writeJSON(w, map[string]any{"fields": fields, "history_hours": cfg.HistoryHours})
}

// handleData returns recent values: GET /api/data?field=A&field=B&hours=12&points=600
//
// average=N smooths the values over N seconds.
func handleData(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	hours := 1.0
	if s := q.Get("hours"); s != "" {
		var err error
		hours, err = strconv.ParseFloat(s, 64)
		if err != nil || !(hours > 0) || hours > 24*366 {
			http.Error(w, "bad hours", http.StatusBadRequest)
			return
		}
	}
	points := 600
	if s := q.Get("points"); s != "" {
		var err error
		points, err = strconv.Atoi(s)
		if err != nil || points < 1 {
			http.Error(w, "bad points", http.StatusBadRequest)
			return
		}
		points = min(points, 5000)
	}
	average, err := parseAverage(q.Get("average"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	names := q["field"]
	if len(names) == 0 {
		http.Error(w, "no field given", http.StatusBadRequest)
		return
	}

	now := time.Now()
	start := now.Add(-time.Duration(hours * float64(time.Hour)))
	resp := dataResponse{Now: now.UnixMilli(), Start: start.UnixMilli(), Stale: 3 * historyGap.Milliseconds()}
	for _, name := range names {
		info, source, ok := findField(name)
		if !ok {
			http.Error(w, fmt.Sprintf("no field named %q", name), http.StatusNotFound)
			return
		}
		// An error here means the field is new and nothing has been recorded yet.
		pts, _ := source.Query(name, start, now, points, average)
		if pts == nil {
			pts = []point{}
		}
		if latest := source.Latest(); !latest.IsZero() {
			resp.Latest = max(resp.Latest, latest.UnixMilli())
		}
		resp.Stale = max(resp.Stale, 3*source.gapMillis())
		resp.Series = append(resp.Series, seriesData{info, pts})
	}
	writeJSON(w, resp)
}

func parseAverage(s string) (time.Duration, error) {
	if s == "" {
		return 0, nil
	}
	v := parseFinite(s)
	if v == nil || *v < 0 || *v > 24*3600 {
		return 0, fmt.Errorf("bad average, it should be a number of seconds")
	}
	return time.Duration(*v * float64(time.Second)), nil
}

// findField gets a field and where its values are, whether it is from the IO data or a tag.
func findField(name string) (fieldInfo, *history, bool) {
	for _, f := range GetConfig().Fields {
		if f.Name == name {
			return fieldInfo{f.Name, f.Type}, &hist, true
		}
	}
	return tags.Find(name)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	// Lets pages served from somewhere else, like the HMI, use the data.
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("web: write json: %v", err)
	}
}

type graphOptions struct {
	Fields []string `json:"fields"`
	Colors []string `json:"colors"`
	Hours  float64  `json:"hours"`
	Min    *float64 `json:"min"` // nil = fit to the data
	Max    *float64 `json:"max"`
	// Seconds to average over, passed on to handleData.  Empty = don't.
	Average string `json:"average"`
}

// handleGraph serves a page with nothing but a graph on it, meant for an iframe:
//
//	GET /graph?field=Temperature&hours=12&min=0&max=100&color=%23FF0000
//
// field and color can be repeated to put several lines on one graph.  average=N smooths them over
// N seconds.
func handleGraph(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	opt := graphOptions{Fields: q["field"], Colors: q["color"], Hours: 1, Average: q.Get("average")}
	if len(opt.Fields) == 0 {
		http.Error(w, "no field given", http.StatusBadRequest)
		return
	}
	if v := parseFinite(q.Get("hours")); v != nil && *v > 0 {
		opt.Hours = *v
	}
	opt.Min = parseFinite(q.Get("min"))
	opt.Max = parseFinite(q.Get("max"))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	data := struct {
		Title   string
		Options graphOptions
	}{strings.Join(opt.Fields, ", "), opt}
	if err := tmpl.ExecuteTemplate(w, "graph.html", data); err != nil {
		log.Printf("web: template error: %v", err)
	}
}

func parseFinite(s string) *float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}
