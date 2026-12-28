package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/danomagnum/gologix"
)

const (
	minPollMs = 100
	minRPIMs  = 2 // the fastest a Logix controller can produce
	maxRateMs = 24 * 3600 * 1000
)

func handleTagsPage(w http.ResponseWriter, r *http.Request) {
	cfg := GetConfig()
	data := struct {
		PLC, Path    string
		HistoryHours float64
	}{Path: "1,0", HistoryHours: cfg.HistoryHours}
	if n := len(cfg.Tags); n > 0 {
		data.PLC, data.Path = cfg.Tags[n-1].PLC, cfg.Tags[n-1].Path
	}
	if err := tmpl.ExecuteTemplate(w, "tags.html", data); err != nil {
		log.Printf("web: template error: %v", err)
	}
}

type tagStatus struct {
	TagDef
	State  string          `json:"state"` // connecting, recording or error
	Error  string          `json:"error"`
	Last   int64           `json:"last"` // time of the newest sample, unix ms, 0 if there are none
	Count  int             `json:"count"`
	Values []tagFieldValue `json:"values"`
}

type tagFieldValue struct {
	TagField
	Value any `json:"value"`
}

// handleTagStatus lists the recorded tags and how they are doing: GET /api/tags
func handleTagStatus(w http.ResponseWriter, r *http.Request) {
	list := []tagStatus{}
	for _, def := range GetConfig().Tags {
		status := tagStatus{TagDef: def, State: "connecting"}
		if s := tags.get(def.Name); s != nil {
			s.mu.Lock()
			status.Fields = nil // it is all in Values
			status.Count = s.count
			status.Error = s.err
			if s.last != nil {
				status.State = "recording"
				status.Last = s.last.time.UnixMilli()
			}
			if s.err != "" {
				status.State = "error"
			}
			for i, f := range s.fields {
				v := tagFieldValue{TagField: f}
				if s.last != nil && len(s.last.values) == len(s.fields) {
					v.Value = jsonValue(s.last.values[i].value)
				}
				status.Values = append(status.Values, v)
			}
			s.mu.Unlock()
		}
		list = append(list, status)
	}
	sendJSON(w, http.StatusOK, list)
}

// jsonValue makes up for what JSON and Javascript can't do with numbers.
func jsonValue(v any) any {
	switch n := v.(type) {
	case float32:
		if f := float64(n); math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(n)
		}
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return fmt.Sprint(n)
		}
	case int64, uint64:
		return fmt.Sprint(n)
	}
	return v
}

type plcTag struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// handleListPLCTags gets all the tags in a controller: GET /api/plctags?plc=192.168.1.10&path=1,0
func handleListPLCTags(w http.ResponseWriter, r *http.Request) {
	plc := strings.TrimSpace(r.URL.Query().Get("plc"))
	if plc == "" {
		sendError(w, http.StatusBadRequest, errors.New("enter the address of the PLC"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	c, err := connectPLC(ctx, plc, strings.TrimSpace(r.URL.Query().Get("path")))
	if err != nil {
		sendError(w, http.StatusBadGateway, err)
		return
	}
	defer c.Disconnect()
	list := make([]plcTag, 0, len(c.KnownTags))
	for _, tag := range c.KnownTags {
		list = append(list, plcTag{tag.Name, typeName(tag)})
	}
	slices.SortFunc(list, func(a, b plcTag) int {
		return strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	})
	sendJSON(w, http.StatusOK, list)
}

// handleAddTag starts recording a tag, if that works.
func handleAddTag(w http.ResponseWriter, r *http.Request) {
	var def TagDef
	if !readJSON(w, r, &def) {
		return
	}
	def.PLC, def.Path = strings.TrimSpace(def.PLC), strings.TrimSpace(def.Path)
	def.Tag, def.Name = strings.TrimSpace(def.Tag), strings.TrimSpace(def.Name)
	def.Fields = nil
	if def.Name == "" {
		def.Name = def.Tag
	}
	if def.PLC == "" || def.Tag == "" {
		sendError(w, http.StatusBadRequest, errors.New("choose a PLC and a tag"))
		return
	}
	if def.Mode != modeConsume && def.Mode != modePoll {
		sendError(w, http.StatusBadRequest, errors.New("choose to consume or poll the tag"))
		return
	}
	if err := checkRate(def); err != nil {
		sendError(w, http.StatusBadRequest, err)
		return
	}
	// Before bothering the PLC with it.
	if err := checkTagName(def, GetConfig()); err != nil {
		sendError(w, http.StatusConflict, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
	defer cancel()
	fields, err := tryTag(ctx, tags.server(), def)
	if err != nil {
		sendError(w, http.StatusBadGateway, err)
		return
	}
	def.Fields = fields

	err = UpdateTags(func(defs []TagDef) ([]TagDef, error) {
		// current is safe to use here, UpdateTags has it locked.
		if err := checkTagName(def, current); err != nil {
			return nil, err
		}
		return append(defs, def), nil
	})
	if err != nil {
		sendError(w, http.StatusConflict, err)
		return
	}
	tags.apply()
	sendJSON(w, http.StatusOK, map[string]string{"name": def.Name})
}

func (m *tagManager) server() *gologix.Server {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.srv
}

func checkRate(def TagDef) error {
	low := minPollMs
	if def.Mode == modeConsume {
		low = minRPIMs
	}
	if def.RateMs < low || def.RateMs > maxRateMs {
		return fmt.Errorf("the rate has to be from %d ms to %d ms (a day)", low, maxRateMs)
	}
	return nil
}

// checkTagName makes sure that a tag's files and values can't be mixed up with those of something else.
func checkTagName(def TagDef, cfg Config) error {
	dir := strings.ToLower(tagDirName(def.Name))
	if strings.HasPrefix(dir, ".") || len(dir) > 200 {
		return fmt.Errorf("%q can't be used as a name", def.Name)
	}
	if def.Name == "prevTimestamp" {
		return errors.New("prevTimestamp is already used for the time")
	}
	taken := make(map[string]bool)
	for _, f := range cfg.Fields {
		taken[f.Name] = true
	}
	for _, other := range cfg.Tags {
		if strings.ToLower(tagDirName(other.Name)) == dir {
			return fmt.Errorf("%s is already being recorded, use another name to record it again", other.Name)
		}
		for _, f := range other.Fields {
			taken[f.Name] = true
		}
	}
	if taken[def.Name] {
		return fmt.Errorf("there is already a field named %s, use another name", def.Name)
	}
	for _, f := range def.Fields {
		if taken[f.Name] {
			return fmt.Errorf("there is already a field named %s, use another name", f.Name)
		}
	}
	return nil
}

func handleTagRate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name   string `json:"name"`
		RateMs int    `json:"rate_ms"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	err := UpdateTags(func(defs []TagDef) ([]TagDef, error) {
		i := slices.IndexFunc(defs, func(d TagDef) bool { return d.Name == req.Name })
		if i < 0 {
			return nil, fmt.Errorf("%s isn't being recorded", req.Name)
		}
		defs[i].RateMs = req.RateMs
		return defs, checkRate(defs[i])
	})
	finishTagChange(w, err)
}

// handleRemoveTag stops recording a tag.  Its files stay.
func handleRemoveTag(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name string `json:"name"`
	}
	if !readJSON(w, r, &req) {
		return
	}
	err := UpdateTags(func(defs []TagDef) ([]TagDef, error) {
		return slices.DeleteFunc(defs, func(d TagDef) bool { return d.Name == req.Name }), nil
	})
	finishTagChange(w, err)
}

func finishTagChange(w http.ResponseWriter, err error) {
	if err != nil {
		sendError(w, http.StatusBadRequest, err)
		return
	}
	tags.apply()
	sendJSON(w, http.StatusOK, map[string]string{})
}

// readJSON reads a request.  Insisting on the content type keeps other websites from sending any.
func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); kind != "application/json" {
		sendError(w, http.StatusUnsupportedMediaType, errors.New("expected JSON"))
		return false
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(v); err != nil {
		sendError(w, http.StatusBadRequest, fmt.Errorf("bad request: %w", err))
		return false
	}
	return true
}

func sendError(w http.ResponseWriter, code int, err error) {
	sendJSON(w, code, map[string]string{"error": err.Error()})
}

// sendJSON is for the tag page.  Unlike writeJSON other sites can't read it.
func sendJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("web: write json: %v", err)
	}
}
