package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"
)

const filePath = "config.json"

const defaultHistoryHours = 24

// FieldDef describes how to decode one named field from the raw IO output bytes.
type FieldDef struct {
	Name   string `json:"name"`
	Type   string `json:"type"`    // sint, int, dint, float32, real, bool
	Offset int    `json:"offset"`  // byte offset into the output buffer
	BitPos int    `json:"bit_pos"` // bit position within the byte (0-7), only used for bool
}

// TagDef is a tag that is recorded from a PLC directly, instead of being part of the IO data.
type TagDef struct {
	Name   string `json:"name"` // what its values are called in the files and graphs
	PLC    string `json:"plc"`  // address
	Path   string `json:"path"` // route from there to the controller, like "1,0"
	Tag    string `json:"tag"`
	Mode   string `json:"mode"` // modeConsume or modePoll
	RateMs int    `json:"rate_ms"`
	// The values the tag is made of, as of the last time the PLC was asked.
	Fields []TagField `json:"fields"`
}

// TagField is one value of a tag.
type TagField struct {
	Name string `json:"name"`
	Type string `json:"type"` // see tagValueType
}

func (d TagDef) Rate() time.Duration { return time.Duration(d.RateMs) * time.Millisecond }

// Config is the full application configuration.
type Config struct {
	Fields               []FieldDef `json:"fields"`
	Tags                 []TagDef   `json:"tags,omitempty"`
	MaxFileSizeBytes     int64      `json:"max_file_size_bytes"`
	OutputDir            string     `json:"output_dir"`
	RotateIntervalHours  float64    `json:"rotate_interval_hours"`  // 0 = disabled
	RotateBaseTime       string     `json:"rotate_base_time"`       // "HH:MM" anchor for interval grid, default "00:00"
	MaxTotalSizeBytes    int64      `json:"max_total_size_bytes"`   // 0 = disabled
	MaxFileCount         int        `json:"max_file_count"`         // 0 = disabled
	FlushIntervalSeconds float64    `json:"flush_interval_seconds"` // 0 = disabled
	HistoryHours         float64    `json:"history_hours"`          // kept in memory for graphs, 0 = disabled
}

var (
	mu      sync.RWMutex
	current Config
	// ChangeCh is signaled (non-blocking) every time the config is saved.
	// The historian selects on this to rotate to a new parquet file immediately.
	ChangeCh = make(chan struct{}, 1)
	// RotateCh is signaled by the web UI "Rotate Now" button.
	RotateCh = make(chan struct{}, 1)
	// ShutdownCh is signaled when the OS sends SIGINT or SIGTERM.
	ShutdownCh = make(chan struct{}, 1)
)

func LoadConfig() error {
	mu.Lock()
	defer mu.Unlock()
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			current = defaults()
			return nil
		}
		return err
	}
	// Config files from before this setting existed get the default instead of 0.
	current.HistoryHours = defaultHistoryHours
	return json.Unmarshal(data, &current)
}

// SaveConfig saves everything except the tags, which have their own page.  See UpdateTags.
func SaveConfig(c Config) error {
	mu.Lock()
	defer mu.Unlock()
	c.Tags = current.Tags
	if err := writeConfig(c); err != nil {
		return err
	}
	select {
	case ChangeCh <- struct{}{}:
	default:
	}
	return nil
}

// UpdateTags saves a changed list of tags.  change gets a copy it can modify.
func UpdateTags(change func([]TagDef) ([]TagDef, error)) error {
	mu.Lock()
	defer mu.Unlock()
	c := current
	var err error
	c.Tags, err = change(slices.Clone(current.Tags))
	if err != nil {
		return err
	}
	return writeConfig(c)
}

func writeConfig(c Config) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filePath, data, 0644); err != nil {
		return err
	}
	current = c
	return nil
}

func GetConfig() Config {
	mu.RLock()
	defer mu.RUnlock()
	return current
}

func defaults() Config {
	return Config{
		MaxFileSizeBytes:     100 * 1024 * 1024, // 100 MB
		OutputDir:            "data",
		RotateIntervalHours:  24,
		RotateBaseTime:       "00:00",
		MaxTotalSizeBytes:    10 * 1024 * 1024 * 1024, // 10 GB
		MaxFileCount:         365,
		FlushIntervalSeconds: 60,
		HistoryHours:         defaultHistoryHours,
		Fields:               []FieldDef{},
	}
}

// parseBaseTime parses an "HH:MM" string into hour and minute.
// An empty string defaults to 00:00. Errors also default to 00:00.
func parseBaseTime(s string) (hour, minute int) {
	if s == "" {
		return 0, 0
	}
	var h, m int
	if _, err := fmt.Sscanf(s, "%d:%d", &h, &m); err != nil {
		return 0, 0
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, 0
	}
	return h, m
}
