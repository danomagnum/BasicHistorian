package main

import (
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"time"

	parquet "github.com/parquet-go/parquet-go"
)

// runHistorian reads raw 496-byte IO output frames from ch and writes them to rotating
// parquet files. It does not return until ch is closed or the program is stopping.
func runHistorian(ch <-chan [496]byte) {
	for {
		cfg := GetConfig()
		done := writeFile(ch, cfg)
		cleanupDataDir(cfg)
		if done {
			return
		}
	}
}

// writeFile writes rows to one parquet file until the file reaches the size
// limit, a config-change signal arrives, or ch is closed.
// Returns true only when the program is shutting down.
func writeFile(ch <-chan [496]byte, cfg Config) (done bool) {
	fields := make([]TagField, len(cfg.Fields))
	for i, f := range cfg.Fields {
		fields[i] = TagField{f.Name, f.Type}
	}
	return recording[[496]byte]{
		dir:    cfg.OutputDir,
		fields: fields,
		ch:     ch,
		change: ChangeCh,
		rotate: RotateCh,
		stop:   ShutdownCh,
		row: func(raw [496]byte, colMap map[string]int, numCols int) parquet.Row {
			return makeRow(raw[:], cfg, colMap, numCols)
		},
	}.writeFile(cfg)
}

// recording is something that gets written to its own series of parquet files.
type recording[T any] struct {
	dir            string
	fields         []TagField
	ch             <-chan T
	change, rotate <-chan struct{}
	stop           <-chan struct{} // closed to finish the file, after writing what is in ch already
	row            func(v T, colMap map[string]int, numCols int) parquet.Row
	first          *[]T // written before anything from ch, and emptied then
}

// pause waits before trying something again.  It returns true if there is no point in that because
// recording was stopped.
func (rec recording[T]) pause(d time.Duration) (stopped bool) {
	select {
	case <-rec.stop:
		log.Printf("historian: stopping without a file in %s", rec.dir)
		return true
	case <-time.After(d):
		return false
	}
}

func (rec recording[T]) writeFile(cfg Config) (done bool) {
	schema, colMap, err := buildSchema(rec.fields)
	if err != nil {
		log.Printf("historian: build schema: %v - retrying in 5s", err)
		return rec.pause(5 * time.Second)
	}
	out, err := openDataFile(rec.dir, schema, rec.fields, cfg.FlushIntervalSeconds > 0)
	if err != nil {
		log.Printf("historian: %v - retrying in 5s", err)
		return rec.pause(5 * time.Second)
	}
	defer out.finish()
	log.Printf("historian: writing to %s", out.f.Name())
	numCols := len(schema.Columns())

	// If the disk had a problem before, there can be something to recover now that it works again.
	go recoverDir(rec.dir)

	// Set up optional time-based rotation timer, aligned to the configured base time.
	// Rotations fire at base_time + n*interval, so a manual rotation mid-interval
	// still causes the next auto-rotation at the next scheduled boundary.
	var rotateCh <-chan time.Time
	if cfg.RotateIntervalHours > 0 {
		interval := time.Duration(cfg.RotateIntervalHours * float64(time.Hour))
		bh, bm := parseBaseTime(cfg.RotateBaseTime)
		next := nextRotationTime(time.Now(), interval, bh, bm)
		log.Printf("historian: next scheduled rotation at %s", next.Format("2006-01-02 15:04:05"))
		timer := time.NewTimer(time.Until(next))
		defer timer.Stop()
		rotateCh = timer.C
	}

	// Set up periodic flush ticker.
	var flushCh <-chan time.Time
	if cfg.FlushIntervalSeconds > 0 {
		ft := time.NewTicker(time.Duration(cfg.FlushIntervalSeconds * float64(time.Second)))
		defer ft.Stop()
		flushCh = ft.C
	}

	// write returns true when it's time for a new file.
	write := func(v T) (full bool) {
		if err := out.write(rec.row(v, colMap, numCols)); err != nil {
			log.Printf("historian: write row: %v - starting a new file", err)
			return true
		}
		if info, err := out.f.Stat(); err == nil && info.Size() >= cfg.MaxFileSizeBytes {
			log.Printf("historian: rotating file at %d bytes", info.Size())
			return true
		}
		return false
	}
	if rec.first != nil {
		for _, v := range *rec.first {
			write(v)
		}
		*rec.first = nil
	}

	for {
		select {
		case <-rec.change:
			log.Printf("historian: config changed - rotating file")
			return false

		case <-rec.rotate:
			log.Printf("historian: manual rotation requested")
			return false

		case <-rec.stop:
			log.Printf("historian: stopping - closing %s", out.f.Name())
			for {
				select {
				case v, ok := <-rec.ch:
					if !ok {
						return true
					}
					write(v)
				default:
					return true
				}
			}

		case <-rotateCh:
			log.Printf("historian: scheduled time-based rotation (interval %.4g hours, base %q)",
				cfg.RotateIntervalHours, cfg.RotateBaseTime)
			return false

		case <-flushCh:
			// Nothing more can be written after an error, even if the disk is fine again.
			if err := out.flush(); err != nil {
				log.Printf("historian: flush: %v - starting a new file", err)
				return rec.pause(time.Second)
			}

		case v, ok := <-rec.ch:
			if !ok {
				return true
			}
			if write(v) {
				return false
			}
		}
	}
}

// dataFile is a parquet file that is being written, along with its recovery file.
type dataFile struct {
	f        *os.File
	w        *parquet.Writer
	recovery *recoveryFile // nil if there isn't one
}

func openDataFile(dir string, schema *parquet.Schema, fields []TagField, recovery bool) (*dataFile, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	f, err := createDataFile(dir)
	if err != nil {
		return nil, err
	}
	openFiles.Store(f.Name(), true)
	out := &dataFile{f: f, w: parquet.NewWriter(f, schema)}
	if recovery {
		out.recovery, err = createRecoveryFile(f.Name(), fields)
		if err != nil {
			log.Printf("historian: a crash will lose %s: %v", f.Name(), err)
		}
	}
	return out, nil
}

func (d *dataFile) write(row parquet.Row) error {
	if d.recovery != nil {
		if err := d.recovery.add(row); err != nil {
			return err
		}
	}
	_, err := d.w.WriteRows([]parquet.Row{row})
	return err
}

func (d *dataFile) flush() error {
	if d.recovery != nil {
		if err := d.recovery.flush(); err != nil {
			return err
		}
	}
	return d.w.Flush()
}

// finish closes the file.  The recovery file is only deleted if everything really is on the disk.
func (d *dataFile) finish() {
	defer openFiles.Delete(d.f.Name())
	err := d.w.Close()
	if err == nil {
		err = d.f.Sync()
	}
	if cerr := d.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		log.Printf("historian: could not finish %s: %v", d.f.Name(), err)
	}
	if d.recovery == nil {
		return
	}
	if err != nil {
		if ferr := d.recovery.flush(); ferr != nil {
			log.Printf("historian: recovery file: %v", ferr)
		}
	}
	d.recovery.f.Close()
	if err == nil {
		if err := os.Remove(d.recovery.f.Name()); err != nil {
			log.Printf("historian: %v", err)
		}
	}
}

// createDataFile makes a new file named after the current time.
func createDataFile(dir string) (*os.File, error) {
	base := filepath.Join(dir, "data_"+time.Now().Format("20060102_150405"))
	name := base + ".parquet"
	for i := 2; ; i++ {
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0666)
		if !os.IsExist(err) {
			return f, err
		}
		name = fmt.Sprintf("%s_%d.parquet", base, i) // the last one was made this same second
	}
}

// nextRotationTime returns the next rotation boundary after now.
// The schedule is anchored at baseHour:baseMinute local time and repeats every interval.
// Example: base=00:00, interval=1h → boundaries at 00:00, 01:00, 02:00, …
// A manual rotation at 00:20 still triggers the next auto-rotation at 01:00, not 01:20.
func nextRotationTime(now time.Time, interval time.Duration, baseHour, baseMinute int) time.Time {
	loc := now.Location()
	y, m, d := now.Date()
	base := time.Date(y, m, d, baseHour, baseMinute, 0, 0, loc)
	// If today's base is still in the future, use yesterday's base as the anchor.
	if now.Before(base) {
		base = base.Add(-24 * time.Hour)
	}
	elapsed := now.Sub(base)
	n := int64(elapsed / interval)
	return base.Add(time.Duration(n+1) * interval)
}

func buildSchema(fields []TagField) (*parquet.Schema, map[string]int, error) {
	group := parquet.Group{
		"prevTimestamp": parquet.Timestamp(parquet.Nanosecond),
	}
	for _, f := range fields {
		node, err := nodeForType(f.Type)
		if err != nil {
			return nil, nil, fmt.Errorf("field %q: %w", f.Name, err)
		}
		group[f.Name] = node
	}
	schema := parquet.NewSchema("io_row", group)

	colMap := make(map[string]int)
	for _, path := range schema.Columns() {
		lc, ok := schema.Lookup(path...)
		if ok {
			colMap[path[len(path)-1]] = lc.ColumnIndex
		}
	}
	return schema, colMap, nil
}

func nodeForType(t string) (parquet.Node, error) {
	switch t {
	case "sint":
		return parquet.Int(8), nil
	case "int":
		return parquet.Int(16), nil
	case "dint":
		return parquet.Int(32), nil
	case "float32", "real":
		return parquet.Leaf(parquet.FloatType), nil
	case "bool":
		return parquet.Leaf(parquet.BooleanType), nil
	// The rest are only for tags.  Unsigned types use the next bigger signed one.
	case "usint":
		return parquet.Int(16), nil
	case "uint":
		return parquet.Int(32), nil
	case "udint", "lint":
		return parquet.Int(64), nil
	case "ulint":
		return parquet.Uint(64), nil
	case "lreal":
		return parquet.Leaf(parquet.DoubleType), nil
	case "string":
		return parquet.String(), nil
	default:
		return nil, fmt.Errorf("unknown type %q", t)
	}
}

func makeRow(data []byte, cfg Config, colMap map[string]int, numCols int) parquet.Row {
	row := make(parquet.Row, numCols)

	tsIdx := colMap["prevTimestamp"]
	row[tsIdx] = parquet.Int64Value(time.Now().UnixNano()).Level(0, 0, tsIdx)

	for _, f := range cfg.Fields {
		idx, ok := colMap[f.Name]
		if !ok {
			continue
		}
		row[idx] = encodeValue(data, f).Level(0, 0, idx)
	}
	return row
}

func encodeValue(data []byte, f FieldDef) parquet.Value {
	off := f.Offset
	switch f.Type {
	case "sint":
		if off < len(data) {
			return parquet.Int32Value(int32(int8(data[off])))
		}
	case "int":
		if off+1 < len(data) {
			return parquet.Int32Value(int32(int16(binary.LittleEndian.Uint16(data[off:]))))
		}
	case "dint":
		if off+3 < len(data) {
			return parquet.Int32Value(int32(binary.LittleEndian.Uint32(data[off:])))
		}
	case "float32", "real":
		if off+3 < len(data) {
			return parquet.FloatValue(math.Float32frombits(binary.LittleEndian.Uint32(data[off:])))
		}
	case "bool":
		if off < len(data) {
			return parquet.BooleanValue((data[off]>>f.BitPos)&1 == 1)
		}
	}
	return parquet.NullValue()
}
