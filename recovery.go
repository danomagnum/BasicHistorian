package main

import (
	"bufio"
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	parquet "github.com/parquet-go/parquet-go"
)

// A parquet file can't be read until it is closed, so a crash would lose all of it.  Every open file
// has a recovery file next to it with the same samples, which is saved to the disk at every flush.
// It is deleted once the parquet file is finished.  One that is still there when the program starts
// is turned into a parquet file.
//
// It is made of blocks: the size and checksum of the data (4 bytes each), then the data itself,
// compressed.  The first block is a recoveryHeader as JSON, and the others have samples in them.  A
// block that isn't complete is ignored, along with everything after it.

const (
	recoveryExt = ".recovery"
	damagedExt  = ".damaged" // a recovery file that can't be read
	tempExt     = ".tmp"     // a parquet file that is being made from a recovery file

	recoveryBlockSize = 1 << 20 // write a block when it gets this big, even if it isn't time to flush
	recoveryMaxBlock  = 1 << 28 // anything bigger is garbage
)

type recoveryHeader struct {
	Version int        `json:"version"`
	Fields  []TagField `json:"fields"`
}

// openFiles has the parquet files that are being written right now.
var openFiles sync.Map

type recoveryFile struct {
	f   *os.File
	buf []byte
}

// createRecoveryFile makes the recovery file for a parquet file.
func createRecoveryFile(path string, fields []TagField) (*recoveryFile, error) {
	header, err := json.Marshal(recoveryHeader{1, fields})
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path+recoveryExt, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0666)
	if err != nil {
		return nil, err
	}
	r := &recoveryFile{f: f}
	if err := r.writeBlock(header); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return r, nil
}

func (r *recoveryFile) writeBlock(data []byte) error {
	block := bytes.NewBuffer(make([]byte, 8))
	z, err := flate.NewWriter(block, flate.BestSpeed)
	if err != nil {
		return err
	}
	z.Write(data) // can't fail, it goes to memory
	z.Close()
	b := block.Bytes()
	binary.LittleEndian.PutUint32(b, uint32(len(b)-8))
	binary.LittleEndian.PutUint32(b[4:], crc32.ChecksumIEEE(b[8:]))
	_, err = r.f.Write(b)
	return err
}

// add puts a row in the next block.  The values have to be in the order of their columns.
func (r *recoveryFile) add(row parquet.Row) error {
	for _, v := range row {
		if v.IsNull() {
			r.buf = append(r.buf, 0)
			continue
		}
		r.buf = append(r.buf, byte(v.Kind())+1)
		data := v.Bytes()
		r.buf = binary.AppendUvarint(r.buf, uint64(len(data)))
		r.buf = append(r.buf, data...)
	}
	if len(r.buf) >= recoveryBlockSize {
		return r.flush()
	}
	return nil
}

// flush makes sure that everything added so far is on the disk.
func (r *recoveryFile) flush() error {
	if len(r.buf) == 0 {
		return nil
	}
	if err := r.writeBlock(r.buf); err != nil {
		return err
	}
	r.buf = r.buf[:0]
	return r.f.Sync()
}

func readRecoveryBlock(r io.Reader) ([]byte, error) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(head[:])
	if size > recoveryMaxBlock {
		return nil, errors.New("bad block size")
	}
	// Not allocated up front, since the size could be wrong.
	var data bytes.Buffer
	if _, err := io.CopyN(&data, r, int64(size)); err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	if crc32.ChecksumIEEE(data.Bytes()) != binary.LittleEndian.Uint32(head[4:]) {
		return nil, errors.New("bad checksum")
	}
	return io.ReadAll(flate.NewReader(&data))
}

// decodeRecoveryRow gets the first row in data, and what comes after it.
func decodeRecoveryRow(data []byte, columns int) (parquet.Row, []byte, error) {
	row := make(parquet.Row, columns)
	for i := range row {
		if len(data) == 0 {
			return nil, nil, io.ErrUnexpectedEOF
		}
		kind := data[0]
		data = data[1:]
		if kind == 0 {
			row[i] = parquet.NullValue().Level(0, 0, i)
			continue
		}
		size, n := binary.Uvarint(data)
		if n <= 0 || size > uint64(len(data)-n) {
			return nil, nil, io.ErrUnexpectedEOF
		}
		row[i] = parquet.Kind(kind-1).Value(data[n:n+int(size)]).Level(0, 0, i)
		data = data[n+int(size):]
	}
	return row, data, nil
}

var recoverMu sync.Mutex

// recoverDir finishes the files in a directory that weren't closed properly.
func recoverDir(dir string) {
	recoverMu.Lock()
	defer recoverMu.Unlock()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("recovery: %v", err)
		}
		return
	}
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), recoveryExt)
		if !ok || e.IsDir() {
			continue
		}
		path := filepath.Join(dir, name)
		if _, open := openFiles.Load(path); open {
			continue
		}
		if err := recoverFile(path); err != nil {
			log.Printf("recovery: %s: %v", path, err)
		}
	}
}

// recoverFile makes a parquet file again from its recovery file, which is deleted if that worked.
func recoverFile(path string) error {
	from, err := os.Open(path + recoveryExt)
	if os.IsNotExist(err) {
		return nil // it was closed properly in the meantime
	}
	if err != nil {
		return err
	}
	defer from.Close()

	temp := path + tempExt
	rows, last, err := convertRecovery(bufio.NewReader(from), temp)
	defer os.Remove(temp) // does nothing when it was renamed
	if errors.Is(err, errBadRecovery) {
		// Trying again won't help, but maybe someone wants to look at it.
		if rerr := os.Rename(path+recoveryExt, path+damagedExt); rerr != nil {
			return rerr
		}
		return err
	}
	if err != nil {
		return err
	}

	have, complete := countRows(path)
	switch {
	case complete && have >= rows:
		// It only got as far as finishing the parquet file.
	case rows == 0:
		if info, err := os.Stat(path); err == nil && info.Size() == 0 {
			os.Remove(path)
		}
	default:
		// Keep the time that it's from: that is how files are sorted for cleaning up and for graphs.
		if err := os.Chtimes(temp, last, last); err != nil {
			return err
		}
		if err := os.Rename(temp, path); err != nil {
			return err
		}
		log.Printf("recovery: got %d samples back for %s, up to %s", rows, path, last.Format("2006-01-02 15:04:05"))
	}
	return os.Remove(path + recoveryExt)
}

var errBadRecovery = errors.New("the recovery file is damaged")

// convertRecovery writes the samples in a recovery file to a parquet file.  It returns how many there
// were and when the last one is from.
func convertRecovery(from io.Reader, to string) (rows int64, last time.Time, err error) {
	block, err := readRecoveryBlock(from)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return 0, last, nil // nothing was saved yet
	}
	var header recoveryHeader
	if err == nil {
		err = json.Unmarshal(block, &header)
	}
	if err == nil && header.Version != 1 {
		err = fmt.Errorf("unknown version %d", header.Version)
	}
	if err != nil {
		return 0, last, fmt.Errorf("%w: %v", errBadRecovery, err)
	}
	schema, colMap, err := buildSchema(header.Fields)
	if err != nil {
		return 0, last, fmt.Errorf("%w: %v", errBadRecovery, err)
	}
	columns, ts := len(schema.Columns()), colMap["prevTimestamp"]

	f, err := os.Create(to)
	if err != nil {
		return 0, last, err
	}
	defer f.Close()
	w := parquet.NewWriter(f, schema)
	pending := 0
	for {
		block, err := readRecoveryBlock(from)
		if err != nil {
			if err != io.EOF {
				log.Printf("recovery: ignoring the end of %s: %v", strings.TrimSuffix(filepath.Base(to), tempExt), err)
			}
			break
		}
		for len(block) > 0 {
			var row parquet.Row
			row, block, err = decodeRecoveryRow(block, columns)
			if err != nil {
				return 0, last, fmt.Errorf("%w: %v", errBadRecovery, err)
			}
			if _, err := w.WriteRows([]parquet.Row{row}); err != nil {
				return 0, last, err
			}
			last = time.Unix(0, row[ts].Int64())
			rows++
			pending++
		}
		if pending > 50_000 { // the rows are kept in memory until then
			if err := w.Flush(); err != nil {
				return 0, last, err
			}
			pending = 0
		}
	}
	if err := w.Close(); err != nil {
		return 0, last, err
	}
	if err := f.Sync(); err != nil {
		return 0, last, err
	}
	return rows, last, f.Close()
}

// countRows gets the number of samples in a parquet file, if it is a complete one.
func countRows(path string) (rows int64, complete bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, false
	}
	pf, err := parquet.OpenFile(f, info.Size())
	if err != nil {
		return 0, false
	}
	return pf.NumRows(), true
}

// waitForDataDir returns once the output directory can be read, which can take a while when it is on
// the network.  It returns false if cancelled says that it isn't needed anymore.
func waitForDataDir(cancelled func() bool) bool {
	for !cancelled() {
		if _, err := os.ReadDir(GetConfig().OutputDir); err == nil {
			return true
		}
		time.Sleep(5 * time.Second)
	}
	return false
}

// recoverAll finishes files from before the program was started, including the ones for tags that
// aren't recorded anymore.
func recoverAll() {
	if waitForDataDir(func() bool { return false }) {
		for _, dir := range dataDirs(GetConfig()) {
			recoverDir(dir)
		}
	}
}
