package stableorder

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
)

var header = [4]byte{'S', 'F', 'R', 1}

const (
	fixedFields = 20
	endMarker   = 0xffffffff
)

type Encoder struct {
	out      *bufio.Writer
	checksum hash.Hash32
	bounds   Bounds
	bytes    int64
	closed   bool
}

type Decoder struct {
	in       *bufio.Reader
	checksum hash.Hash32
	bounds   Bounds
	bytes    int64
	ended    bool
	buf      []byte
}

func NewEncoder(w io.Writer) (*Encoder, error) {
	enc := &Encoder{out: bufio.NewWriterSize(w, 32<<10), checksum: crc32.NewIEEE()}
	_, err := enc.out.Write(header[:])
	enc.bytes = int64(len(header))
	return enc, err
}

func (e *Encoder) Write(r Record) error {
	if e.closed {
		return errors.New("run encoder closed")
	}
	if err := r.Validate(); err != nil {
		return err
	}
	if e.bounds.Count != 0 && r.Key < e.bounds.Last {
		return fmt.Errorf("out-of-order key %q", r.Key)
	}
	var raw [fixedFields]byte
	binary.BigEndian.PutUint32(raw[:4], uint32(len(r.Key)))
	binary.BigEndian.PutUint32(raw[4:8], uint32(len(r.Payload)))
	binary.BigEndian.PutUint64(raw[8:16], uint64(r.Origin.Leaf))
	binary.BigEndian.PutUint32(raw[16:20], uint32(r.Origin.Offset))
	// Quantity is written separately to preserve its full signed width.
	var quantity [8]byte
	binary.BigEndian.PutUint64(quantity[:], uint64(r.Quantity))
	for _, part := range [][]byte{raw[:], quantity[:], []byte(r.Key), []byte(r.Payload)} {
		if _, err := e.out.Write(part); err != nil {
			return err
		}
		e.checksum.Write(part)
		e.bytes += int64(len(part))
	}
	e.bounds.Add(r.Key)
	return nil
}

func (e *Encoder) Close() error {
	if e.closed {
		return errors.New("run encoder closed")
	}
	e.closed = true
	var trailer [16]byte
	binary.BigEndian.PutUint32(trailer[:4], endMarker)
	binary.BigEndian.PutUint64(trailer[4:12], uint64(e.bounds.Count))
	binary.BigEndian.PutUint32(trailer[12:], e.checksum.Sum32())
	if _, err := e.out.Write(trailer[:]); err != nil {
		return err
	}
	e.bytes += int64(len(trailer))
	return e.out.Flush()
}

func (e *Encoder) Bounds() Bounds { return e.bounds }
func (e *Encoder) Bytes() int64   { return e.bytes }

func NewDecoder(r io.Reader) (*Decoder, error) {
	in := bufio.NewReaderSize(r, 32<<10)
	var raw [4]byte
	if _, err := io.ReadFull(in, raw[:]); err != nil {
		return nil, fmt.Errorf("run header: %w", err)
	}
	if raw != header {
		return nil, errors.New("unsupported run header")
	}
	return &Decoder{in: in, checksum: crc32.NewIEEE(), bytes: int64(len(raw))}, nil
}

func (d *Decoder) Read() (Record, error) {
	if d.ended {
		return Record{}, io.EOF
	}
	var raw [28]byte
	if _, err := io.ReadFull(d.in, raw[:4]); err != nil {
		return Record{}, fmt.Errorf("run missing trailer: %w", normalizeEOF(err))
	}
	length := binary.BigEndian.Uint32(raw[:4])
	if length == endMarker {
		return Record{}, d.readTrailer()
	}
	if length == 0 || length > MaxKey {
		return Record{}, errors.New("invalid encoded key length")
	}
	if _, err := io.ReadFull(d.in, raw[4:]); err != nil {
		return Record{}, normalizeEOF(err)
	}
	payload := binary.BigEndian.Uint32(raw[4:8])
	if payload > MaxPayload {
		return Record{}, errors.New("invalid encoded payload length")
	}
	size := int(length + payload)
	if cap(d.buf) < size {
		d.buf = make([]byte, size)
	}
	d.buf = d.buf[:size]
	if _, err := io.ReadFull(d.in, d.buf); err != nil {
		return Record{}, normalizeEOF(err)
	}
	d.checksum.Write(raw[:])
	d.checksum.Write(d.buf)
	d.bytes += int64(len(raw) + size)
	r := Record{
		Key:      string(d.buf[:length]),
		Payload:  string(d.buf[length:]),
		Quantity: int64(binary.BigEndian.Uint64(raw[20:])),
		Origin: Origin{
			Leaf:   int64(binary.BigEndian.Uint64(raw[8:16])),
			Offset: int32(binary.BigEndian.Uint32(raw[16:20])),
		},
	}
	if err := r.Validate(); err != nil {
		return Record{}, err
	}
	if d.bounds.Count != 0 && r.Key < d.bounds.Last {
		return Record{}, fmt.Errorf("run out of order at %q", r.Key)
	}
	d.bounds.Add(r.Key)
	return r, nil
}

func (d *Decoder) readTrailer() error {
	var tail [12]byte
	if _, err := io.ReadFull(d.in, tail[:]); err != nil {
		return normalizeEOF(err)
	}
	if binary.BigEndian.Uint64(tail[:8]) != uint64(d.bounds.Count) ||
		binary.BigEndian.Uint32(tail[8:]) != d.checksum.Sum32() {
		return errors.New("invalid run trailer")
	}
	if _, err := d.in.ReadByte(); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("bytes after run trailer")
	}
	d.ended = true
	d.bytes += 16
	return io.EOF
}

func (d *Decoder) Bounds() Bounds { return d.bounds }
func (d *Decoder) Bytes() int64   { return d.bytes }

func normalizeEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func ReadAll(r io.Reader, limit int64) ([]Record, error) {
	d, err := NewDecoder(r)
	if err != nil {
		return nil, err
	}
	var rows []Record
	for {
		row, err := d.Read()
		if errors.Is(err, io.EOF) {
			return rows, nil
		}
		if err != nil {
			return nil, err
		}
		if int64(len(rows)) >= limit {
			return nil, errors.New("run exceeds reader record limit")
		}
		rows = append(rows, row)
	}
}
