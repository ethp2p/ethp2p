package frame

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestFrameRoundTrips(t *testing.T) {
	for _, test := range []struct {
		name    string
		typ     Type
		payload []byte
		maxLen  int
	}{
		{name: "empty", maxLen: 0},
		{name: "one byte", typ: 1, payload: []byte{0x2a}, maxLen: 1},
		{name: "127 bytes", typ: 2, payload: bytes.Repeat([]byte{0xa5}, 127), maxLen: 127},
		{name: "128 bytes", payload: bytes.Repeat([]byte{0x5a}, 128), maxLen: 128},
		{name: "maxLen boundary", typ: 3, payload: []byte{1, 2, 3}, maxLen: 3},
		{name: "two-byte type", typ: 300, payload: []byte{7}, maxLen: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			wire := Append(nil, test.typ, test.payload)
			typ, got, err := Read(bytes.NewReader(wire), test.maxLen)
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if typ != test.typ || !bytes.Equal(got, test.payload) {
				t.Fatalf("frame = (%d, %d bytes), want (%d, %d bytes)", typ, len(got), test.typ, len(test.payload))
			}
		})
	}
}

func TestAppendLayout(t *testing.T) {
	// Type 1, then the payload prefixed by its length.
	if got, want := Append(nil, 1, []byte{0xaa, 0xbb, 0xcc}), []byte{1, 3, 0xaa, 0xbb, 0xcc}; !bytes.Equal(got, want) {
		t.Fatalf("Append = %x, want %x", got, want)
	}
}

func TestReadDoesNotReadPastFrame(t *testing.T) {
	const following = "next frame"
	wire := Append(nil, 4, []byte("one frame"))
	wire = append(wire, following...)
	reader := bytes.NewReader(wire)
	if _, _, err := Read(reader, 32); err != nil {
		t.Fatalf("Read: %v", err)
	}
	got := make([]byte, len(following))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("read following data: %v", err)
	}
	if string(got) != following {
		t.Fatalf("following data = %q, want %q", got, following)
	}
}

func TestReadRejectsOversizeBeforeAllocation(t *testing.T) {
	oversizeReader := countingReader{data: []byte{0, 2, 0xaa, 0xbb}}
	oversizeAllocations := testing.AllocsPerRun(100, func() {
		oversizeReader.offset = 0
		_, _, err := Read(&oversizeReader, 1)
		if !errors.Is(err, ErrTooLarge) {
			panic("Read did not return ErrTooLarge")
		}
	})
	validReader := countingReader{data: []byte{0, 1, 0xaa}}
	validAllocations := testing.AllocsPerRun(100, func() {
		validReader.offset = 0
		if _, _, err := Read(&validReader, 1); err != nil {
			panic("Read rejected a frame at maxLen")
		}
	})
	if oversizeAllocations >= validAllocations {
		t.Fatalf("oversize rejection allocations = %v, valid frame allocations = %v; payload allocation was not avoided", oversizeAllocations, validAllocations)
	}
	if oversizeReader.offset != 2 {
		t.Fatalf("oversize read consumed %d bytes, want only the type and length", oversizeReader.offset)
	}
}

func TestReadRejectsTruncatedAndInvalidFrames(t *testing.T) {
	for _, test := range []struct {
		name string
		wire []byte
		want error
	}{
		{name: "empty", wire: nil, want: io.EOF},
		{name: "truncated type", wire: []byte{0x80}, want: io.ErrUnexpectedEOF},
		{name: "missing length", wire: []byte{1}, want: io.ErrUnexpectedEOF},
		{name: "truncated length", wire: []byte{1, 0x80}, want: io.ErrUnexpectedEOF},
		{name: "empty truncated payload", wire: []byte{1, 2}, want: io.ErrUnexpectedEOF},
		{name: "partial truncated payload", wire: []byte{1, 2, 0xaa}, want: io.ErrUnexpectedEOF},
		{name: "non-minimal type", wire: []byte{0x81, 0x00, 0}, want: ErrEncoding},
		{name: "non-minimal zero length", wire: []byte{1, 0x80, 0x00}, want: ErrEncoding},
		{name: "non-minimal length", wire: []byte{1, 0x81, 0x00, 0xaa}, want: ErrEncoding},
		{name: "overflowing type", wire: bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64), want: ErrEncoding},
		{name: "overflowing length", wire: append([]byte{1}, bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64)...), want: ErrEncoding},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := Read(bytes.NewReader(test.wire), 32)
			if err == nil || test.want != nil && !errors.Is(err, test.want) {
				t.Fatalf("Read error = %v, want %v", err, test.want)
			}
			if errors.Is(test.want, io.EOF) && !errors.Is(err, io.EOF) {
				t.Fatalf("Read error = %v, want io.EOF itself", err)
			}
		})
	}
}

type countingReader struct {
	data   []byte
	offset int
}

func (r *countingReader) Read(p []byte) (int, error) {
	if r.offset == len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.offset:])
	r.offset += n
	return n, nil
}
