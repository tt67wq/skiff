package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// TestCrashRecoveryMatrix pins the header/tail damage behavior matrix
// (ISSUE-12): cells that docs/L1.md §3.3/§3.5 declare but had no test.
func TestCrashRecoveryMatrix(t *testing.T) {
	// A crc-valid frame whose payload does not decode. The implementation
	// treats it like a torn tail on the LAST segment (truncate, §3.3 as
	// amended by T-4) and errors on any earlier segment.
	badPayloadFrame := func() []byte {
		var e codec.Encoder
		e.U64(99) // unknown record type -> codec.ErrCorrupt in decodeRecord
		return frameBytes(e.Bytes())
	}

	t.Run("crc-valid-bad-payload-tail-truncated", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 0)
		mustAppend(t, l, mkEntries(1, 10, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		goodSize := l.segments[0].size
		l.Close()

		seg := filepath.Join(dir, "000001.seg")
		f, err := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(badPayloadFrame()); err != nil {
			t.Fatal(err)
		}
		f.Close()

		l = open(t, dir, 0)
		defer l.Close()
		if last, _, ok := l.Last(); !ok || last != 10 {
			t.Fatalf("Last = %d, %v; want 10, true (bad tail cut)", last, ok)
		}
		es, err := l.Read(1, 10)
		if err != nil || len(es) != 10 {
			t.Fatalf("Read = %d, %v", len(es), err)
		}
		if l.segments[0].size != goodSize {
			t.Fatalf("segment size = %d, want %d (tail truncated back)", l.segments[0].size, goodSize)
		}
		// The log stays writable after the cut.
		mustAppend(t, l, mkEntries(11, 2, 2))
	})

	t.Run("crc-valid-bad-payload-middle-fails", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 200)
		mustAppend(t, l, mkEntries(1, 100, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		if len(l.segments) < 2 {
			t.Fatalf("want several segments, got %d", len(l.segments))
		}
		l.Close()

		seg := filepath.Join(dir, "000001.seg")
		f, err := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(badPayloadFrame()); err != nil {
			t.Fatal(err)
		}
		f.Close()

		if _, err := Open(dir, Options{SegmentSize: 200}); err == nil {
			t.Fatal("Open succeeded with a crc-valid undecodable record in a non-last segment")
		}
	})

	t.Run("bad-version-fails", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 0)
		mustAppend(t, l, mkEntries(1, 3, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		l.Close()

		seg := filepath.Join(dir, "000001.seg")
		data, err := os.ReadFile(seg)
		if err != nil {
			t.Fatal(err)
		}
		binary.BigEndian.PutUint32(data[8:12], formatVersion+7)
		if err := os.WriteFile(seg, data, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err = Open(dir, Options{})
		if err == nil || !strings.Contains(err.Error(), "unsupported format version") {
			t.Fatalf("Open err = %v, want unsupported format version", err)
		}
	})

	t.Run("header-only-trailing-segment", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 200)
		mustAppend(t, l, mkEntries(1, 100, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		l.Close()

		// A crash between newSegment and the first record leaves a segment
		// with only a header. Legal per §3.5: prior data intact, appends go
		// into the empty segment.
		if err := os.WriteFile(filepath.Join(dir, "000009.seg"), headerBytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		l = open(t, dir, 200)
		defer l.Close()
		if last, _, ok := l.Last(); !ok || last != 100 {
			t.Fatalf("Last = %d, %v; want 100, true", last, ok)
		}
		es, err := l.Read(1, 100)
		if err != nil || len(es) != 100 {
			t.Fatalf("Read = %d, %v", len(es), err)
		}
		mustAppend(t, l, mkEntries(101, 2, 2))
		if es, err := l.Read(101, 102); err != nil || len(es) != 2 {
			t.Fatalf("Read new = %d, %v", len(es), err)
		}
	})

	t.Run("short-header-non-last-fails", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 200)
		mustAppend(t, l, mkEntries(1, 100, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		if len(l.segments) < 2 {
			t.Fatalf("want several segments, got %d", len(l.segments))
		}
		l.Close()

		// A short header is only tolerated on the LAST segment (crash while
		// creating it). On an earlier segment it is corruption: error.
		if err := os.WriteFile(filepath.Join(dir, "000001.seg"), []byte("SKIF"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir, Options{SegmentSize: 200}); err == nil {
			t.Fatal("Open succeeded with a short header in a non-last segment")
		}
	})
}

// TestOversizedEntryRoundTrip pins the SegmentSize exemption (ISSUE-13): a
// single entry larger than the segment size must still be written (chunkSize
// returns at least 1), read back byte-identical, and survive a reopen.
func TestOversizedEntryRoundTrip(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	big := make([]byte, 5000)
	for i := range big {
		big[i] = byte(i * 7)
	}
	es := []storage.Entry{{Index: 1, Term: 3, Type: storage.EntryConfigChange, Data: big}}
	if err := l.Append(es); err != nil {
		t.Fatalf("Append oversized: %v", err)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(dir, "000001.seg"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() <= 200 {
		t.Fatalf("segment size = %d, want > 200 (single oversized record exceeds the soft limit)", fi.Size())
	}
	got, err := l.Read(1, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("Read = %d, %v", len(got), err)
	}
	if got[0].Term != 3 || got[0].Type != storage.EntryConfigChange || !bytes.Equal(got[0].Data, big) {
		t.Fatalf("readback mismatch: term=%d type=%d len=%d", got[0].Term, got[0].Type, len(got[0].Data))
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, 200)
	defer l.Close()
	got, err = l.Read(1, 1)
	if err != nil || len(got) != 1 || !bytes.Equal(got[0].Data, big) {
		t.Fatalf("reopen readback = %d entries, %v", len(got), err)
	}
	// Normal appends after the oversized record still work.
	mustAppend(t, l, mkEntries(2, 3, 4))
}

// TestFdNoLeakOnFailedOpen pins that a failing Open closes every segment
// handle it opened (ISSUE-13): 300 failed Opens must not grow the fd table.
// The corruption targets the SECOND of >=3 segments (ISSUE-38): Open must
// fail with segment 1's handle already in l.segments, so the closeFiles()
// cleanup loop actually iterates. Corrupting segment 1 (the old shape) fails
// before any handle is tracked and never exercises that loop.
func TestFdNoLeakOnFailedOpen(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	mustAppend(t, l, mkEntries(1, 200, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(l.segments) < 3 {
		t.Fatalf("want at least 3 segments, got %d", len(l.segments))
	}
	l.Close()

	// Corrupt the middle (second, non-last) segment: Open opens segment 1
	// successfully, then fails on segment 2 with one live handle to close.
	p := filepath.Join(dir, "000002.seg")
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}

	countFD := func() int {
		des, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Skipf("/dev/fd unavailable: %v", err)
		}
		return len(des)
	}
	before := countFD()
	for i := 0; i < 300; i++ {
		if _, err := Open(dir, Options{SegmentSize: 200}); err == nil {
			t.Fatal("Open succeeded on a corrupt non-last segment")
		}
	}
	after := countFD()
	// Small slack for testing/runtime bookkeeping fds; a per-Open leak of
	// >=1 fd over 300 iterations would blow far past it.
	if after > before+5 {
		t.Fatalf("fd count grew from %d to %d over 300 failed Opens", before, after)
	}
}

// TestCompactBeforeBoundaryBeyondLast pins the clamp branch (ISSUE-11):
// CompactBefore(boundary > lastIndex) clamps to lastIndex, keeps the last
// entry readable, and survives a reopen.
func TestCompactBeforeBoundaryBeyondLast(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	mustAppend(t, l, mkEntries(1, 100, 1))
	if err := l.CompactBefore(1000); err != nil {
		t.Fatalf("CompactBefore(1000): %v", err)
	}
	if fi := l.FirstIndex(); fi != 100 {
		t.Fatalf("FirstIndex = %d, want 100 (clamped to last)", fi)
	}
	if _, err := l.Read(99, 100); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Read below clamped boundary err = %v, want ErrCompacted", err)
	}
	es, err := l.Read(100, 100)
	if err != nil || len(es) != 1 || es[0].Index != 100 {
		t.Fatalf("Read(100,100) = %v, %v", es, err)
	}
	if tm, err := l.Term(100); err != nil || tm != 1 {
		t.Fatalf("Term(100) = %d, %v", tm, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, 200)
	defer l.Close()
	if last, _, ok := l.Last(); !ok || last != 100 {
		t.Fatalf("Last after reopen = %d, %v", last, ok)
	}
	mustAppend(t, l, mkEntries(101, 2, 2))
	if es, err := l.Read(100, 102); err != nil || len(es) != 3 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
}
