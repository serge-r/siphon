//go:build linux

package main

import (
	"encoding/binary"
	"errors"
	"testing"
)

type recordingWriter struct {
	packets [][]byte
	failOn  int // 1-based number of the write that fails, 0 for none
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	w.packets = append(w.packets, append([]byte(nil), p...))
	if len(w.packets) == w.failOn {
		return 0, errors.New("message too long")
	}
	return len(p), nil
}

func testRecords(n int) []flowRecord {
	records := make([]flowRecord, n)
	for i := range records {
		records[i].Key.SrcIP = uint32(i)
	}
	return records
}

func TestSendRecordsRespectsMaxPacketSize(t *testing.T) {
	const total = 10000
	for _, size := range []int{minPacketSize, defaultPacketSize, maxPacketSize} {
		w := &recordingWriter{}
		if next := sendRecords(w, testRecords(total), 7, size); next != 7+total {
			t.Errorf("size %d: next sequence = %d, want %d", size, next, 7+total)
		}

		sent := 0
		for i, p := range w.packets {
			if len(p) > size {
				t.Fatalf("size %d: packet %d has %d bytes", size, i, len(p))
			}
			if got := int(binary.BigEndian.Uint16(p[2:4])); got != len(p) {
				t.Fatalf("size %d: packet %d header length = %d, want %d", size, i, got, len(p))
			}
			if got := binary.BigEndian.Uint32(p[8:12]); got != uint32(7+sent) {
				t.Fatalf("size %d: packet %d sequence = %d, want %d", size, i, got, 7+sent)
			}
			for off := ipfixOverheadLen; off < len(p); off += ipfixFlowRecordLen {
				if got := binary.BigEndian.Uint32(p[off : off+4]); got != uint32(sent) {
					t.Fatalf("size %d: record %d has source %d", size, sent, got)
				}
				sent++
			}
		}
		if sent != total {
			t.Errorf("size %d: sent %d records, want %d", size, sent, total)
		}
	}
}

func TestSendRecordsContinuesAfterWriteError(t *testing.T) {
	const total = 1000
	want := len(chunkRecords(testRecords(total), defaultPacketSize))
	w := &recordingWriter{failOn: 1}
	if next := sendRecords(w, testRecords(total), 0, defaultPacketSize); next != total {
		t.Errorf("next sequence = %d, want %d", next, total)
	}
	if len(w.packets) != want {
		t.Errorf("attempted %d packets, want %d", len(w.packets), want)
	}
}
