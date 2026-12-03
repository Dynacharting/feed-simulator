package itch

import (
	"encoding/binary"
	"encoding/json"
	"testing"
)

func testSnapshot() Message {
	m := BookSnapshot(7, "NEXO", []BookOrder{
		{OrderRef: 11, Side: 'B', Shares: 300, Price: 125.5},
		{OrderRef: 12, Side: 'S', Shares: 100, Price: 125.51},
	})
	m.Timestamp = 34_200_000_000_123
	return m
}

func TestBookSnapshotJSON(t *testing.T) {
	m := testSnapshot()
	data, err := EncodeJSON(&m)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Type        string `json:"type"`
		Timestamp   int64  `json:"timestamp"`
		StockLocate uint16 `json:"stockLocate"`
		Stock       string `json:"stock"`
		Orders      []struct {
			OrderRef uint64 `json:"orderRef"`
			Side     string `json:"side"`
			Shares   int32  `json:"shares"`
			Price    string `json:"price"`
		} `json:"orders"`
	}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Type != "book_snapshot" || got.Timestamp != m.Timestamp || got.StockLocate != 7 || got.Stock != "NEXO" {
		t.Fatalf("header = %+v", got)
	}
	if len(got.Orders) != 2 ||
		got.Orders[0].OrderRef != 11 || got.Orders[0].Side != "B" || got.Orders[0].Shares != 300 || got.Orders[0].Price != "125.5000" ||
		got.Orders[1].OrderRef != 12 || got.Orders[1].Side != "S" || got.Orders[1].Shares != 100 || got.Orders[1].Price != "125.5100" {
		t.Fatalf("orders = %+v", got.Orders)
	}
}

// An empty book is still a snapshot: "orders" is [], never null or absent.
func TestBookSnapshotJSONEmpty(t *testing.T) {
	m := BookSnapshot(7, "NEXO", nil)
	data, err := EncodeJSON(&m)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if o, ok := got["orders"].([]any); !ok || len(o) != 0 {
		t.Fatalf("orders = %#v, want []", got["orders"])
	}
}

func TestBookSnapshotBinary(t *testing.T) {
	m := testSnapshot()
	f := EncodeBinary(&m)
	if len(f) != 2+21+17*2 || int(binary.BigEndian.Uint16(f)) != len(f)-2 {
		t.Fatalf("frame length %d, prefix %d", len(f), binary.BigEndian.Uint16(f))
	}
	b := f[2:]
	if b[0] != 'G' || binary.BigEndian.Uint16(b[1:3]) != 7 || string(b[11:19]) != "NEXO    " || binary.BigEndian.Uint16(b[19:21]) != 2 {
		t.Fatalf("header % x", b[:21])
	}
	ts := int64(b[5])<<40 | int64(b[6])<<32 | int64(b[7])<<24 | int64(b[8])<<16 | int64(b[9])<<8 | int64(b[10])
	if ts != m.Timestamp {
		t.Fatalf("timestamp %d, want %d", ts, m.Timestamp)
	}
	o := b[21+17:]
	if binary.BigEndian.Uint64(o[0:8]) != 12 || o[8] != 'S' || binary.BigEndian.Uint32(o[9:13]) != 100 || binary.BigEndian.Uint32(o[13:17]) != Price4(125.51) {
		t.Fatalf("second order % x", o[:17])
	}
}

// A snapshot too large for one length-prefixed frame encodes to nothing, which
// the session layer treats as not delivered — it is never truncated.
func TestBookSnapshotBinaryTooLarge(t *testing.T) {
	max := (0xFFFF - 21) / 17
	m := BookSnapshot(1, "X", make([]BookOrder, max))
	if f := EncodeBinary(&m); len(f) != 2+21+17*max {
		t.Fatalf("largest snapshot: %d bytes", len(f))
	}
	m = BookSnapshot(1, "X", make([]BookOrder, max+1))
	if f := EncodeBinary(&m); f != nil {
		t.Fatalf("oversized snapshot encoded to %d bytes", len(f))
	}
}
