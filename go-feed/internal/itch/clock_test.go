package itch

import (
	"reflect"
	"testing"
	"time"
)

// day0 is an arbitrary session date; at(ns) is ns past its midnight UTC.
var day0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func at(ns int64) time.Time { return day0.Add(time.Duration(ns)) }

const daySpan = int64(24 * time.Hour)

func TestClockDistinctWithinBatch(t *testing.T) {
	// A frozen wall clock: every message must still get its own, increasing ts.
	c := NewClockAt(func() time.Time { return at(1000) })
	msgs := make([]Message, 5)
	c.Stamp(msgs)
	for i := 1; i < len(msgs); i++ {
		if msgs[i].Timestamp <= msgs[i-1].Timestamp {
			t.Fatalf("msg %d ts %d not > msg %d ts %d", i, msgs[i].Timestamp, i-1, msgs[i-1].Timestamp)
		}
	}
	if msgs[0].Timestamp != 1000 {
		t.Fatalf("first ts = %d, want wall clock 1000", msgs[0].Timestamp)
	}
}

func TestClockExecGroupSharesTimestamp(t *testing.T) {
	c := NewClockAt(func() time.Time { return at(1000) })
	msgs := []Message{
		{Type: MsgAddOrder},
		{Type: MsgOrderExecuted, ExecGroup: 7},
		{Type: MsgOrderExecuted, ExecGroup: 7},
		{Type: MsgOrderExecuted, ExecGroup: 7},
		{Type: MsgOrderExecuted, ExecGroup: 8},
		{Type: MsgOrderDelete},
	}
	c.Stamp(msgs)
	if msgs[1].Timestamp != msgs[2].Timestamp || msgs[2].Timestamp != msgs[3].Timestamp {
		t.Fatalf("one aggressor's executions differ: %d %d %d", msgs[1].Timestamp, msgs[2].Timestamp, msgs[3].Timestamp)
	}
	if msgs[1].Timestamp <= msgs[0].Timestamp {
		t.Fatal("group ts not after preceding message")
	}
	if msgs[4].Timestamp <= msgs[3].Timestamp {
		t.Fatal("a different aggressor must get a new timestamp")
	}
	if msgs[5].Timestamp <= msgs[4].Timestamp {
		t.Fatal("message after a group must get a new timestamp")
	}
}

func TestClockMonotoneAcrossBatchesAndBackwardJitter(t *testing.T) {
	now := at(5000)
	c := NewClockAt(func() time.Time { return now })
	a := make([]Message, 3)
	c.Stamp(a)
	now = at(4000) // wall clock steps back a little
	b := make([]Message, 2)
	c.Stamp(b)
	if b[0].Timestamp <= a[2].Timestamp {
		t.Fatalf("batch 2 ts %d not after batch 1 ts %d", b[0].Timestamp, a[2].Timestamp)
	}
	now = at(9000) // wall clock moves ahead: follow it
	d := make([]Message, 1)
	c.Stamp(d)
	if d[0].Timestamp != 9000 {
		t.Fatalf("ts = %d, want wall clock 9000", d[0].Timestamp)
	}
}

func TestClockSessionStartCarriesDate(t *testing.T) {
	c := NewClockAt(func() time.Time { return at(3600 * int64(time.Second)) })
	msgs := []Message{SessionStart(), {Type: MsgStockDirectory}}
	if rolls := c.Stamp(msgs); rolls != nil {
		t.Fatalf("first stamp reported a rollover: %+v", rolls)
	}
	if msgs[0].Date != "2026-12-01" {
		t.Fatalf("session start date = %q, want 2026-12-01", msgs[0].Date)
	}
	if msgs[1].Date != "" {
		t.Fatalf("non-session-start message got date %q", msgs[1].Date)
	}
}

// The session clock is driven across midnight: the first message of the new
// day is preceded by a session start carrying the new date, and the date and
// timestamp of every message reconstruct the instant that was read.
func TestClockMidnightRollover(t *testing.T) {
	now := at(daySpan - int64(time.Second)) // 23:59:59 on 2026-12-01
	c := NewClockAt(func() time.Time { return now })

	a := []Message{SessionStart(), {Type: MsgAddOrder}}
	if rolls := c.Stamp(a); rolls != nil {
		t.Fatalf("same-day stamp reported a rollover: %+v", rolls)
	}

	now = at(daySpan + 1000) // 00:00:00.000001 on 2026-12-02
	b := []Message{{Type: MsgOrderDelete}, {Type: MsgOrderCancel}}
	rolls := c.Stamp(b)
	if len(rolls) != 1 {
		t.Fatalf("got %d rollovers, want 1", len(rolls))
	}
	r := rolls[0]
	if r.Before != 0 {
		t.Fatalf("rollover before index %d, want 0", r.Before)
	}
	if !IsSessionStart(&r.Msg) || r.Msg.Date != "2026-12-02" {
		t.Fatalf("rollover message = %+v, want session start dated 2026-12-02", r.Msg)
	}
	if r.Msg.Timestamp != 1000 {
		t.Fatalf("rollover ts = %d, want 1000 (new day restarts)", r.Msg.Timestamp)
	}
	if b[0].Timestamp <= r.Msg.Timestamp || b[1].Timestamp <= b[0].Timestamp {
		t.Fatalf("new-day stream not increasing: date %d, msgs %d %d", r.Msg.Timestamp, b[0].Timestamp, b[1].Timestamp)
	}

	// date + timestamp gives back the instant on both sides of midnight.
	got := func(date string, ts int64) time.Time {
		d, err := time.Parse(time.DateOnly, date)
		if err != nil {
			t.Fatal(err)
		}
		return d.Add(time.Duration(ts))
	}
	if g := got(a[0].Date, a[1].Timestamp); g.Before(at(daySpan-int64(time.Second))) || !g.Before(at(daySpan)) {
		t.Fatalf("old-day message reconstructs to %v", g)
	}
	if g := got(r.Msg.Date, b[0].Timestamp); !g.After(at(daySpan)) || g.After(at(daySpan+int64(time.Millisecond))) {
		t.Fatalf("new-day message reconstructs to %v", g)
	}

	// Later batches on the same new day report nothing further.
	now = at(daySpan + 5000)
	if rolls := c.Stamp(make([]Message, 3)); rolls != nil {
		t.Fatalf("second new-day batch reported a rollover: %+v", rolls)
	}
}

// A rollover in the middle of a batch is placed before the first new-day
// message, not at the start of the batch.
func TestClockRolloverMidBatch(t *testing.T) {
	readings := []time.Time{
		at(daySpan - 2000), // 1st stamp: establishes 2026-12-01
		at(daySpan - 1000), // msg 0 of batch, old day
		at(daySpan + 500),  // msg 1: new day -> rollover
		at(daySpan + 600),  // msg 1 restamped after the date
		at(daySpan + 700),  // msg 2
	}
	i := 0
	c := NewClockAt(func() time.Time { r := readings[i]; i++; return r })
	c.Stamp(make([]Message, 1))

	msgs := make([]Message, 3)
	rolls := c.Stamp(msgs)
	if len(rolls) != 1 || rolls[0].Before != 1 {
		t.Fatalf("rollovers = %+v, want one before index 1", rolls)
	}
	if rolls[0].Msg.Date != "2026-12-02" || rolls[0].Msg.Timestamp != 500 {
		t.Fatalf("rollover = %+v", rolls[0].Msg)
	}
	if msgs[0].Timestamp != daySpan-1000 || msgs[1].Timestamp != 600 || msgs[2].Timestamp != 700 {
		t.Fatalf("timestamps %d %d %d", msgs[0].Timestamp, msgs[1].Timestamp, msgs[2].Timestamp)
	}
}

// A session start that is itself the first new-day message takes the new date
// and needs no inserted copy — but the day still changed for every other
// stream, so Stamp reports it as an InPlace rollover (ENC-1868).
func TestClockRolloverAtSessionStart(t *testing.T) {
	now := at(daySpan - 1)
	c := NewClockAt(func() time.Time { return now })
	c.Stamp(make([]Message, 1))
	now = at(daySpan + 10)
	msgs := []Message{SessionStart(), {Type: MsgStockDirectory}}
	rolls := c.Stamp(msgs)
	if msgs[0].Date != "2026-12-02" {
		t.Fatalf("date = %q, want 2026-12-02", msgs[0].Date)
	}
	if len(rolls) != 1 || !rolls[0].InPlace || rolls[0].Before != 0 {
		t.Fatalf("rollovers = %+v, want one InPlace at index 0", rolls)
	}
	if !reflect.DeepEqual(rolls[0].Msg, msgs[0]) {
		t.Fatalf("rollover msg %+v is not the in-place session start %+v", rolls[0].Msg, msgs[0])
	}

	// A session start later on the same new day reports nothing.
	now = at(daySpan + 20)
	if rolls := c.Stamp([]Message{SessionStart()}); rolls != nil {
		t.Fatalf("same-day session start reported %+v", rolls)
	}
}

// A session start mid-batch that lands on the rollover is reported in place at
// its own index, and the inserted kind is never reported for it.
func TestClockRolloverAtSessionStartMidBatch(t *testing.T) {
	readings := []time.Time{
		at(daySpan - 2000), // establishes 2026-12-01
		at(daySpan - 1000), // msg 0, old day
		at(daySpan + 500),  // msg 1 (session start): new day
		at(daySpan + 600),  // msg 2
	}
	i := 0
	c := NewClockAt(func() time.Time { r := readings[i]; i++; return r })
	c.Stamp(make([]Message, 1))
	msgs := []Message{{Type: MsgOrderDelete}, SessionStart(), {Type: MsgOrderDelete}}
	rolls := c.Stamp(msgs)
	if len(rolls) != 1 || !rolls[0].InPlace || rolls[0].Before != 1 || rolls[0].Msg.Date != "2026-12-02" {
		t.Fatalf("rollovers = %+v, want one InPlace at index 1 dated 2026-12-02", rolls)
	}
	if msgs[1].Timestamp != 500 || msgs[2].Timestamp != 600 {
		t.Fatalf("timestamps %d %d", msgs[1].Timestamp, msgs[2].Timestamp)
	}
}

// A clock stepping back across midnight is jitter, not a day change: the
// session date and the sequence both hold.
func TestClockBackwardAcrossMidnightIsJitter(t *testing.T) {
	now := at(daySpan + 10) // 2026-12-02 00:00:00.00000001
	c := NewClockAt(func() time.Time { return now })
	a := []Message{SessionStart()}
	c.Stamp(a)
	now = at(daySpan - 10) // back to 2026-12-01 23:59:59.99999999
	b := []Message{SessionStart(), {Type: MsgOrderDelete}}
	if rolls := c.Stamp(b); rolls != nil {
		t.Fatalf("backward step reported rollover %+v", rolls)
	}
	if b[0].Date != "2026-12-02" || b[0].Timestamp <= a[0].Timestamp || b[1].Timestamp <= b[0].Timestamp {
		t.Fatalf("after backward step: date %q ts %d %d (prev %d)", b[0].Date, b[0].Timestamp, b[1].Timestamp, a[0].Timestamp)
	}
}

func TestSessionStartJSON(t *testing.T) {
	m := SessionStart()
	m.Timestamp = 42
	m.Date = "2026-12-01"
	data, err := EncodeJSON(&m)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"date":"2026-12-01","eventCode":"O","stockLocate":0,"timestamp":42,"type":"system_event","tz":"UTC"}`
	if string(data) != want {
		t.Fatalf("got  %s\nwant %s", data, want)
	}

	// A system event with no date stays plain ITCH.
	q := Message{Type: MsgSystemEvent, EventCode: EventStartOfMarket, Timestamp: 7}
	data, _ = EncodeJSON(&q)
	if want := `{"eventCode":"Q","stockLocate":0,"timestamp":7,"type":"system_event"}`; string(data) != want {
		t.Fatalf("got  %s\nwant %s", data, want)
	}

	// Binary stays the 12-byte ITCH system event.
	if b := EncodeBinary(&m); len(b) != 2+12 {
		t.Fatalf("binary session start = %d bytes, want 14 (len prefix + 12)", len(b))
	}
}
