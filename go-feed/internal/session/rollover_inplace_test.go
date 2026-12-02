package session

import (
	"testing"

	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

// ENC-1868: when the first clock reading of a new day is itself a session
// start — another client's subscribe, a format switch — the day has still
// rolled for every client. Each first-event path below puts midnight exactly
// on that session start and checks that every other subscribed client gets the
// new date before its first new-day message, and the stamping client gets it
// exactly once.

func dates(fs []frame) []string {
	var out []string
	for _, f := range fs {
		if f.isDate() {
			out = append(out, f.Date)
		}
	}
	return out
}

func deleteOn(m *Manager, locate uint16) {
	m.Broadcast(locate, "", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: locate}})
}

// Midnight lands on another client's subscribe.
func TestRolloverOnAnotherSubscribe(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2)) // a's subscribe: date + 1 directory
	a, b := addClient(m), addClient(m)
	subscribe(m, a, "NEXO")
	if d := dates(drain(t, a)); len(d) != 1 || d[0] != "2026-12-01" {
		t.Fatalf("a's subscribe dates = %v", d)
	}

	subscribe(m, b, "NEXO") // b's session start is the first new-day reading
	deleteOn(m, 1)

	fa := drain(t, a)
	if len(fa) != 2 || !fa[0].isDate() || fa[0].Date != "2026-12-02" || fa[1].Type != "order_delete" {
		t.Fatalf("a got %+v, want the new date then order_delete", fa)
	}
	if fa[1].Timestamp <= fa[0].Timestamp {
		t.Fatalf("a's new-day order_delete ts %d not after its date ts %d", fa[1].Timestamp, fa[0].Timestamp)
	}
	fb := drain(t, b)
	if d := dates(fb); len(d) != 1 || d[0] != "2026-12-02" || !fb[0].isDate() {
		t.Fatalf("b got dates %v in %+v, want exactly one new date, first", d, fb)
	}
	if fb[len(fb)-1].Type != "order_delete" {
		t.Fatalf("b's last frame = %s, want order_delete", fb[len(fb)-1].Type)
	}
}

// Midnight lands on a subscribed client's resubscribe: it is the stamping
// client, so it gets the date once, in its own burst.
func TestRolloverOnOwnResubscribe(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(4)) // a's and b's subscribes
	a, b := addClient(m), addClient(m)
	subscribe(m, a, "NEXO")
	subscribe(m, b, "NEXO")
	drain(t, a)
	drain(t, b)

	subscribe(m, b, "QBIT")
	if fa := drain(t, a); len(fa) != 1 || fa[0].Date != "2026-12-02" {
		t.Fatalf("a got %+v, want the new date", fa)
	}
	if d := dates(drain(t, b)); len(d) != 1 || d[0] != "2026-12-02" {
		t.Fatalf("b got dates %v, want exactly one new date", d)
	}
}

// Midnight lands on a subscribed client's format switch.
func TestRolloverOnFormatSwitch(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(4)) // b's binary subscribe, then a's
	a, b := addClient(m), addClient(m)
	handleControl(b, m, &controlMessage{Action: "format", Format: "binary"})
	subscribe(m, b, "NEXO")
	for len(b.sendCh) > 0 {
		<-b.sendCh // binary frames
	}
	subscribe(m, a, "NEXO")
	drain(t, a)

	handleControl(b, m, &controlMessage{Action: "format", Format: "json"}) // first new-day reading
	deleteOn(m, 1)

	fa := drain(t, a)
	if len(fa) != 2 || !fa[0].isDate() || fa[0].Date != "2026-12-02" || fa[1].Type != "order_delete" {
		t.Fatalf("a got %+v, want the new date then order_delete", fa)
	}
	fb := drain(t, b)
	if len(fb) != 2 || !fb[0].isDate() || fb[0].Date != "2026-12-02" || fb[1].Type != "order_delete" {
		t.Fatalf("b got %+v, want one new date then order_delete", fb)
	}
}

// A session start inside a broadcast batch that lands on the rollover goes out
// as the date to every subscribed client, once — not also through the symbol
// fan-out. (No producer sends one today; the path must still be right.)
func TestRolloverOnBroadcastSessionStart(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(4))
	a, c := addClient(m), addClient(m)
	subscribe(m, a, "NEXO")
	subscribe(m, c, "QBIT")
	drain(t, a)
	drain(t, c)

	m.Broadcast(1, "NEXO", []itch.Message{itch.SessionStart(), {Type: itch.MsgOrderDelete, StockLocate: 1}})
	fa := drain(t, a)
	if len(fa) != 2 || !fa[0].isDate() || fa[0].Date != "2026-12-02" || fa[1].Type != "order_delete" {
		t.Fatalf("a got %+v, want one new date then order_delete", fa)
	}
	if fc := drain(t, c); len(fc) != 1 || fc[0].Date != "2026-12-02" {
		t.Fatalf("other-symbol client got %+v, want the new date", fc)
	}
}

// ENC-1866 holds on these paths too: a client whose buffer is full when
// midnight lands on another client's subscribe or format switch is
// disconnected, and the stamping client is not.
func TestFullBufferAtRolloverOnAnotherSubscribe(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2))
	slow := addClientBuf(m, 2)
	subscribe(m, slow, "NEXO") // fills it

	b := addClient(m)
	subscribe(m, b, "NEXO")
	assertDisconnectedForDate(t, slow)
	if isClosed(b) {
		t.Fatal("subscribing client was disconnected")
	}
}

func TestFullBufferAtRolloverOnFormatSwitch(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(4))
	slow := addClientBuf(m, 2)
	subscribe(m, slow, "NEXO") // fills it
	b := addClient(m)
	subscribe(m, b, "NEXO")

	handleControl(b, m, &controlMessage{Action: "format", Format: "binary"})
	assertDisconnectedForDate(t, slow)
	if isClosed(b) {
		t.Fatal("switching client was disconnected")
	}
}
