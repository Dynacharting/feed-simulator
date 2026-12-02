package session

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

type frame struct {
	Type      string `json:"type"`
	Timestamp int64  `json:"timestamp"`
	EventCode string `json:"eventCode"`
	Date      string `json:"date"`
	TZ        string `json:"tz"`
	Locate    uint16 `json:"stockLocate"`
}

func (f frame) isDate() bool { return f.Type == "system_event" && f.Date != "" }

// drain returns every JSON frame queued for c so far.
func drain(t *testing.T, c *Client) []frame {
	t.Helper()
	var out []frame
	for {
		select {
		case data := <-c.sendCh:
			var f frame
			if err := json.Unmarshal(data, &f); err != nil {
				t.Fatalf("bad frame %s: %v", data, err)
			}
			out = append(out, f)
		default:
			return out
		}
	}
}

func addClient(m *Manager) *Client {
	c := NewClient(nil, 1<<16)
	m.mu.Lock()
	m.clients[c.ID] = c
	m.mu.Unlock()
	return c
}

func subscribe(m *Manager, c *Client, syms ...string) {
	handleControl(c, m, &controlMessage{Action: "subscribe", Symbols: syms})
}

// A fresh subscription receives the session date first, then the stock
// directory, then market data.
func TestSubscribeSendsSessionDateFirst(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(func() time.Time {
		return time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
	})
	c := addClient(m)
	subscribe(m, c, "*")
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgAddOrder, StockLocate: 1}})

	fs := drain(t, c)
	if len(fs) != len(m.Symbols())+2 {
		t.Fatalf("got %d frames, want date + %d directory + 1 order", len(fs), len(m.Symbols()))
	}
	if !fs[0].isDate() || fs[0].EventCode != "O" || fs[0].Date != "2026-12-01" || fs[0].TZ != "UTC" || fs[0].Locate != 0 {
		t.Fatalf("first frame = %+v, want session start dated 2026-12-01 UTC", fs[0])
	}
	for i, f := range fs[1 : len(fs)-1] {
		if f.Type != "stock_directory" {
			t.Fatalf("frame %d = %s, want stock_directory", i+1, f.Type)
		}
	}
	if fs[len(fs)-1].Type != "add_order" {
		t.Fatalf("last frame = %s, want add_order", fs[len(fs)-1].Type)
	}
}

// Under live producers, nothing reaches a subscribing client ahead of its
// session date: the subscription takes effect only after the date is queued.
func TestSubscribeDateBeforeAnyOrderUnderConcurrency(t *testing.T) {
	m := newTestManager()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(loc uint16) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				m.Broadcast(loc, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: loc}})
			}
		}(uint16(p + 1))
	}

	clients := make([]*Client, 50)
	for i := range clients {
		clients[i] = addClient(m)
		if i%2 == 0 {
			subscribe(m, clients[i], "*")
		} else {
			subscribe(m, clients[i], "NEXO")
		}
	}
	close(stop)
	wg.Wait()

	for i, c := range clients {
		fs := drain(t, c)
		if len(fs) == 0 || !fs[0].isDate() {
			t.Fatalf("client %d: first frame %+v, want the session date", i, fs)
		}
		seenOrder := false
		for _, f := range fs[1:] {
			switch f.Type {
			case "stock_directory":
				if seenOrder {
					t.Fatalf("client %d: directory after market data", i)
				}
			case "order_delete":
				seenOrder = true
			}
		}
	}
}

// The session clock is driven across midnight. Every subscribed client — on
// any symbol — gets the new date before its first message of the new day;
// a client subscribed to nothing gets nothing.
func TestBroadcastMidnightRollover(t *testing.T) {
	m := newTestManager()
	now := time.Date(2026, 12, 1, 23, 59, 59, 900_000_000, time.UTC)
	m.clock = itch.NewClockAt(func() time.Time { return now })

	a, b, idle := addClient(m), addClient(m), addClient(m)
	subscribe(m, a, "NEXO") // locate 1
	syms := m.Symbols()
	subscribe(m, b, syms[1].Ticker)
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgAddOrder, StockLocate: 1}})
	drain(t, a)
	drain(t, b)

	now = time.Date(2026, 12, 2, 0, 0, 0, 5_000, time.UTC)
	m.Broadcast(1, "NEXO", []itch.Message{
		{Type: itch.MsgOrderDelete, StockLocate: 1},
		{Type: itch.MsgOrderCancel, StockLocate: 1},
	})
	fa := drain(t, a)
	if len(fa) != 3 || !fa[0].isDate() || fa[0].Date != "2026-12-02" {
		t.Fatalf("client on the rolling symbol got %+v, want new date then 2 messages", fa)
	}
	if fa[1].Type != "order_delete" || fa[1].Timestamp <= fa[0].Timestamp || fa[0].Timestamp >= int64(time.Millisecond) {
		t.Fatalf("new-day frames %+v", fa)
	}

	fb := drain(t, b)
	if len(fb) != 1 || !fb[0].isDate() || fb[0].Date != "2026-12-02" {
		t.Fatalf("client on another symbol got %+v, want only the new date", fb)
	}
	m.Broadcast(syms[1].LocateCode, syms[1].Ticker, []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: syms[1].LocateCode}})
	fb = drain(t, b)
	if len(fb) != 1 || fb[0].Type != "order_delete" {
		t.Fatalf("after rollover, other symbol got %+v, want 1 order_delete and no second date", fb)
	}

	if fi := drain(t, idle); len(fi) != 0 {
		t.Fatalf("unsubscribed client got %+v", fi)
	}
}

// steppingClock reads 23:59:59.999999 for the first n readings and
// 00:00:00.000001 + i ns on the next day after that.
func steppingClock(n int) func() time.Time {
	i := 0
	return func() time.Time {
		i++
		if i <= n {
			return time.Date(2026, 12, 1, 23, 59, 59, 999_999_000+i, time.UTC)
		}
		return time.Date(2026, 12, 2, 0, 0, 0, 1_000+i, time.UTC)
	}
}

// Midnight inside a batch: old-day messages stay before the new date, new-day
// messages follow it.
func TestBroadcastRolloverMidBatch(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(1 + 30 + 2)) // a's subscribe (date + 30 dir), then 2 old-day msgs
	a := addClient(m)
	subscribe(m, a, "*")
	drain(t, a)

	m.Broadcast(1, "NEXO", []itch.Message{
		{Type: itch.MsgAddOrder, StockLocate: 1},
		{Type: itch.MsgOrderDelete, StockLocate: 1},
		{Type: itch.MsgOrderCancel, StockLocate: 1},
		{Type: itch.MsgOrderDelete, StockLocate: 1},
	})
	fs := drain(t, a)
	got := make([]string, len(fs))
	for i, f := range fs {
		got[i] = f.Type
		if f.isDate() {
			got[i] = "date:" + f.Date
		}
	}
	want := []string{"add_order", "order_delete", "date:2026-12-02", "order_cancel", "order_delete"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

// Midnight inside one client's subscribe burst must still reach every other
// subscribed client: the clock rolls for everyone.
func TestRolloverDuringAnotherSubscribe(t *testing.T) {
	m := newTestManager()
	// a's subscribe: date + 1 directory = 2 readings; then b's subscribe rolls
	// after its date + 4 directory entries.
	m.clock = itch.NewClockAt(steppingClock(2 + 5))
	a, b := addClient(m), addClient(m)
	subscribe(m, a, "NEXO")
	drain(t, a)

	subscribe(m, b, "*")
	fb := drain(t, b)
	dates := 0
	for _, f := range fb {
		if f.isDate() {
			dates++
		}
	}
	if dates != 2 || fb[len(fb)-1].Type != "stock_directory" {
		t.Fatalf("subscriber got %d dates (want old + new) in %d frames", dates, len(fb))
	}

	fa := drain(t, a)
	if len(fa) != 1 || !fa[0].isDate() || fa[0].Date != "2026-12-02" {
		t.Fatalf("existing client got %+v, want the new date", fa)
	}
}

// A binary session start carries no date, so switching a subscribed client to
// JSON sends it a dated one before any JSON market data.
func TestFormatSwitchToJSONResendsDate(t *testing.T) {
	m := newTestManager()
	c := addClient(m)
	handleControl(c, m, &controlMessage{Action: "format", Format: "binary"})
	subscribe(m, c, "NEXO")
	for len(c.sendCh) > 0 {
		<-c.sendCh // binary frames
	}
	handleControl(c, m, &controlMessage{Action: "format", Format: "json"})
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})

	fs := drain(t, c)
	if len(fs) != 2 || !fs[0].isDate() || fs[1].Type != "order_delete" {
		t.Fatalf("after switch to json got %+v, want date then order_delete", fs)
	}

	// Switching format before subscribing sends nothing.
	d := addClient(m)
	handleControl(d, m, &controlMessage{Action: "format", Format: "json"})
	if n := len(d.sendCh); n != 0 {
		t.Fatalf("unsubscribed client got %d frames on format switch", n)
	}
}
