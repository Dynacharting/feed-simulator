package session

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

// Over a real WebSocket, a client disconnected for a dropped date receives a
// close frame naming why (1013 "try again later" plus dateDropReason).
func TestDateDropCloseFrameOnTheWire(t *testing.T) {
	m := newTestManager()
	registered := make(chan *Client, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		// A zero-slot buffer and no write pump: the session start cannot be queued.
		c := addClientBuf(m, 0)
		c.Conn = conn
		registered <- c
	}))
	defer srv.Close()

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer ws.Close()
	c := <-registered
	m.Subscribe(c, nil, true, nil)
	assertDisconnectedForDate(t, c)

	ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, err = ws.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.CloseTryAgainLater || ce.Text != dateDropReason {
		t.Fatalf("read err = %v, want close 1013 %q", err, dateDropReason)
	}
}

// addClientBuf registers a client whose send buffer holds n frames.
func addClientBuf(m *Manager, n int) *Client {
	c := NewClient(nil, n)
	m.mu.Lock()
	m.clients[c.ID] = c
	m.mu.Unlock()
	return c
}

func isClosed(c *Client) bool {
	select {
	case <-c.Done():
		return true
	default:
		return false
	}
}

func assertDisconnectedForDate(t *testing.T, c *Client) {
	t.Helper()
	if !isClosed(c) {
		t.Fatal("client whose session date could not be queued is still connected")
	}
	if c.CloseReason() != dateDropReason {
		t.Fatalf("close reason = %q, want %q", c.CloseReason(), dateDropReason)
	}
}

// ENC-1866: a client whose send buffer is full at midnight cannot be sent the
// new session date. It is disconnected with a close reason, and nothing of the
// new day is ever queued for it — it is never left reading new-day timestamps
// against the old date. Other clients are unaffected.
func TestFullBufferAtRolloverDisconnects(t *testing.T) {
	m := newTestManager()
	now := time.Date(2026, 12, 1, 23, 59, 59, 900_000_000, time.UTC)
	m.clock = itch.NewClockAt(func() time.Time { return now })

	// slow holds exactly its subscribe burst: date + 1 directory entry.
	slow := addClientBuf(m, 2)
	healthy := addClient(m)
	subscribe(m, slow, "NEXO")
	subscribe(m, healthy, "NEXO")
	drain(t, healthy)

	// An old-day order that does not fit is dropped and counted, as before;
	// that alone is not a reason to disconnect.
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgAddOrder, StockLocate: 1}})
	if slow.Dropped != 1 || isClosed(slow) {
		t.Fatalf("old-day drop: Dropped=%d closed=%v, want 1 and still connected", slow.Dropped, isClosed(slow))
	}
	drain(t, healthy)

	now = time.Date(2026, 12, 2, 0, 0, 0, 5_000, time.UTC)
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})
	assertDisconnectedForDate(t, slow)

	// Everything queued for slow is from the old day: its subscribe burst.
	fs := drain(t, slow)
	if len(fs) != 2 || !fs[0].isDate() || fs[0].Date != "2026-12-01" || fs[1].Type != "stock_directory" {
		t.Fatalf("slow client's queue = %+v, want only its 2026-12-01 subscribe burst", fs)
	}

	// Its buffer now has room, but a closed client is sent nothing further.
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderCancel, StockLocate: 1}})
	if fs := drain(t, slow); len(fs) != 0 {
		t.Fatalf("disconnected client was queued %+v after the date it missed", fs)
	}

	fh := drain(t, healthy)
	if len(fh) != 3 || !fh[0].isDate() || fh[0].Date != "2026-12-02" || fh[1].Type != "order_delete" || fh[2].Type != "order_cancel" {
		t.Fatalf("healthy client got %+v, want new date, order_delete, order_cancel", fh)
	}
	if isClosed(healthy) {
		t.Fatal("healthy client was disconnected")
	}

	// It reconnects, resubscribes, and gets the new date first.
	again := addClient(m)
	subscribe(m, again, "NEXO")
	if fa := drain(t, again); len(fa) == 0 || !fa[0].isDate() || fa[0].Date != "2026-12-02" {
		t.Fatalf("resubscribed client got %+v, want 2026-12-02 first", fa)
	}
}

// The usual reason a buffer is full is a write pump stuck on a slow peer. Then
// disconnecting it must not hold the manager's locks while the close frame
// waits for the stuck pump: the rollover returns promptly for everyone.
func TestDateDropWithStalledWritePumpDoesNotBlock(t *testing.T) {
	m := newTestManager()
	now := time.Date(2026, 12, 1, 23, 59, 59, 900_000_000, time.UTC)
	m.clock = itch.NewClockAt(func() time.Time { return now })

	registered := make(chan *Client, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		c := addClientBuf(m, 2)
		c.Conn = conn
		go writePump(c)
		registered <- c
	}))
	defer srv.Close()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer ws.Close() // the peer never reads
	slow := <-registered

	// Stall the pump in WriteMessage on a frame far larger than the socket
	// buffers, then fill the queue behind it.
	slow.Send(make([]byte, 64<<20))
	for deadline := time.Now().Add(5 * time.Second); len(slow.sendCh) != 0; {
		if time.Now().After(deadline) {
			t.Fatal("write pump never picked up the large frame")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // let it block in the write
	subscribe(m, slow, "NEXO")        // date + 1 directory: queue full

	now = time.Date(2026, 12, 2, 0, 0, 0, 5_000, time.UTC)
	start := time.Now()
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})
	if d := time.Since(start); d > closeWait/4 {
		t.Fatalf("rollover took %v with a stalled client; it must not wait on that client's socket", d)
	}
	assertDisconnectedForDate(t, slow)
}

// Midnight inside another client's subscribe burst: an existing client with a
// full buffer is disconnected the same way.
func TestFullBufferAtRolloverDuringAnotherSubscribe(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2 + 5)) // as TestRolloverDuringAnotherSubscribe
	slow := addClientBuf(m, 2)
	subscribe(m, slow, "NEXO") // fills it: date + 1 directory

	b := addClient(m)
	subscribe(m, b, "*")
	assertDisconnectedForDate(t, slow)
	if fs := drain(t, slow); len(fs) != 2 || fs[0].Date != "2026-12-01" {
		t.Fatalf("slow client's queue = %+v, want only its old-day subscribe burst", fs)
	}
	if isClosed(b) {
		t.Fatal("subscribing client was disconnected")
	}
}

// The subscriber's own session start cannot be queued: it is disconnected and
// receives no directory (nothing that counts from a date it does not have).
func TestSubscribeDateDropDisconnects(t *testing.T) {
	m := newTestManager()
	c := addClientBuf(m, 0)
	subscribe(m, c, "*")
	assertDisconnectedForDate(t, c)
	if n := len(c.sendCh); n != 0 {
		t.Fatalf("client got %d frames after its date was dropped", n)
	}
}

// A format switch re-sends the session start; if it cannot be queued the
// client is disconnected rather than left without a date in its new format.
func TestFormatSwitchDateDropDisconnects(t *testing.T) {
	m := newTestManager()
	c := addClientBuf(m, 2)
	handleControl(c, m, &controlMessage{Action: "format", Format: "binary"})
	subscribe(m, c, "NEXO") // fills it
	handleControl(c, m, &controlMessage{Action: "format", Format: "json"})
	assertDisconnectedForDate(t, c)

	<-c.sendCh // its binary subscribe burst, freeing the buffer
	<-c.sendCh
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})
	if n := len(c.sendCh); n != 0 {
		t.Fatalf("client got %d frames after its date was dropped", n)
	}
}
