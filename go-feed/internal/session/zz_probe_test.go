package session

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

// Rollover lands on another client's subscribe-burst session start (msgs[0]).
func TestProbeRolloverAtSubscribeStart(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2)) // a's burst = date + 1 dir; then next day
	a := addClient(m)
	subscribe(m, a, "NEXO")
	drain(t, a)
	b := addClient(m)
	subscribe(m, b, "NEXO") // first reading of new day is b's session start
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})
	fa := drain(t, a)
	t.Logf("a got %+v", fa)
	if len(fa) == 0 || !fa[0].isDate() {
		t.Errorf("client a received new-day messages with no new date: %+v", fa)
	}
}

// Same at a format switch.
func TestProbeRolloverAtFormatSwitch(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2))
	a := addClient(m)
	subscribe(m, a, "NEXO")
	drain(t, a)
	b := addClient(m)
	m.SetFormat(b, FormatJSON) // unsubscribed: nothing
	subscribe(m, b, "NEXO")
	m.Broadcast(1, "NEXO", []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: 1}})
	fa := drain(t, a)
	if len(fa) == 0 || !fa[0].isDate() {
		t.Errorf("format/subscribe: a got no date: %+v", fa)
	}
}

// A stalled write pump: how long does a date-drop hold seqMu, and is the close frame delivered?
func TestProbeStalledPump(t *testing.T) {
	m := newTestManager()
	registered := make(chan *Client, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _ := upgrader.Upgrade(w, r, nil)
		c := NewClient(conn, 1)
		m.mu.Lock(); m.clients[c.ID] = c; m.mu.Unlock()
		go writePump(c)
		registered <- c
	}))
	defer srv.Close()
	// raw TCP that never reads, small rcvbuf
	d := websocket.Dialer{NetDial: func(n, a string) (net.Conn, error) {
		c, err := net.Dial(n, a)
		if err == nil { c.(*net.TCPConn).SetReadBuffer(1024) }
		return c, err
	}}
	ws, _, err := d.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil { t.Fatal(err) }
	defer ws.Close()
	c := <-registered
	c.SetFormat(FormatJSON)
	c.SubscribeAll()
	big := make([]itch.Message, 0)
	for i := 0; i < 200000; i++ { big = append(big, itch.Message{Type: itch.MsgAddOrder, StockLocate: 1}) }
	// fill the socket until the pump stalls
	for i := 0; i < 20 && !isClosed(c); i++ { m.Broadcast(1, "NEXO", big[:5000]) ; time.Sleep(50*time.Millisecond)}
	t0 := time.Now()
	m.mu.RLock()
	m.seqMu.Lock()
	sendDateFrames(c, [][]byte{[]byte("x")})
	sendDateFrames(c, [][]byte{[]byte("y")})
	m.seqMu.Unlock()
	m.mu.RUnlock()
	t.Logf("date-drop held locks for %v; closed=%v", time.Since(t0), isClosed(c))
	ws.SetReadDeadline(time.Now().Add(3*time.Second))
	var last error
	for { if _, _, err := ws.ReadMessage(); err != nil { last = err; break } }
	t.Logf("client's final read error: %v", last)
}
