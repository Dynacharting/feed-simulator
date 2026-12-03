package session

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/ndrandal/feed-simulator/go-feed/internal/engine"
	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
	"github.com/ndrandal/feed-simulator/go-feed/internal/orderbook"
	"github.com/ndrandal/feed-simulator/go-feed/internal/symbol"
)

// --- a minimal L3 consumer, as a client of /feed would write it ---

// l3Order is one order in the consumer's book. Prices are kept as ITCH
// 4-decimal fixed point, the precision both wire formats carry.
type l3Order struct {
	ref    uint64
	side   byte
	shares int64
	price  uint32
	seq    uint64 // arrival order: time priority within a level
}

// l3Book is one symbol's book rebuilt from a snapshot plus live messages.
type l3Book struct {
	orders map[uint64]*l3Order
	seq    uint64
	errs   []string // live messages that did not apply cleanly
}

func newL3Book() *l3Book { return &l3Book{orders: map[uint64]*l3Order{}} }

func (b *l3Book) add(ref uint64, side byte, shares int64, price uint32) {
	if _, dup := b.orders[ref]; dup {
		b.errs = append(b.errs, fmt.Sprintf("add of resting order %d", ref))
	}
	b.seq++
	b.orders[ref] = &l3Order{ref: ref, side: side, shares: shares, price: price, seq: b.seq}
}

func (b *l3Book) reduce(ref uint64, n int64) {
	o, ok := b.orders[ref]
	if !ok {
		b.errs = append(b.errs, fmt.Sprintf("reduce of unknown order %d", ref))
		return
	}
	o.shares -= n
	if o.shares < 0 {
		b.errs = append(b.errs, fmt.Sprintf("order %d reduced below zero", ref))
	}
	if o.shares <= 0 {
		delete(b.orders, ref)
	}
}

func (b *l3Book) remove(ref uint64) *l3Order {
	o, ok := b.orders[ref]
	if !ok {
		b.errs = append(b.errs, fmt.Sprintf("delete of unknown order %d", ref))
		return nil
	}
	delete(b.orders, ref)
	return o
}

// lines renders the book in priority order: bids best first, then asks best
// first, each level oldest first — the order the snapshot lists them in.
func (b *l3Book) lines() []string {
	os := make([]*l3Order, 0, len(b.orders))
	for _, o := range b.orders {
		os = append(os, o)
	}
	sort.Slice(os, func(i, j int) bool {
		a, c := os[i], os[j]
		if a.side != c.side {
			return a.side == 'B'
		}
		if a.price != c.price {
			if a.side == 'B' {
				return a.price > c.price
			}
			return a.price < c.price
		}
		return a.seq < c.seq
	})
	out := make([]string, len(os))
	for i, o := range os {
		out[i] = fmt.Sprintf("%d %c %d @ %d", o.ref, o.side, o.shares, o.price)
	}
	return out
}

func serverLines(orders []itch.BookOrder) []string {
	out := make([]string, len(orders))
	for i, o := range orders {
		out[i] = fmt.Sprintf("%d %c %d @ %d", o.OrderRef, o.Side, o.Shares, itch.Price4(o.Price))
	}
	return out
}

// event is one decoded wire message, reduced to what an L3 consumer needs.
type event struct {
	typ       byte // ITCH type letter; 'G' for a book snapshot
	locate    uint16
	timestamp int64
	ref, orig uint64
	side      byte
	shares    int64
	price     uint32
	orders    []l3Order // 'G' only
}

func parsePrice4(t *testing.T, s string) uint32 {
	t.Helper()
	whole, frac, ok := strings.Cut(s, ".")
	w, err1 := strconv.ParseUint(whole, 10, 32)
	f, err2 := strconv.ParseUint(frac, 10, 32)
	if !ok || len(frac) != 4 || err1 != nil || err2 != nil {
		t.Fatalf("bad price %q", s)
	}
	return uint32(w*10000 + f)
}

func decodeJSONEvent(t *testing.T, data []byte) event {
	t.Helper()
	var m struct {
		Type         string `json:"type"`
		Timestamp    int64  `json:"timestamp"`
		StockLocate  uint16 `json:"stockLocate"`
		OrderRef     uint64 `json:"orderRef"`
		OrigOrderRef uint64 `json:"origOrderRef"`
		Side         string `json:"side"`
		Shares       int64  `json:"shares"`
		Price        string `json:"price"`
		Orders       []struct {
			OrderRef uint64 `json:"orderRef"`
			Side     string `json:"side"`
			Shares   int64  `json:"shares"`
			Price    string `json:"price"`
		} `json:"orders"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("bad JSON frame %s: %v", data, err)
	}
	types := map[string]byte{
		"system_event": 'S', "stock_directory": 'R', "add_order": 'A', "add_order_mpid": 'F',
		"order_executed": 'E', "order_cancel": 'X', "order_delete": 'D', "order_replace": 'U',
		"trade": 'P', "book_snapshot": 'G',
	}
	e := event{typ: types[m.Type], locate: m.StockLocate, timestamp: m.Timestamp,
		ref: m.OrderRef, orig: m.OrigOrderRef, shares: m.Shares}
	if e.typ == 0 {
		t.Fatalf("unknown JSON type %q", m.Type)
	}
	if m.Side != "" {
		e.side = m.Side[0]
	}
	if m.Price != "" {
		e.price = parsePrice4(t, m.Price)
	}
	for _, o := range m.Orders {
		e.orders = append(e.orders, l3Order{ref: o.OrderRef, side: o.Side[0], shares: o.Shares, price: parsePrice4(t, o.Price)})
	}
	return e
}

func ts6(b []byte) int64 {
	return int64(b[0])<<40 | int64(b[1])<<32 | int64(b[2])<<24 | int64(b[3])<<16 | int64(b[4])<<8 | int64(b[5])
}

func decodeBinaryEvent(t *testing.T, data []byte) event {
	t.Helper()
	if len(data) < 2 || int(binary.BigEndian.Uint16(data))+2 != len(data) {
		t.Fatalf("bad binary frame length %d", len(data))
	}
	b := data[2:]
	e := event{typ: b[0], locate: binary.BigEndian.Uint16(b[1:3]), timestamp: ts6(b[5:11])}
	u32 := func(i int) uint32 { return binary.BigEndian.Uint32(b[i : i+4]) }
	u64 := func(i int) uint64 { return binary.BigEndian.Uint64(b[i : i+8]) }
	switch e.typ {
	case 'A', 'F':
		e.ref, e.side, e.shares, e.price = u64(11), b[19], int64(u32(20)), u32(32)
	case 'E':
		e.ref, e.shares = u64(11), int64(u32(19))
	case 'X':
		e.ref, e.shares = u64(11), int64(u32(19))
	case 'D':
		e.ref = u64(11)
	case 'U':
		e.orig, e.ref, e.shares, e.price = u64(11), u64(19), int64(u32(27)), u32(31)
	case 'G':
		n := int(binary.BigEndian.Uint16(b[19:21]))
		if len(b) != 21+17*n {
			t.Fatalf("book snapshot: %d bytes for %d orders", len(b), n)
		}
		for i := 0; i < n; i++ {
			p := b[21+17*i:]
			e.orders = append(e.orders, l3Order{ref: binary.BigEndian.Uint64(p[0:8]), side: p[8],
				shares: int64(binary.BigEndian.Uint32(p[9:13])), price: binary.BigEndian.Uint32(p[13:17])})
		}
	}
	return e
}

// consumer rebuilds books from one client's stream: it ignores a symbol's
// messages until that symbol's first snapshot, replaces the book on every
// snapshot, and applies live messages on top.
type consumer struct {
	books      map[uint16]*l3Book
	beforeSnap map[uint16]int // live book messages seen (and ignored) before the first snapshot
	lastTS     int64
}

func (c *consumer) apply(t *testing.T, e event) {
	t.Helper()
	if e.typ == 'S' && e.timestamp < c.lastTS {
		c.lastTS = e.timestamp // only a session-date rollover may go back
	}
	if e.timestamp < c.lastTS {
		t.Fatalf("timestamp went back: %d after %d (type %c)", e.timestamp, c.lastTS, e.typ)
	}
	c.lastTS = e.timestamp

	if e.typ == 'G' {
		b := newL3Book()
		for _, o := range e.orders {
			b.add(o.ref, o.side, o.shares, o.price)
		}
		c.books[e.locate] = b
		return
	}
	b := c.books[e.locate]
	switch e.typ {
	case 'A', 'F', 'E', 'X', 'D', 'U':
		if b == nil {
			c.beforeSnap[e.locate]++
			return
		}
	default:
		return
	}
	switch e.typ {
	case 'A', 'F':
		b.add(e.ref, e.side, e.shares, e.price)
	case 'E', 'X':
		b.reduce(e.ref, e.shares)
	case 'D':
		b.remove(e.ref)
	case 'U':
		if old := b.remove(e.orig); old != nil {
			b.add(e.ref, old.side, e.shares, e.price)
		}
	}
}

// --- the acceptance test ---

// TestBookRequestRebuildsServerBook is the ticket's acceptance test. Real
// simulators run real regimes (at high rates, so sweeps, icebergs and replaces
// all happen) and publish through the manager exactly as cmd/feedsim does. A
// client joins mid-session over a real WebSocket, subscribes, lets live
// messages it cannot use go by, requests the book, and applies everything
// after it. When the producers stop, a second book request fences the stream:
// the book rebuilt from snapshot + live must equal both that fence snapshot
// and the server's own book, order for order and in queue order.
func TestBookRequestRebuildsServerBook(t *testing.T) {
	for _, format := range []string{"json", "binary"} {
		t.Run(format, func(t *testing.T) { runBookRebuild(t, format) })
	}
}

func runBookRebuild(t *testing.T, format string) {
	syms := symbol.AllSymbols()[:4]
	rng := engine.NewRNG(7)
	market := engine.NewMarketEngine(rng, syms)
	sims := map[uint16]*orderbook.Simulator{}
	mgr := NewManager(syms, 1<<16)
	for _, s := range syms {
		sim := orderbook.NewSimulator(rng, orderbook.NewBook(s.LocateCode, s.TickSize), s.LocateCode, s.TickSize)
		sim.SetRegimes(orderbook.RegimeConfig{SweepRate: 0.05, IcebergRate: 0.05, FleetingRate: 0.05, LargeRate: 0.05})
		sim.Initialize(s.BasePrice)
		sims[s.LocateCode] = sim
		mgr.SetBookSource(s.LocateCode, sim.Book().RestingOrders)
	}

	// Producers: the cmd/feedsim runner loop, without its sleep.
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	steps := make([]int, len(syms))
	for i, s := range syms {
		wg.Add(1)
		go func(i int, s symbol.Symbol) {
			defer wg.Done()
			sim := sims[s.LocateCode]
			for ctx.Err() == nil {
				price := market.Tick(s.LocateCode)
				mgr.Publish(s.LocateCode, s.Ticker, func() []itch.Message { return sim.Step(price, 3) })
				steps[i]++
				time.Sleep(50 * time.Microsecond)
			}
		}(i, s)
	}
	defer func() { cancel(); wg.Wait() }()

	srv := httptest.NewServer(Handler(mgr))
	defer srv.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	send := func(v any) {
		if err := conn.WriteJSON(v); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(20 * time.Millisecond) // the session is under way before the client joins
	send(map[string]any{"action": "format", "format": format})
	tickers := make([]string, len(syms))
	for i, s := range syms {
		tickers[i] = s.Ticker
	}
	send(map[string]any{"action": "subscribe", "symbols": tickers})

	cons := &consumer{books: map[uint16]*l3Book{}, beforeSnap: map[uint16]int{}}
	read := func() event {
		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		mt, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if mt == websocket.BinaryMessage {
			return decodeBinaryEvent(t, data)
		}
		return decodeJSONEvent(t, data)
	}

	// Let live traffic for every symbol go by unapplied, then ask for the book.
	for len(cons.beforeSnap) < len(syms) {
		cons.apply(t, read())
	}
	send(map[string]any{"action": "book", "symbols": []string{"*"}})

	// Apply live messages on top until enough have gone by for every symbol.
	snaps := 0
	liveAfter := map[uint16]int{}
	for snaps < len(syms) || minCount(liveAfter, syms) < 1000 {
		e := read()
		if e.typ == 'G' {
			snaps++
		} else if cons.books[e.locate] != nil && e.typ != 'S' && e.typ != 'R' {
			liveAfter[e.locate]++
		}
		cons.apply(t, e)
	}

	// Stop the producers, then fence: the fence snapshots come after every
	// live message, so everything before them has been applied.
	cancel()
	wg.Wait()
	rebuilt := map[uint16][]string{}
	send(map[string]any{"action": "book", "symbols": tickers})
	for fences := 0; fences < len(syms); {
		e := read()
		if e.typ != 'G' {
			cons.apply(t, e)
			continue
		}
		rebuilt[e.locate] = cons.books[e.locate].lines()
		if errs := cons.books[e.locate].errs; len(errs) > 0 {
			t.Fatalf("locate %d: live messages did not apply to the snapshot: %v", e.locate, errs[:min(5, len(errs))])
		}
		cons.apply(t, e)
		fence := cons.books[e.locate].lines()
		server := serverLines(sims[e.locate].Book().RestingOrders())
		if len(server) == 0 {
			t.Fatalf("locate %d: server book is empty", e.locate)
		}
		if d := firstDiff(rebuilt[e.locate], server); d != "" {
			t.Fatalf("locate %d: rebuilt book != server book: %s", e.locate, d)
		}
		if d := firstDiff(fence, server); d != "" {
			t.Fatalf("locate %d: fence snapshot != server book: %s", e.locate, d)
		}
		fences++
	}
	t.Logf("%s: steps %v, live msgs ignored before snapshot %v, applied after %v",
		format, steps, cons.beforeSnap, liveAfter)
}

func minCount(m map[uint16]int, syms []symbol.Symbol) int {
	lo := -1
	for _, s := range syms {
		if n := m[s.LocateCode]; lo < 0 || n < lo {
			lo = n
		}
	}
	return lo
}

func firstDiff(a, b []string) string {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return fmt.Sprintf("at %d: %q vs %q", i, a[i], b[i])
		}
	}
	if len(a) != len(b) {
		return fmt.Sprintf("%d orders vs %d", len(a), len(b))
	}
	return ""
}

// --- stream-point guarantees, deterministically ---

// A book request waits for an in-flight Publish: the snapshot never contains a
// book change whose messages are not yet on the stream ahead of it.
func TestBookRequestWaitsForInFlightPublish(t *testing.T) {
	m := newTestManager()
	loc := m.Symbols()[0].LocateCode
	book := orderbook.NewBook(loc, 0.01)
	m.SetBookSource(loc, book.RestingOrders)
	c := addClient(m)
	subscribe(m, c, m.Symbols()[0].Ticker)
	drain(t, c)

	changed, release := make(chan struct{}), make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Publish(loc, "", func() []itch.Message {
			book.AddOrder(&orderbook.Order{ID: 42, Side: orderbook.SideBuy, Price: 10, Shares: 100})
			close(changed)
			<-release // the book has changed; its message is not out yet
			return []itch.Message{{Type: itch.MsgAddOrder, StockLocate: loc, OrderRef: 42, Side: 'B', Shares: 100, Price: 10}}
		})
	}()
	<-changed

	got := make(chan struct{})
	go func() {
		handleControl(c, m, &controlMessage{Action: "book", Symbols: []string{m.Symbols()[0].Ticker}})
		close(got)
	}()
	select {
	case <-got:
		t.Fatal("book request answered while a book change was unpublished")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	<-done
	<-got

	fs := drainRaw(t, c)
	if len(fs) != 2 || fs[0]["type"] != "add_order" || fs[1]["type"] != "book_snapshot" {
		t.Fatalf("frames = %v, want add_order then book_snapshot", fs)
	}
	orders := fs[1]["orders"].([]any)
	if len(orders) != 1 || orders[0].(map[string]any)["orderRef"].(float64) != 42 {
		t.Fatalf("snapshot orders = %v, want order 42", orders)
	}
	if fs[1]["timestamp"].(float64) <= fs[0]["timestamp"].(float64) {
		t.Fatalf("snapshot stamp %v not after the add it reflects %v", fs[1]["timestamp"], fs[0]["timestamp"])
	}
}

// Book requests are on demand only: subscribing sends none, a symbol the
// client is not subscribed to gets none, and "*" covers exactly the client's
// subscriptions.
func TestBookRequestOnDemandAndSubscribedOnly(t *testing.T) {
	m := newTestManager()
	syms := m.Symbols()
	for _, s := range syms {
		b := orderbook.NewBook(s.LocateCode, s.TickSize)
		b.AddOrder(&orderbook.Order{ID: uint64(s.LocateCode), Side: orderbook.SideSell, Price: 5, Shares: 1})
		m.SetBookSource(s.LocateCode, b.RestingOrders)
	}
	c := addClient(m)
	subscribe(m, c, syms[0].Ticker, syms[1].Ticker)
	for _, f := range drainRaw(t, c) {
		if f["type"] == "book_snapshot" {
			t.Fatal("subscribe pushed a book snapshot")
		}
	}

	handleControl(c, m, &controlMessage{Action: "book", Symbols: []string{syms[2].Ticker}})
	if fs := drainRaw(t, c); len(fs) != 0 {
		t.Fatalf("unsubscribed book request sent %v", fs)
	}

	handleControl(c, m, &controlMessage{Action: "book", Symbols: []string{"*"}})
	fs := drainRaw(t, c)
	if len(fs) != 2 {
		t.Fatalf("\"*\" sent %d frames, want one snapshot per subscribed symbol (2)", len(fs))
	}
	for i, f := range fs {
		if f["type"] != "book_snapshot" || uint16(f["stockLocate"].(float64)) != syms[i].LocateCode || f["stock"] != syms[i].Ticker {
			t.Fatalf("frame %d = %v, want %s's snapshot", i, f, syms[i].Ticker)
		}
	}
}

// A snapshot that cannot be queued disconnects the client with a reason, as a
// session date does: it is never silently dropped.
func TestBookSnapshotNotDroppedSilently(t *testing.T) {
	m := newTestManager()
	loc := m.Symbols()[0].LocateCode
	c := NewClient(nil, len(m.Symbols())+2) // room for date + directory, nothing else
	m.mu.Lock()
	m.clients[c.ID] = c
	m.mu.Unlock()
	subscribe(m, c, "*")
	for c.Send([]byte("filler")) {
	}
	m.RequestBook(c, []uint16{loc})
	select {
	case <-c.Done():
	default:
		t.Fatal("client not disconnected after its book snapshot was dropped")
	}
	if c.CloseReason() != bookDropReason {
		t.Fatalf("close reason = %q, want %q", c.CloseReason(), bookDropReason)
	}
}

func drainRaw(t *testing.T, c *Client) []map[string]any {
	t.Helper()
	var out []map[string]any
	for {
		select {
		case data := <-c.sendCh:
			var f map[string]any
			if err := json.Unmarshal(data, &f); err != nil {
				t.Fatalf("bad frame %s: %v", data, err)
			}
			out = append(out, f)
		default:
			return out
		}
	}
}
