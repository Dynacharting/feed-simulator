package session

import (
	"log"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
	"github.com/ndrandal/feed-simulator/go-feed/internal/symbol"
)

// Manager handles client registration, subscriptions, and message fan-out.
type Manager struct {
	mu         sync.RWMutex
	clients    map[uint64]*Client
	symbols    []symbol.Symbol
	byTicker   map[string]uint16 // ticker -> locate code
	bufferSize int

	// seqMu serialises stamp → encode → enqueue across every producer (the
	// symbol runners broadcast concurrently), and orders every subscription
	// change against them. Holding it across all three is what makes each
	// client's stream carry non-decreasing timestamps within a session date —
	// a batch stamped later can never be enqueued ahead of one stamped earlier
	// — and what puts a client's session date on its stream before any
	// message that counts from it.
	seqMu sync.Mutex
	clock *itch.Clock
}

// NewManager creates a session manager.
func NewManager(syms []symbol.Symbol, bufferSize int) *Manager {
	byTicker := make(map[string]uint16, len(syms))
	for _, s := range syms {
		byTicker[s.Ticker] = s.LocateCode
	}
	return &Manager{
		clients:    make(map[uint64]*Client),
		symbols:    syms,
		byTicker:   byTicker,
		bufferSize: bufferSize,
		clock:      itch.NewClock(),
	}
}

// Register adds a new client. Returns the client for further use.
func (m *Manager) Register(conn *websocket.Conn) *Client {
	c := NewClient(conn, m.bufferSize)

	m.mu.Lock()
	m.clients[c.ID] = c
	m.mu.Unlock()

	log.Printf("client %d connected (%s)", c.ID, conn.RemoteAddr())
	return c
}

// Unregister removes a client.
func (m *Manager) Unregister(c *Client) {
	m.mu.Lock()
	delete(m.clients, c.ID)
	m.mu.Unlock()

	c.Close()
	log.Printf("client %d disconnected", c.ID)
}

// ResolveTickers converts ticker strings to locate codes.
// Returns nil for "*" (all symbols).
func (m *Manager) ResolveTickers(tickers []string) (locates []uint16, all bool) {
	for _, t := range tickers {
		if t == "*" {
			return nil, true
		}
		if loc, ok := m.byTicker[t]; ok {
			locates = append(locates, loc)
		}
	}
	return locates, false
}

// encoded is one batch encoded lazily, once per wire format, and shared by
// every client that receives it.
type encoded struct {
	msgs              []itch.Message
	jsonOnce, binOnce sync.Once
	jsonData, binData [][]byte
}

func (e *encoded) frames(f Format) [][]byte {
	switch f {
	case FormatJSON:
		e.jsonOnce.Do(func() { e.jsonData = encodeAllJSON(e.msgs) })
		return e.jsonData
	case FormatBinary:
		e.binOnce.Do(func() { e.binData = encodeAllBinary(e.msgs) })
		return e.binData
	}
	return nil
}

// Broadcast sends a batch of ITCH messages to all subscribed clients.
// Messages are encoded once per format and fanned out.
//
// If the session date rolls over inside the batch, the new date's
// session-start message goes to every client with any subscription — not only
// to this symbol's — immediately before the first message of the new day.
func (m *Manager) Broadcast(locate uint16, stock string, msgs []itch.Message) {
	if len(msgs) == 0 {
		return
	}

	m.seqMu.Lock()
	defer m.seqMu.Unlock()

	// Each message gets its own timestamp; the executions of one aggressive
	// order share one (itch.Clock).
	rolls := m.clock.Stamp(msgs)
	for i := range msgs {
		if msgs[i].Stock == "" {
			msgs[i].Stock = stock
		}
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	// Split the batch at each rollover (almost always none): segment, date,
	// segment, ...
	// A session start in the batch that is itself the rollover goes out as the
	// date to every subscribed client, in place of its fan-out.
	start := 0
	for _, r := range rolls {
		m.fanOut(locate, &encoded{msgs: msgs[start:r.Before]})
		m.sendDate(r.Msg, nil)
		start = r.Before
		if r.InPlace {
			start++
		}
	}
	m.fanOut(locate, &encoded{msgs: msgs[start:]})
}

// fanOut sends batch to every client subscribed to locate. Caller holds m.mu.
func (m *Manager) fanOut(locate uint16, batch *encoded) {
	if len(batch.msgs) == 0 {
		return
	}
	for _, c := range m.clients {
		if c.IsSubscribed(locate) {
			sendFrames(c, batch.frames(c.Format()))
		}
	}
}

// Subscribe adds locates (or every symbol, if all) to c's subscription and
// sends c its session start — the current session date — followed by dir
// (the stock directory for what it subscribed to).
//
// It runs under the same lock as Broadcast, and the subscription takes effect
// only after the session start and directory are enqueued, so no order or
// trade message can reach c ahead of the date it counts from.
func (m *Manager) Subscribe(c *Client, locates []uint16, all bool, dir []itch.Message) {
	m.seqMu.Lock()
	defer m.seqMu.Unlock()

	msgs := make([]itch.Message, 0, len(dir)+1)
	msgs = append(msgs, itch.SessionStart())
	msgs = append(msgs, dir...)
	m.sendStamped(c, msgs)

	if all {
		c.SubscribeAll()
	} else {
		c.Subscribe(locates)
	}
}

// SetFormat switches c's wire format. A binary session start carries no date,
// so a subscribed client switching formats is sent a fresh session start in
// its new format before anything else reaches it.
func (m *Manager) SetFormat(c *Client, f Format) {
	m.seqMu.Lock()
	defer m.seqMu.Unlock()
	c.SetFormat(f)
	if c.HasSubscription() {
		m.sendStamped(c, []itch.Message{itch.SessionStart()})
	}
}

// sendStamped stamps msgs and sends them, with any rollover session start in
// place, to c. The clock has rolled for everyone, so a rollover also goes to
// every other subscribed client — including one that landed on a session start
// in msgs (Subscribe, SetFormat), which c gets once, as msgs carries it.
// Caller holds m.seqMu.
func (m *Manager) sendStamped(c *Client, msgs []itch.Message) {
	rolls := m.clock.Stamp(msgs)
	out := msgs
	if len(rolls) > 0 {
		m.mu.RLock()
		out = make([]itch.Message, 0, len(msgs)+len(rolls))
		start := 0
		for _, r := range rolls {
			m.sendDate(r.Msg, c)
			if r.InPlace {
				continue // msgs[r.Before] is already c's dated session start
			}
			out = append(out, msgs[start:r.Before]...)
			out = append(out, r.Msg)
			start = r.Before
		}
		out = append(out, msgs[start:]...)
		m.mu.RUnlock()
	}
	// Each session start is sent on its own so a failure to enqueue one can be
	// told apart from a dropped directory entry.
	f := c.Format()
	start := 0
	for i := range out {
		if !itch.IsSessionStart(&out[i]) {
			continue
		}
		sendFrames(c, (&encoded{msgs: out[start:i]}).frames(f))
		if !sendDateFrames(c, (&encoded{msgs: out[i : i+1]}).frames(f)) {
			return
		}
		start = i + 1
	}
	sendFrames(c, (&encoded{msgs: out[start:]}).frames(f))
}

// sendDate sends a session-start message to every client with any
// subscription, except skip. Caller holds m.seqMu and m.mu.
func (m *Manager) sendDate(start itch.Message, skip *Client) {
	date := &encoded{msgs: []itch.Message{start}}
	for _, c := range m.clients {
		if c != skip && c.HasSubscription() {
			sendDateFrames(c, date.frames(c.Format()))
		}
	}
}

// sendFrames enqueues frames for c. A frame that does not fit in c's send
// buffer is dropped and counted (Client.Dropped).
func sendFrames(c *Client, frames [][]byte) {
	for _, data := range frames {
		c.Send(data)
	}
}

// dateDropReason is the close reason a client is given when its session date
// could not be queued. It fits a WebSocket close frame (≤123 bytes).
const dateDropReason = "session date not delivered: send buffer full; reconnect and resubscribe"

// sendDateFrames enqueues a session start for c. The session date travels on
// this message alone, so it is never dropped: if it cannot be queued, c is
// disconnected with a close reason rather than left reading new-day timestamps
// against the old date. On resubscribe it gets the date first (Subscribe).
// Reports whether the date was queued. Caller holds m.seqMu, so nothing is
// enqueued for c after a failed date — Send refuses once c is closed.
//
// A date that encoded to no frame at all is treated as not delivered too.
func sendDateFrames(c *Client, frames [][]byte) bool {
	if len(frames) == 0 {
		dateNotDelivered(c, "session date could not be encoded")
		return false
	}
	for _, data := range frames {
		if !c.Send(data) {
			dateNotDelivered(c, dateDropReason)
			return false
		}
	}
	return true
}

// dateNotDelivered disconnects c, which is missing its session date. A client
// that is already closed (its write pump failed and it awaits Unregister) is
// left alone: its buffer was not the problem and it receives nothing anyway.
func dateNotDelivered(c *Client, reason string) {
	select {
	case <-c.Done():
		return
	default:
	}
	log.Printf("client %d disconnected: %s (dropped %d)", c.ID, reason, atomic.LoadUint64(&c.Dropped))
	c.CloseWithReason(websocket.CloseTryAgainLater, reason)
}

// ClientCount returns the number of connected clients.
func (m *Manager) ClientCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.clients)
}

// Symbols returns the symbol list.
func (m *Manager) Symbols() []symbol.Symbol {
	return m.symbols
}

func encodeAllJSON(msgs []itch.Message) [][]byte {
	out := make([][]byte, 0, len(msgs))
	for i := range msgs {
		data, err := itch.EncodeJSON(&msgs[i])
		if err != nil {
			continue
		}
		out = append(out, data)
	}
	return out
}

func encodeAllBinary(msgs []itch.Message) [][]byte {
	out := make([][]byte, 0, len(msgs))
	for i := range msgs {
		data := itch.EncodeBinary(&msgs[i])
		if data != nil {
			out = append(out, data)
		}
	}
	return out
}
