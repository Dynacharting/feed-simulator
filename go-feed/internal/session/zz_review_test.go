package session

import (
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

const zzK = 37

var zzBase = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func zzClock() func() time.Time {
	n := int64(0)
	return func() time.Time {
		n++
		d := n / zzK
		return zzBase.AddDate(0, 0, int(d)).Add(time.Duration(n * 10))
	}
}
func zzDay(ts int64) string { return zzBase.AddDate(0, 0, int(ts/10/zzK)).Format(time.DateOnly) }

func zzCheck(t *testing.T, name string, fs []frame) {
	cur := ""
	var last int64 = -1
	for i, f := range fs {
		if f.isDate() {
			if f.Date != zzDay(f.Timestamp) {
				t.Errorf("%s[%d]: date %s stamped on day %s", name, i, f.Date, zzDay(f.Timestamp))
			}
			if f.Date < cur {
				t.Errorf("%s[%d]: date went back %s -> %s", name, i, cur, f.Date)
			}
			cur = f.Date
		} else {
			if cur == "" {
				t.Errorf("%s[%d]: %s before any date", name, i, f.Type)
				continue
			}
			if zzDay(f.Timestamp) != cur {
				t.Errorf("%s[%d]: %s of day %s read against %s", name, i, f.Type, zzDay(f.Timestamp), cur)
			}
		}
		if f.Timestamp < last {
			t.Errorf("%s[%d]: ts back %d -> %d", name, i, last, f.Timestamp)
		}
		last = f.Timestamp
	}
}

func TestZZConcurrentInvariants(t *testing.T) {
	for iter := 0; iter < 30; iter++ {
		m := newTestManager()
		m.clock = itch.NewClockAt(zzClock())
		m.clock.Stamp(make([]itch.Message, 1))
		var cs []*Client
		for i := 0; i < 5; i++ {
			c := NewClient(nil, 1<<20)
			m.mu.Lock()
			m.clients[c.ID] = c
			m.mu.Unlock()
			cs = append(cs, c)
		}
		var wg sync.WaitGroup
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for j := 0; j < 400; j++ {
					loc := uint16(1 + (j+g)%3)
					msgs := []itch.Message{{Type: itch.MsgOrderDelete, StockLocate: loc}, {Type: itch.MsgOrderDelete, StockLocate: loc}}
					if j%50 == 7 {
						msgs = append([]itch.Message{itch.SessionStart()}, msgs...)
					}
					m.Broadcast(loc, "", msgs)
				}
			}(g)
		}
		for i, c := range cs {
			wg.Add(1)
			go func(i int, c *Client) {
				defer wg.Done()
				r := rand.New(rand.NewSource(int64(i + iter*10)))
				for j := 0; j < 60; j++ {
					switch r.Intn(3) {
					case 0:
						subscribe(m, c, []string{"NEXO", "QBIT"}[r.Intn(2)])
					case 1:
						handleControl(c, m, &controlMessage{Action: "format", Format: "json"})
					case 2:
						handleControl(c, m, &controlMessage{Action: "unsubscribe", Symbols: []string{"NEXO"}})
					}
				}
			}(i, c)
		}
		wg.Wait()
		for i, c := range cs {
			if isClosed(c) {
				t.Fatalf("client %d closed", i)
			}
			zzCheck(t, "c", drain(t, c))
		}
		if t.Failed() {
			return
		}
	}
}

// Two rollovers in one batch: in-place then inserted, and inserted then in-place.
func TestZZMixedRolloversBroadcast(t *testing.T) {
	for _, ssAt := range []int{0, 2} {
		m := newTestManager()
		// readings: subscribe a (2: ss + dir), subscribe c (2), then batch
		n := 0
		m.clock = itch.NewClockAt(func() time.Time {
			n++
			switch {
			case n <= 4:
				return zzBase.Add(time.Hour + time.Duration(n))
			case n <= 5:
				return zzBase.Add(time.Hour + time.Duration(n)) // batch msg 0 old day
			case n <= 7:
				return zzBase.AddDate(0, 0, 1).Add(time.Duration(n))
			default:
				return zzBase.AddDate(0, 0, 2).Add(time.Duration(n))
			}
		})
		a, c := addClient(m), addClient(m)
		subscribe(m, a, "NEXO")
		subscribe(m, c, "QBIT")
		drain(t, a)
		drain(t, c)
		del := itch.Message{Type: itch.MsgOrderDelete, StockLocate: 1}
		var batch []itch.Message
		if ssAt == 0 {
			// old, SS(day1 in place), del(day1), del(day2 inserted)
			batch = []itch.Message{del, itch.SessionStart(), del, del}
		} else {
			// old, del(day1 inserted: uses 2 readings), SS(day2 in place), del
			batch = []itch.Message{del, del, itch.SessionStart(), del}
		}
		m.Broadcast(1, "NEXO", batch)
		fa, fc := drain(t, a), drain(t, c)
		t.Logf("ssAt=%d a=%+v", ssAt, fa)
		t.Logf("ssAt=%d c=%+v", ssAt, fc)
		if d := dates(fa); len(d) != 2 || d[0] != "2026-12-02" || d[1] != "2026-12-03" {
			t.Errorf("a dates %v", d)
		}
		if d := dates(fc); len(d) != 2 {
			t.Errorf("c dates %v", d)
		}
	}
}

// Binary other client at an in-place rollover gets exactly one O frame.
func TestZZBinaryOtherClient(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2))
	a := addClient(m)
	handleControl(a, m, &controlMessage{Action: "format", Format: "binary"})
	subscribe(m, a, "NEXO")
	for len(a.sendCh) > 0 {
		<-a.sendCh
	}
	b := addClient(m)
	subscribe(m, b, "NEXO")
	var got [][]byte
	for len(a.sendCh) > 0 {
		got = append(got, <-a.sendCh)
	}
	if len(got) != 1 || got[0][0] != 'S' {
		t.Fatalf("binary a got %d frames: %x", len(got), got)
	}
}

// Unsubscribed-all client misses the date while unsubscribed, then resubscribes: one date.
func TestZZUnsubscribedThenResubscribe(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(2))
	a, b := addClient(m), addClient(m)
	subscribe(m, a, "NEXO")
	drain(t, a)
	handleControl(a, m, &controlMessage{Action: "unsubscribe", Symbols: []string{"NEXO"}})
	subscribe(m, b, "NEXO") // rollover in place
	if fa := drain(t, a); len(fa) != 0 {
		t.Fatalf("unsubscribed a got %+v", fa)
	}
	subscribe(m, a, "NEXO")
	deleteOn(m, 1)
	fa := drain(t, a)
	if d := dates(fa); len(d) != 1 || d[0] != "2026-12-02" || !fa[0].isDate() {
		t.Fatalf("a %+v", fa)
	}
}

// Stamping client itself full at in-place rollover: others still get date, stamper disconnected.
func TestZZStamperFullOnFormatSwitch(t *testing.T) {
	m := newTestManager()
	m.clock = itch.NewClockAt(steppingClock(4))
	a := addClient(m)
	s := addClientBuf(m, 2)
	subscribe(m, a, "NEXO")
	subscribe(m, s, "NEXO") // fills s
	drain(t, a)
	handleControl(s, m, &controlMessage{Action: "format", Format: "json"})
	assertDisconnectedForDate(t, s)
	if fa := drain(t, a); len(fa) != 1 || fa[0].Date != "2026-12-02" {
		t.Fatalf("a %+v", fa)
	}
}
