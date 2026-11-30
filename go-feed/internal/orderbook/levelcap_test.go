package orderbook

import (
	"sort"
	"testing"

	"github.com/ndrandal/feed-simulator/go-feed/internal/itch"
)

// ENC-1659: a long seeded run keeps every level at or under MaxOrdersPerLevel
// and the whole book at or under MaxRestingOrders, at every Step, while the
// book rebuilt from the wire still equals the simulator's book order for
// order — including queue (time-priority) order within each level.
func TestRestingOrdersBounded(t *testing.T) {
	const steps = 50000
	for _, tc := range []struct {
		name string
		cfg  RegimeConfig
	}{
		{"regimes-off", RegimeConfig{}},
		{"regimes-default", DefaultRegimes()},
		{"regimes-heavy", RegimeConfig{SweepRate: 0.05, IcebergRate: 0.03, FleetingRate: 0.05, LargeRate: 0.03}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sim := newTestSimulator()
			sim.SetRegimes(tc.cfg)
			b := sim.Book()
			wire := newShadow()
			price := 100.00
			init := sim.Initialize(price)
			stamp(init, 0)
			for _, m := range init {
				wire.apply(t, m)
			}
			peak, deletes := 0, 0
			for i := 1; i <= steps; i++ {
				price += float64((i%7)-3) * 0.01
				if price < 1 {
					price = 1
				}
				msgs := sim.Step(price, 3)
				stamp(msgs, int64(i)*tickNs)
				for _, m := range msgs {
					wire.apply(t, m)
				}
				if n := b.OrderCount(); n > peak {
					peak = n
				}
				if b.OrderCount() > MaxRestingOrders {
					t.Fatalf("step %d: %d resting orders > bound %d", i, b.OrderCount(), MaxRestingOrders)
				}
				for _, side := range [][]PriceLevel{b.Bids, b.Asks} {
					for _, l := range side {
						if len(l.Orders) > MaxOrdersPerLevel {
							t.Fatalf("step %d: level %.2f holds %d orders > cap %d",
								i, l.Price, len(l.Orders), MaxOrdersPerLevel)
						}
					}
				}
				deletes += countDeletes(msgs)
			}
			assertWireMatchesBook(t, wire, b)
			t.Logf("%s: %d steps, peak %d resting orders (bound %d), final %d, %d D messages of all kinds",
				tc.name, steps, peak, MaxRestingOrders, b.OrderCount(), deletes)
		})
	}
}

func countDeletes(msgs []itch.Message) int {
	n := 0
	for _, m := range msgs {
		if m.Type == itch.MsgOrderDelete {
			n++
		}
	}
	return n
}

// assertWireMatchesBook checks the shadow book against the simulator's book
// order for order: same ids, sides, prices and sizes, and within each level the
// same queue order (the wire's order being add/replace time).
func assertWireMatchesBook(t *testing.T, wire *shadow, b *Book) {
	t.Helper()
	if len(wire.orders) != b.OrderCount() {
		t.Fatalf("wire book holds %d orders, simulator %d", len(wire.orders), b.OrderCount())
	}
	type key struct {
		side  byte
		price float64
	}
	queues := map[key][]uint64{}
	for id, w := range wire.orders {
		o := b.GetOrder(id)
		if o == nil || o.Shares != w.shares || o.Price != w.price || byte(o.Side) != w.side {
			t.Fatalf("order %d: wire %+v, book %+v", id, w, o)
		}
		k := key{w.side, w.price}
		queues[k] = append(queues[k], id)
	}
	for k, ids := range queues {
		sort.Slice(ids, func(i, j int) bool { return wire.orders[ids[i]].addTs < wire.orders[ids[j]].addTs })
		got := b.ordersAt(Side(k.side), k.price)
		if len(got) != len(ids) {
			t.Fatalf("level %c %.2f: wire %d orders, book %d", k.side, k.price, len(ids), len(got))
		}
		for i := range ids {
			if got[i].ID != ids[i] {
				t.Fatalf("level %c %.2f: queue position %d is %d on the wire, %d in the book",
					k.side, k.price, i, ids[i], got[i].ID)
			}
		}
	}
}

// An add onto a full level ages out that level's oldest order, emitted as D
// right after the A; a running regime's order is never the one chosen.
func TestAgeOutOldestNonRegime(t *testing.T) {
	sim := newTestSimulator()
	b := sim.Book()
	var ids []uint64
	for i := 0; i < MaxOrdersPerLevel; i++ {
		o := &Order{ID: NextOrderID(), Locate: 1, Side: SideBuy, Price: 99.00, Shares: 100}
		if ev := b.AddOrder(o); len(ev) != 0 {
			t.Fatal("unexpected trim")
		}
		ids = append(ids, o.ID)
	}
	// The oldest order belongs to a running large-order regime.
	sim.large = &largeOrder{id: ids[0], side: SideBuy, lifetime: 1000}

	o := &Order{ID: NextOrderID(), Locate: 1, Side: SideBuy, Price: 99.00, Shares: 100}
	msgs := sim.addMsgs(o, b.AddOrder(o))
	if len(msgs) != 2 || msgs[0].Type != itch.MsgAddOrder || msgs[0].OrderRef != o.ID ||
		msgs[1].Type != itch.MsgOrderDelete || msgs[1].OrderRef != ids[1] {
		t.Fatalf("want A(%d) then D(%d), got %+v", o.ID, ids[1], msgs)
	}
	if b.GetOrder(ids[0]) == nil {
		t.Fatal("regime order was aged out")
	}
	if got := b.ordersAt(SideBuy, 99.00); len(got) != MaxOrdersPerLevel || got[len(got)-1].ID != o.ID {
		t.Fatalf("level after age-out: %d orders", len(got))
	}
}
