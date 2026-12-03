package orderbook

import "testing"

// RestingOrders lists bids best first, then asks best first, each level in
// time priority, and copies values: later book changes do not reach it.
func TestRestingOrdersPriorityOrder(t *testing.T) {
	b := NewBook(1, 0.01)
	b.AddOrder(&Order{ID: 1, Side: SideBuy, Price: 99, Shares: 100})
	b.AddOrder(&Order{ID: 2, Side: SideSell, Price: 102, Shares: 200})
	b.AddOrder(&Order{ID: 3, Side: SideBuy, Price: 100, Shares: 300})
	b.AddOrder(&Order{ID: 4, Side: SideBuy, Price: 99, Shares: 400})
	b.AddOrder(&Order{ID: 5, Side: SideSell, Price: 101, Shares: 500})
	b.AddOrder(&Order{ID: 6, Side: SideSell, Price: 102, Shares: 600})

	got := b.RestingOrders()
	want := []uint64{3, 1, 4, 5, 2, 6}
	if len(got) != len(want) {
		t.Fatalf("got %d orders, want %d", len(got), len(want))
	}
	for i, id := range want {
		if got[i].OrderRef != id {
			t.Fatalf("order %d = %d, want %d (full: %+v)", i, got[i].OrderRef, id, got)
		}
	}
	if got[0].Side != 'B' || got[0].Shares != 300 || got[0].Price != 100 || got[3].Side != 'S' {
		t.Fatalf("fields wrong: %+v", got)
	}

	b.ReduceOrder(3, 50)
	if got[0].Shares != 300 {
		t.Fatal("snapshot aliases the book's orders")
	}
}
