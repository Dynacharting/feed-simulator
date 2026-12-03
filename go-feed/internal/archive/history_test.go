package archive

import (
	"context"
	"testing"
	"time"

	"github.com/ndrandal/feed-simulator/go-feed/internal/persist"
)

// fakeLive is a persist.TradeReader whose QueryTrades filters an in-memory,
// newest-first trade slice (the "live" trades, i.e. within retention).
type fakeLive struct {
	trades   []persist.Trade  // newest-first
	candles  []persist.Candle // newest-first
	lastFrom *time.Time
	queried  bool
}

func (f *fakeLive) QueryTrades(_ context.Context, flt persist.TradeFilter) ([]persist.Trade, error) {
	f.queried = true
	f.lastFrom = flt.From
	out := []persist.Trade{}
	for _, t := range f.trades {
		if flt.From != nil && t.ExecutedAt.Before(*flt.From) {
			continue
		}
		if flt.To != nil && t.ExecutedAt.After(*flt.To) {
			continue
		}
		out = append(out, t)
	}
	lim := persist.ClampLimit(flt.Limit)
	off := flt.Offset
	if off < 0 {
		off = 0
	}
	if off >= len(out) {
		return []persist.Trade{}, nil
	}
	end := off + lim
	if end > len(out) {
		end = len(out)
	}
	return out[off:end], nil
}

func (f *fakeLive) QueryTradesMulti(context.Context, persist.MultiTradeFilter) ([]persist.Trade, error) {
	return nil, nil
}
func (f *fakeLive) QueryCandles(_ context.Context, flt persist.CandleFilter) ([]persist.Candle, error) {
	out := []persist.Candle{}
	for _, c := range f.candles {
		if flt.From != nil && c.Bucket.Before(*flt.From) {
			continue
		}
		if flt.To != nil && c.Bucket.After(*flt.To) {
			continue
		}
		out = append(out, c)
	}
	return out, nil
}
func (f *fakeLive) QueryTradeStats(context.Context) (persist.TradeStats, error) {
	return persist.TradeStats{}, nil
}
func (f *fakeLive) QueryDBSize(context.Context) (persist.DBSize, error) {
	return persist.DBSize{}, nil
}

func tr(mn int64, ts time.Time) persist.Trade {
	return persist.Trade{MatchNumber: mn, Ticker: "NEXO", Price: 100, Shares: 10, Aggressor: "B", ExecutedAt: ts}
}

func mnSeq(trades []persist.Trade) []int64 {
	out := make([]int64, len(trades))
	for i, t := range trades {
		out[i] = t.MatchNumber
	}
	return out
}

func eqSeq(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// historyFixture builds a History whose archive's newest day is 2026-06-16 (so
// the live/archive split is 2026-06-17T00:00Z), two live trades after the split,
// and three archived trades before it.
func historyFixture(t *testing.T) (*History, *fakeLive) {
	t.Helper()
	live := &fakeLive{trades: []persist.Trade{
		tr(101, time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC)),
		tr(100, time.Date(2026, 6, 19, 10, 0, 0, 0, time.UTC)),
	}}

	dir := t.TempDir()
	writeArchiveFixture(t, dir, "2026/06/16", false,
		doc(50, 1, "NEXO", time.Date(2026, 6, 16, 10, 0, 0, 0, time.UTC)),
		doc(51, 1, "NEXO", time.Date(2026, 6, 16, 11, 0, 0, 0, time.UTC)),
	)
	writeArchiveFixture(t, dir, "2026/06/15", false,
		doc(40, 1, "NEXO", time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC)),
	)

	h := NewHistory(live, NewReader(NewCatalog(dir)), 2)
	return h, live
}

func TestHistoryLiveOnly(t *testing.T) {
	h, live := historyFixture(t)
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 2})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{101, 100}) {
		t.Errorf("live-only page = %v, want [101 100]", mnSeq(got))
	}
	// Live query was bounded at the split: the day after the newest archived day.
	split := time.Date(2026, 6, 17, 0, 0, 0, 0, time.UTC)
	if live.lastFrom == nil || !live.lastFrom.Equal(split) {
		t.Errorf("live From = %v, want split %v", live.lastFrom, split)
	}
}

func TestHistoryFallthroughMerge(t *testing.T) {
	h, _ := historyFixture(t)
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 5})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	// 2 live (newest) then 3 archived (older), newest-first.
	if !eqSeq(mnSeq(got), []int64{101, 100, 51, 50, 40}) {
		t.Errorf("merged page = %v, want [101 100 51 50 40]", mnSeq(got))
	}
}

func TestHistoryArchiveOnly(t *testing.T) {
	h, live := historyFixture(t)
	to := time.Date(2026, 6, 16, 23, 0, 0, 0, time.UTC) // entirely before the split (06-17T00:00Z)
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, To: &to, Limit: 2})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{51, 50}) {
		t.Errorf("archive-only page = %v, want [51 50]", mnSeq(got))
	}
	if live.queried {
		t.Error("live reader should not be queried for an archive-only range")
	}
}

func TestHistoryOffsetAcrossBoundary(t *testing.T) {
	h, _ := historyFixture(t)
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 3, Offset: 1})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	// Full newest-first sequence is [101 100 51 50 40]; offset 1, limit 3.
	if !eqSeq(mnSeq(got), []int64{100, 51, 50}) {
		t.Errorf("offset page = %v, want [100 51 50]", mnSeq(got))
	}
}

// TestHistoryNoHoleAtArchiveBoundary reproduces the production layout: the
// archiver has rolled whole UTC days up to and including 2026-06-18 out of the
// live table (ARCHIVE_AFTER_HOURS=24 at 2026-06-20T12:00Z), while retention is 2
// days (now - 2d = 2026-06-18T12:00Z). The trades on 2026-06-18 after 12:00 live
// only in the archive. Every trade must come back exactly once.
func TestHistoryNoHoleAtArchiveBoundary(t *testing.T) {
	live := &fakeLive{trades: []persist.Trade{
		tr(301, time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC)),
		tr(300, time.Date(2026, 6, 19, 0, 0, 0, 0, time.UTC)), // first instant live owns
	}}
	dir := t.TempDir()
	writeArchiveFixture(t, dir, "2026/06/18", false,
		doc(200, 1, "NEXO", time.Date(2026, 6, 18, 10, 0, 0, 0, time.UTC)),
		doc(201, 1, "NEXO", time.Date(2026, 6, 18, 15, 0, 0, 0, time.UTC)),
		doc(202, 1, "NEXO", time.Date(2026, 6, 18, 23, 59, 59, 999999999, time.UTC)),
	)
	writeArchiveFixture(t, dir, "2026/06/17", false,
		doc(100, 1, "NEXO", time.Date(2026, 6, 17, 12, 0, 0, 0, time.UTC)),
	)
	h := NewHistory(live, NewReader(NewCatalog(dir)), 2)

	want := []int64{301, 300, 202, 201, 200, 100}
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(got), want) {
		t.Errorf("unbounded page = %v, want %v", mnSeq(got), want)
	}

	// Page through one trade at a time: still every trade exactly once.
	var paged []int64
	for off := 0; off < len(want)+1; off++ {
		p, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 1, Offset: off})
		if err != nil {
			t.Fatalf("QueryTrades offset %d: %v", off, err)
		}
		paged = append(paged, mnSeq(p)...)
	}
	if !eqSeq(paged, want) {
		t.Errorf("paged = %v, want %v", paged, want)
	}

	// A window straddling the boundary.
	from := time.Date(2026, 6, 18, 12, 0, 0, 0, time.UTC)
	to := time.Date(2026, 6, 19, 12, 0, 0, 0, time.UTC)
	got, err = h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, From: &from, To: &to, Limit: 100})
	if err != nil {
		t.Fatalf("QueryTrades window: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{300, 202, 201}) {
		t.Errorf("window page = %v, want [300 202 201]", mnSeq(got))
	}
}

// TestHistoryEnabledButEmptyArchive: archiving on but nothing archived yet means
// every trade is still live, so the live reader is queried unbounded below.
func TestHistoryEnabledButEmptyArchive(t *testing.T) {
	live := &fakeLive{trades: []persist.Trade{
		tr(2, time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC)),
		tr(1, time.Date(2026, 6, 10, 10, 0, 0, 0, time.UTC)),
	}}
	h := NewHistory(live, NewReader(NewCatalog(t.TempDir())), 2)
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{2, 1}) {
		t.Errorf("page = %v, want [2 1]", mnSeq(got))
	}
}

func TestHistoryPassthroughWhenArchiveDisabled(t *testing.T) {
	live := &fakeLive{trades: []persist.Trade{
		tr(2, time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC)),
		tr(1, time.Date(2026, 6, 19, 10, 0, 0, 0, time.UTC)),
	}}
	h := NewHistory(live, NewReader(NewCatalog("")), 2) // disabled archive
	got, err := h.QueryTrades(context.Background(), persist.TradeFilter{SymbolLocate: 1, Limit: 10})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{2, 1}) {
		t.Errorf("passthrough page = %v, want [2 1]", mnSeq(got))
	}
}

// TestHistoryKeepForeverStillReadsArchive: TRADE_RETENTION_DAYS=0 (keep forever)
// with archiving on. Retention never prunes, but the archiver still moves whole
// days out of the live table, so the live table holds only the days after the
// archive's newest day. Every trade and every candle must come back exactly
// once — archived history may not vanish because retention is 0 (ENC-1934).
func TestHistoryKeepForeverStillReadsArchive(t *testing.T) {
	live := &fakeLive{
		trades: []persist.Trade{
			tr(101, time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC)),
			tr(100, time.Date(2026, 6, 19, 10, 0, 0, 0, time.UTC)),
		},
		candles: []persist.Candle{
			{Bucket: time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC), Open: 100, High: 100, Low: 100, Close: 100, Volume: 10, Count: 1},
			{Bucket: time.Date(2026, 6, 19, 10, 0, 0, 0, time.UTC), Open: 100, High: 100, Low: 100, Close: 100, Volume: 10, Count: 1},
		},
	}
	dir := t.TempDir()
	writeArchiveFixture(t, dir, "2026/06/16", false,
		doc(50, 1, "NEXO", time.Date(2026, 6, 16, 10, 0, 0, 0, time.UTC)),
		doc(51, 1, "NEXO", time.Date(2026, 6, 16, 11, 0, 0, 0, time.UTC)),
	)
	writeArchiveFixture(t, dir, "2026/06/15", false,
		doc(40, 1, "NEXO", time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC)),
	)
	h := NewHistory(live, NewReader(NewCatalog(dir)), 0) // 0 = keep forever

	ctx := context.Background()
	got, err := h.QueryTrades(ctx, persist.TradeFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if want := []int64{101, 100, 51, 50, 40}; !eqSeq(mnSeq(got), want) {
		t.Errorf("trades = %v, want %v", mnSeq(got), want)
	}

	candles, err := h.QueryCandles(ctx, persist.CandleFilter{SymbolLocate: 1, Interval: "1h", Limit: 100})
	if err != nil {
		t.Fatalf("QueryCandles: %v", err)
	}
	wantBuckets := []time.Time{
		time.Date(2026, 6, 20, 10, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 19, 10, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 16, 11, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 16, 10, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC),
	}
	if len(candles) != len(wantBuckets) {
		t.Fatalf("candles = %d bars %+v, want %d", len(candles), candles, len(wantBuckets))
	}
	var count int64
	for i, c := range candles {
		if !c.Bucket.Equal(wantBuckets[i]) {
			t.Errorf("candle[%d].Bucket = %v, want %v", i, c.Bucket, wantBuckets[i])
		}
		count += c.Count
	}
	if count != 5 {
		t.Errorf("candle trade count = %d, want 5 (every trade exactly once)", count)
	}
}
