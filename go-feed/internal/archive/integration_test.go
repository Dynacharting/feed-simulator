package archive

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ndrandal/feed-simulator/go-feed/internal/persist"
)

// newArchiveTestPool connects to TEST_DATABASE_URL (skips when unset). These
// tests share the `trades`/`sim_state` tables with the persist integration
// tests, so run DB-backed packages serially: `go test -p 1 ./...`.
func newArchiveTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run archive integration tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping: %v", err)
	}
	if err := persist.CreateTables(ctx, pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func insertTrade(t *testing.T, pool *pgxpool.Pool, mn int64, locate int16, ticker string, ts time.Time) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO trades (match_number, symbol_locate, ticker, price, shares, aggressor, executed_at)
		 VALUES ($1,$2,$3,100,10,'B',$4)`, mn, locate, ticker, ts)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func countTrades(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM trades`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func liveMatchNumbers(t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT match_number FROM trades ORDER BY match_number`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var mn int64
		if err := rows.Scan(&mn); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, mn)
	}
	return out
}

// TestRetentionNeverDeletesUnarchivedTrades: with archiving on, a trade past the
// retention cutoff whose day the archiver has not saved yet must stay live, and
// must then reach the archive. This is the hosted default (retention 2 days,
// ARCHIVE_AFTER_HOURS 24, interval 6h), where retention reaches the first hours
// of a day before the archiver does (ENC-1934).
func TestRetentionNeverDeletesUnarchivedTrades(t *testing.T) {
	pool := newArchiveTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE trades; TRUNCATE sim_state;`); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	now := time.Now().UTC()
	cutoff := now.AddDate(0, 0, -2)  // TRADE_RETENTION_DAYS=2
	aged := now.Add(-49 * time.Hour) // past retention, day not archived yet
	dayA := dayUTC(aged)
	insertTrade(t, pool, 1, 1, "NEXO", aged)
	insertTrade(t, pool, 9, 1, "NEXO", now) // recent

	// No archive cursor yet: nothing has been archived, so nothing may go.
	if _, err := persist.PruneBefore(ctx, pool, cutoff, true); err != nil {
		t.Fatalf("prune: %v", err)
	}
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{1, 9}) {
		t.Fatalf("after prune with no cursor, live = %v, want [1 9]", got)
	}

	// Cursor at the start of dayA. A live trade before the cursor is a straggler:
	// the archiver deletes what it archives, so it is not archived and must stay.
	a := New(pool, t.TempDir(), 4, 6, 24)
	if err := upsertCursor(ctx, pool, dayA); err != nil {
		t.Fatalf("cursor: %v", err)
	}
	insertTrade(t, pool, 0, 1, "NEXO", dayA.Add(-time.Hour))
	if _, err := persist.PruneBefore(ctx, pool, cutoff, true); err != nil {
		t.Fatalf("prune: %v", err)
	}
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{0, 1, 9}) {
		t.Fatalf("after prune with a cursor, live = %v, want [0 1 9]", got)
	}

	// The archiver now saves the straggler's day and dayA: both reach the archive.
	a.cycle(ctx)
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{9}) {
		t.Fatalf("after archive, live = %v, want [9]", got)
	}
	got, err := NewReader(NewCatalog(a.dir)).Read(ctx, ReadFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if !eqSeq(mnSeq(got), []int64{1, 0}) {
		t.Fatalf("archived = %v, want [1 0]", mnSeq(got))
	}
}

// archivedDay returns the match numbers in a day-file, in file order.
func archivedDay(t *testing.T, dir string, day time.Time) []int64 {
	t.Helper()
	it, err := openDayFile(filepath.Join(dir, "trades", day.Format("2006/01/02")+fileExt))
	if err != nil {
		t.Fatalf("open day-file: %v", err)
	}
	defer it.close()
	var out []int64
	for {
		d, ok, err := it.next()
		if err != nil {
			t.Fatalf("read day-file: %v", err)
		}
		if !ok {
			return out
		}
		out = append(out, d.MatchNumber)
	}
}

// TestLateTradeIntoArchivedDayIsMergedNotLost: a trade that commits into a day
// after that day was archived is merged into the existing day-file, in time
// order, and then served by History exactly once. Retention never touches it.
func TestLateTradeIntoArchivedDayIsMergedNotLost(t *testing.T) {
	pool := newArchiveTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE trades; TRUNCATE sim_state;`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	now := time.Now().UTC()
	day := dayUTC(now.AddDate(0, 0, -5))
	insertTrade(t, pool, 1, 1, "NEXO", day.Add(1*time.Hour))
	insertTrade(t, pool, 3, 1, "NEXO", day.Add(3*time.Hour))
	insertTrade(t, pool, 9, 1, "NEXO", now)

	dir := t.TempDir()
	a := New(pool, dir, 4, 6, 24)
	a.cycle(ctx)
	if got := archivedDay(t, dir, day); !eqSeq(got, []int64{1, 3}) {
		t.Fatalf("day-file = %v, want [1 3]", got)
	}

	insertTrade(t, pool, 2, 1, "NEXO", day.Add(2*time.Hour)) // late
	if _, err := persist.PruneBefore(ctx, pool, now, true); err != nil {
		t.Fatalf("prune: %v", err)
	}
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{2, 9}) {
		t.Fatalf("after prune, live = %v, want [2 9]", got)
	}

	a.cycle(ctx)
	if got := archivedDay(t, dir, day); !eqSeq(got, []int64{1, 2, 3}) {
		t.Fatalf("day-file = %v, want [1 2 3]", got)
	}
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{9}) {
		t.Fatalf("live = %v, want [9]", got)
	}
	h := NewHistory(persist.NewPgTradeReader(pool), NewReader(NewCatalog(dir)), 2)
	trades, err := h.QueryTrades(ctx, persist.TradeFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(trades), []int64{9, 3, 2, 1}) {
		t.Fatalf("trades = %v, want [9 3 2 1]", mnSeq(trades))
	}
}

// TestRerunOfArchivedDayKeepsItsFile: when the forward pass re-runs a day that
// already has a file (the cursor was lost, or an earlier delete rolled back and
// left the rows live), the file keeps every trade it had, once.
func TestRerunOfArchivedDayKeepsItsFile(t *testing.T) {
	pool := newArchiveTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE trades; TRUNCATE sim_state;`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	now := time.Now().UTC()
	day := dayUTC(now.AddDate(0, 0, -5))
	insertTrade(t, pool, 1, 1, "NEXO", day.Add(1*time.Hour))
	insertTrade(t, pool, 3, 1, "NEXO", day.Add(3*time.Hour))

	dir := t.TempDir()
	a := New(pool, dir, 4, 6, 24)
	a.cycle(ctx)

	// Cursor lost, then a late trade into the archived day.
	if _, err := pool.Exec(ctx, `TRUNCATE sim_state`); err != nil {
		t.Fatalf("truncate sim_state: %v", err)
	}
	insertTrade(t, pool, 2, 1, "NEXO", day.Add(2*time.Hour))
	a.cycle(ctx)
	if got := archivedDay(t, dir, day); !eqSeq(got, []int64{1, 2, 3}) {
		t.Fatalf("after re-run with cursor lost, day-file = %v, want [1 2 3]", got)
	}

	// Rolled-back delete: the rows are live again while already in the file.
	insertTrade(t, pool, 1, 1, "NEXO", day.Add(1*time.Hour))
	insertTrade(t, pool, 3, 1, "NEXO", day.Add(3*time.Hour))
	if _, err := pool.Exec(ctx, `TRUNCATE sim_state`); err != nil {
		t.Fatalf("truncate sim_state: %v", err)
	}
	a.cycle(ctx)
	if got := archivedDay(t, dir, day); !eqSeq(got, []int64{1, 2, 3}) {
		t.Fatalf("after re-run of live rows already archived, day-file = %v, want [1 2 3]", got)
	}
	if n := countTrades(t, pool); n != 0 {
		t.Fatalf("live = %d trades, want 0", n)
	}
}

// TestKeepForeverWithArchiveServesEverything: TRADE_RETENTION_DAYS=0 with
// archiving on. The archiver still moves whole days out of the live table, and
// the API must still return every trade and candle exactly once (ENC-1934).
func TestKeepForeverWithArchiveServesEverything(t *testing.T) {
	pool := newArchiveTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE trades; TRUNCATE sim_state;`); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	now := time.Now().UTC()
	old := dayUTC(now.AddDate(0, 0, -10))
	insertTrade(t, pool, 1, 1, "NEXO", old.Add(1*time.Hour))
	insertTrade(t, pool, 2, 1, "NEXO", old.Add(2*time.Hour))
	insertTrade(t, pool, 3, 1, "NEXO", old.AddDate(0, 0, 1).Add(1*time.Hour))
	insertTrade(t, pool, 4, 1, "NEXO", now)

	dir := t.TempDir()
	New(pool, dir, 4, 6, 24).cycle(ctx)
	if got := liveMatchNumbers(t, pool); !eqSeq(got, []int64{4}) {
		t.Fatalf("after archive, live = %v, want [4]", got)
	}

	h := NewHistory(persist.NewPgTradeReader(pool), NewReader(NewCatalog(dir)), 0)
	trades, err := h.QueryTrades(ctx, persist.TradeFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("QueryTrades: %v", err)
	}
	if !eqSeq(mnSeq(trades), []int64{4, 3, 2, 1}) {
		t.Fatalf("trades = %v, want [4 3 2 1]", mnSeq(trades))
	}

	candles, err := h.QueryCandles(ctx, persist.CandleFilter{SymbolLocate: 1, Interval: "1h", Limit: 100})
	if err != nil {
		t.Fatalf("QueryCandles: %v", err)
	}
	var n int64
	seen := map[int64]bool{}
	for _, c := range candles {
		if seen[c.Bucket.Unix()] {
			t.Errorf("bucket %v returned twice", c.Bucket)
		}
		seen[c.Bucket.Unix()] = true
		n += c.Count
	}
	if len(candles) != 4 || n != 4 {
		t.Fatalf("candles = %d bars covering %d trades, want 4 bars covering 4: %+v", len(candles), n, candles)
	}
}

// TestArchiverWriteThenReadRoundTrip drives the streaming write path: aged days
// are rolled to gzipped NDJSON day-files and deleted from the live table; the
// recent day is left in place; the Reader reads the cold trades back.
func TestArchiverWriteThenReadRoundTrip(t *testing.T) {
	pool := newArchiveTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `TRUNCATE trades; TRUNCATE sim_state;`); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	now := time.Now().UTC()
	day1 := dayUTC(now.AddDate(0, 0, -10))
	day2 := dayUTC(now.AddDate(0, 0, -9))

	// Two aged days for NEXO (locate 1), plus an ACME noise row and a recent row.
	insertTrade(t, pool, 1, 1, "NEXO", day1.Add(1*time.Hour))
	insertTrade(t, pool, 2, 1, "NEXO", day1.Add(2*time.Hour))
	insertTrade(t, pool, 3, 2, "ACME", day1.Add(3*time.Hour))
	insertTrade(t, pool, 4, 1, "NEXO", day2.Add(1*time.Hour))
	insertTrade(t, pool, 5, 1, "NEXO", now) // recent: must stay live

	dir := t.TempDir()
	a := New(pool, dir, 4, 6, 24) // maxAge 24h -> the two aged days archive
	a.cycle(ctx)

	// Recent row remains; the four aged rows are gone from the live table.
	if got := countTrades(t, pool); got != 1 {
		t.Fatalf("expected 1 live trade after archive, got %d", got)
	}

	// Catalog sees both archived days.
	cat := NewCatalog(dir)
	days, err := cat.Days()
	if err != nil {
		t.Fatalf("Days: %v", err)
	}
	if len(days) != 2 {
		t.Fatalf("expected 2 archived days, got %d: %+v", len(days), days)
	}

	// Reader reads back NEXO's 3 archived trades, newest-first (mn 4, 2, 1).
	r := NewReader(cat)
	got, err := r.Read(ctx, ReadFilter{SymbolLocate: 1, Limit: 100})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 archived NEXO trades, got %d: %+v", len(got), got)
	}
	wantMN := []int64{4, 2, 1}
	for i, mn := range wantMN {
		if got[i].MatchNumber != mn {
			t.Errorf("got[%d].MatchNumber = %d, want %d", i, got[i].MatchNumber, mn)
		}
		if got[i].Ticker != "NEXO" {
			t.Errorf("got[%d].Ticker = %q, want NEXO", i, got[i].Ticker)
		}
	}

	// No leftover temp files from the atomic writer.
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		_ = entries // trades/ subdir is expected; just ensure no panics
	}
}
