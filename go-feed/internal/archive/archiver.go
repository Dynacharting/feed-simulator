package archive

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Archiver periodically moves old trades from PostgreSQL to local gzipped NDJSON
// files, deleting the oldest archives when total size exceeds maxBytes.
type Archiver struct {
	pool     *pgxpool.Pool
	dir      string
	maxBytes int64
	interval time.Duration
	maxAge   time.Duration
}

// New creates a new Archiver.
func New(pool *pgxpool.Pool, dir string, maxGB, intervalHours, afterHours int) *Archiver {
	return &Archiver{
		pool:     pool,
		dir:      dir,
		maxBytes: int64(maxGB) * 1 << 30,
		interval: time.Duration(intervalHours) * time.Hour,
		maxAge:   time.Duration(afterHours) * time.Hour,
	}
}

// Run starts the periodic archive loop. Blocks until ctx is cancelled.
func (a *Archiver) Run(ctx context.Context) {
	log.Printf("trade archiver: dir=%s max=%dGB interval=%v age=%v",
		a.dir, a.maxBytes>>30, a.interval, a.maxAge)

	a.cycle(ctx)

	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.cycle(ctx)
		}
	}
}

func (a *Archiver) cycle(ctx context.Context) {
	cursor, err := a.loadCursor(ctx)
	if err != nil {
		log.Printf("trade archiver: load cursor: %v", err)
		return
	}

	// First fold in stragglers: trades that committed into a day after that day
	// was archived. They are behind the history split (so the API cannot see
	// them) and behind the cursor (so retention may delete them), so they must
	// reach their day-file before anything else (ENC-1934).
	if !cursor.IsZero() {
		if err := a.sweepStragglers(ctx, cursor); err != nil {
			log.Printf("trade archiver: late trades: %v", err)
		}
	}

	// Archive whole UTC days that are fully older than maxAge, one day at a time.
	// Day-alignment means each day-file is written exactly once with its complete
	// contents, and streaming a single day keeps memory bounded (no whole-window
	// load, no in-memory buffer).
	cutoffDay := dayUTC(time.Now().Add(-a.maxAge))

	day, ok, err := a.startDay(ctx, cursor)
	if err != nil {
		log.Printf("trade archiver: start day: %v", err)
		return
	}
	if !ok {
		return // no trades to archive
	}

	for day.Before(cutoffDay) {
		select {
		case <-ctx.Done():
			return
		default:
		}

		next := day.AddDate(0, 0, 1)
		n, err := a.archiveDay(ctx, day, &next)
		if err != nil {
			log.Printf("trade archiver: archive %s: %v", day.Format("2006-01-02"), err)
			return
		}
		if n > 0 {
			log.Printf("trade archiver: archived %d trades for %s", n, day.Format("2006-01-02"))
		}
		day = next
	}

	a.rotate()
}

// sweepStragglers archives every live trade older than the cursor, merging each
// day's into its existing day-file. It walks forward one day at a time and
// visits each day at most once per call, so trades still arriving cannot keep
// it going. A day it cannot merge (an unreadable day-file, say) is logged and
// skipped, so one bad day does not stop the rest of the cycle; its trades stay
// live and are retried next cycle. Only a database error ends the sweep early.
func (a *Archiver) sweepStragglers(ctx context.Context, cursor time.Time) error {
	var from time.Time // zero: no lower bound yet
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var oldest *time.Time
		if err := a.pool.QueryRow(ctx,
			`SELECT min(executed_at) FROM trades WHERE executed_at >= $1 AND executed_at < $2`,
			from, cursor).Scan(&oldest); err != nil {
			return fmt.Errorf("min straggler: %w", err)
		}
		if oldest == nil {
			return nil
		}
		day := dayUTC(*oldest)
		from = day.AddDate(0, 0, 1)
		n, err := a.archiveDay(ctx, day, nil)
		if err != nil {
			log.Printf("trade archiver: late trades for %s left live: %v", day.Format("2006-01-02"), err)
			continue
		}
		if n > 0 {
			log.Printf("trade archiver: merged %d late trades into %s", n, day.Format("2006-01-02"))
		}
	}
}

// dayUTC truncates t to UTC midnight.
func dayUTC(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}

// startDay returns the first UTC day to archive: the day after the cursor, or
// the earliest trade's day when the cursor is unset. ok is false when there are
// no trades at all.
func (a *Archiver) startDay(ctx context.Context, cursor time.Time) (time.Time, bool, error) {
	if !cursor.IsZero() {
		return dayUTC(cursor), true, nil
	}
	var earliest *time.Time
	if err := a.pool.QueryRow(ctx, `SELECT min(executed_at) FROM trades`).Scan(&earliest); err != nil {
		return time.Time{}, false, fmt.Errorf("min executed_at: %w", err)
	}
	if earliest == nil {
		return time.Time{}, false, nil
	}
	return dayUTC(*earliest), true, nil
}

// archiveDay moves the live trades of one UTC day into its gzipped NDJSON
// day-file and returns how many live trades it moved.
//
//   - The day-file is never replaced, only extended: when one already exists,
//     its records and the live rows are merged in time order into a new file,
//     with a trade present in both written once (same match number). The new
//     file is written to a temp name and renamed into place. Both inputs are
//     streamed, so memory is bounded by the trades sharing one timestamp.
//   - The read, the delete and (when advanceTo is non-nil) the cursor update
//     run in one REPEATABLE READ transaction. The delete therefore removes
//     exactly the rows that went into the file, and the cursor moves if and
//     only if the delete commits. A trade committed into the day after the
//     read stays live, behind the cursor, for sweepStragglers (ENC-1934).
func (a *Archiver) archiveDay(ctx context.Context, day time.Time, advanceTo *time.Time) (int, error) {
	next := day.AddDate(0, 0, 1)
	tx, err := a.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit

	rows, err := tx.Query(ctx,
		`SELECT match_number, symbol_locate, ticker, price, shares, aggressor, executed_at
		 FROM trades
		 WHERE executed_at >= $1 AND executed_at < $2
		 ORDER BY executed_at ASC, match_number ASC`,
		day, next)
	if err != nil {
		return 0, fmt.Errorf("query: %w", err)
	}
	live := &rowIter{rows: rows}
	count, err := a.mergeDay(day, live)
	rows.Close()
	if err != nil {
		return 0, err
	}

	if count > 0 {
		tag, err := tx.Exec(ctx,
			`DELETE FROM trades WHERE executed_at >= $1 AND executed_at < $2`, day, next)
		if err != nil {
			return 0, fmt.Errorf("delete archived range: %w", err)
		}
		if tag.RowsAffected() != int64(count) {
			return 0, fmt.Errorf("delete archived range: deleted %d rows, archived %d; rolled back", tag.RowsAffected(), count)
		}
	}
	if advanceTo != nil {
		if err := upsertCursor(ctx, tx, *advanceTo); err != nil {
			return 0, fmt.Errorf("save cursor: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return count, nil
}

// mergeDay writes day's file as the time-ordered union of its existing records
// and live, and returns how many live rows were consumed. With no live rows the
// existing file is left untouched.
func (a *Archiver) mergeDay(day time.Time, live *rowIter) (int, error) {
	b, bok, err := live.next()
	if err != nil {
		return 0, err
	}
	if !bok {
		return 0, nil
	}

	w, err := newDayWriter(a.dir, day)
	if err != nil {
		return 0, err
	}
	old, err := openDayFile(w.finalPath)
	if err != nil {
		w.abort()
		return 0, err
	}
	defer old.close()

	count := 0
	fail := func(err error) (int, error) { w.abort(); return 0, err }
	a1, aok, err := old.next()
	if err != nil {
		return fail(err)
	}
	for aok || bok {
		switch {
		case aok && (!bok || a1.ExecutedAt.Before(b.ExecutedAt)):
			if err := w.encode(&a1); err != nil {
				return fail(err)
			}
			if a1, aok, err = old.next(); err != nil {
				return fail(err)
			}
		case bok && (!aok || b.ExecutedAt.Before(a1.ExecutedAt)):
			if err := w.encode(&b); err != nil {
				return fail(err)
			}
			count++
			if b, bok, err = live.next(); err != nil {
				return fail(err)
			}
		default: // same instant in both: write each match number once
			t := a1.ExecutedAt
			group := map[int64]tradeDoc{}
			for aok && a1.ExecutedAt.Equal(t) {
				group[a1.MatchNumber] = a1
				if a1, aok, err = old.next(); err != nil {
					return fail(err)
				}
			}
			for bok && b.ExecutedAt.Equal(t) {
				group[b.MatchNumber] = b
				count++
				if b, bok, err = live.next(); err != nil {
					return fail(err)
				}
			}
			keys := make([]int64, 0, len(group))
			for k := range group {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
			for _, k := range keys {
				d := group[k]
				if err := w.encode(&d); err != nil {
					return fail(err)
				}
			}
		}
	}
	if err := w.commit(); err != nil {
		return 0, err
	}
	return count, nil
}

// rowIter yields live trades from a query, in its order.
type rowIter struct{ rows pgx.Rows }

func (it *rowIter) next() (tradeDoc, bool, error) {
	var d tradeDoc
	if !it.rows.Next() {
		if err := it.rows.Err(); err != nil {
			return d, false, fmt.Errorf("iterate: %w", err)
		}
		return d, false, nil
	}
	if err := it.rows.Scan(&d.MatchNumber, &d.SymbolLocate, &d.Ticker, &d.Price, &d.Shares, &d.Aggressor, &d.ExecutedAt); err != nil {
		return d, false, fmt.Errorf("scan: %w", err)
	}
	return d, true, nil
}

// fileIter yields the records of an existing day-file in file order (which is
// time order). A missing file yields nothing.
type fileIter struct {
	file *os.File
	gz   *gzip.Reader
	sc   *bufio.Scanner
	path string
}

func openDayFile(path string) (*fileIter, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return &fileIter{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("gunzip %s: %w", path, err)
	}
	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 0, 64*1024), maxLineBytes)
	return &fileIter{file: f, gz: gz, sc: sc, path: path}, nil
}

func (it *fileIter) next() (tradeDoc, bool, error) {
	var d tradeDoc
	if it.sc == nil {
		return d, false, nil
	}
	for it.sc.Scan() {
		line := it.sc.Bytes()
		if len(line) == 0 {
			continue
		}
		if err := json.Unmarshal(line, &d); err != nil {
			return d, false, fmt.Errorf("decode %s: %w", it.path, err)
		}
		return d, true, nil
	}
	if err := it.sc.Err(); err != nil {
		return d, false, fmt.Errorf("scan %s: %w", it.path, err)
	}
	return d, false, nil
}

func (it *fileIter) close() {
	if it.gz != nil {
		it.gz.Close()
	}
	if it.file != nil {
		it.file.Close()
	}
}

// dayWriter streams trades to <dir>/trades/YYYY/MM/DD.jsonl.gz via a temp file
// that is renamed into place on commit (atomic) or discarded on abort.
type dayWriter struct {
	finalPath string
	tmpPath   string
	file      *os.File
	gz        *gzip.Writer
	enc       *json.Encoder
}

func newDayWriter(dir string, day time.Time) (*dayWriter, error) {
	final := filepath.Join(dir, "trades", day.UTC().Format("2006/01/02")+".jsonl.gz")
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		return nil, fmt.Errorf("mkdir: %w", err)
	}
	tmp := final + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return nil, fmt.Errorf("create: %w", err)
	}
	gz := gzip.NewWriter(f)
	return &dayWriter{finalPath: final, tmpPath: tmp, file: f, gz: gz, enc: json.NewEncoder(gz)}, nil
}

func (w *dayWriter) encode(d *tradeDoc) error {
	if err := w.enc.Encode(d); err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	return nil
}

func (w *dayWriter) commit() error {
	if err := w.gz.Close(); err != nil {
		w.file.Close()
		return fmt.Errorf("gzip close: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		w.file.Close()
		return fmt.Errorf("sync: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	if err := os.Rename(w.tmpPath, w.finalPath); err != nil {
		return fmt.Errorf("rename: %w", err)
	}
	return nil
}

func (w *dayWriter) abort() {
	w.gz.Close()
	w.file.Close()
	os.Remove(w.tmpPath)
}

// archiveCursorKey is the sim_state key holding the start of the first day the
// forward pass has not archived yet.
const archiveCursorKey = "archive_cursor"

// tradeDoc mirrors the trades table row.
type tradeDoc struct {
	MatchNumber  int64     `json:"match_number"`
	SymbolLocate int16     `json:"symbol_locate"`
	Ticker       string    `json:"ticker"`
	Price        float64   `json:"price"`
	Shares       int32     `json:"shares"`
	Aggressor    string    `json:"aggressor"`
	ExecutedAt   time.Time `json:"executed_at"`
}

func (a *Archiver) loadCursor(ctx context.Context) (time.Time, error) {
	var t time.Time
	err := a.pool.QueryRow(ctx,
		`SELECT value_time FROM sim_state WHERE key = $1`, archiveCursorKey).Scan(&t)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, nil
		}
		return time.Time{}, err
	}
	return t, nil
}

// execer is what upsertCursor needs: a pool or a transaction.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// upsertCursor records t as the start of the first day not yet archived.
func upsertCursor(ctx context.Context, q execer, t time.Time) error {
	_, err := q.Exec(ctx,
		`INSERT INTO sim_state (key, value_time, updated_at)
		 VALUES ($1, $2, now())
		 ON CONFLICT (key) DO UPDATE SET value_time = EXCLUDED.value_time, updated_at = EXCLUDED.updated_at`,
		archiveCursorKey, t)
	return err
}

// rotate deletes the oldest archive files until total size is under maxBytes.
func (a *Archiver) rotate() {
	root := filepath.Join(a.dir, "trades")

	type entry struct {
		path string
		size int64
	}

	var files []entry
	var total int64

	filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		files = append(files, entry{path: path, size: info.Size()})
		total += info.Size()
		return nil
	})

	if total <= a.maxBytes {
		return
	}

	// Sort oldest first (path is YYYY/MM/DD so lexicographic = chronological).
	sort.Slice(files, func(i, j int) bool {
		return files[i].path < files[j].path
	})

	for _, f := range files {
		if total <= a.maxBytes {
			break
		}
		if err := os.Remove(f.path); err != nil {
			log.Printf("trade archiver: remove %s: %v", f.path, err)
			continue
		}
		total -= f.size
		log.Printf("trade archiver: rotated out %s (%d bytes)", f.path, f.size)
	}
}
