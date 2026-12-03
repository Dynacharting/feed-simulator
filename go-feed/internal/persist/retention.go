package persist

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RunRetention periodically deletes trades older than the retention period.
// Blocks until ctx is cancelled. Pass retentionDays <= 0 to disable.
//
// archiving says whether the archiver is running. When it is, retention deletes
// nothing: the archiver deletes exactly the rows it writes to a day-file, in the
// same transaction, so any row retention could still find is one that is not
// archived. The archiver alone bounds the live table then, and the size log
// below keeps running (ENC-1934).
func RunRetention(ctx context.Context, store *Store, retentionDays int, archiving bool) {
	if retentionDays <= 0 {
		log.Println("trade retention disabled (keep forever)")
		return
	}

	interval := 1 * time.Hour
	if archiving {
		log.Printf("trade retention: archiving is on, so nothing is pruned; the archiver moves old days out (size logged every %v, budget %d GiB)",
			interval, SizeBudgetBytes>>30)
	} else {
		log.Printf("trade retention: pruning trades older than %d days every %v (storage budget %d GiB)",
			retentionDays, interval, SizeBudgetBytes>>30)
	}

	mon := &sizeMonitor{}

	// Run once immediately on startup, then on the ticker.
	prune(ctx, store, retentionDays, archiving)
	mon.report(ctx, store)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			prune(ctx, store, retentionDays, archiving)
			mon.reportAt(ctx, store, now)
		}
	}
}

// sizeMonitor logs DB size each retention tick and estimates days-to-cap from
// the growth observed between ticks.
type sizeMonitor struct {
	prevBytes int64
	prevTime  time.Time
	havesPrev bool
	warned    bool // latched once above the high-water mark (edge-triggered WARN)
}

func (m *sizeMonitor) report(ctx context.Context, store *Store) {
	m.reportAt(ctx, store, time.Now())
}

func (m *sizeMonitor) reportAt(ctx context.Context, store *Store, now time.Time) {
	size, err := queryDBSize(ctx, store.pool)
	if err != nil {
		log.Printf("db size: %v", err)
		return
	}

	msg := fmt.Sprintf("db size: %.1f MiB (%.1f%% of %d GiB budget; trades %.1f MiB + idx %.1f MiB)",
		mib(size.DatabaseBytes), size.PctOfBudget(), SizeBudgetBytes>>30,
		mib(size.TradesBytes), mib(size.TradesIndexBytes))

	if m.havesPrev {
		dt := now.Sub(m.prevTime).Seconds()
		grew := size.DatabaseBytes - m.prevBytes
		if dt > 0 && grew > 0 {
			bytesPerDay := float64(grew) / dt * 86400
			remaining := float64(SizeBudgetBytes - size.DatabaseBytes)
			daysToCap := remaining / bytesPerDay
			msg += fmt.Sprintf("; +%.1f MiB/day -> ~%.1f days to cap", bytesPerDay/(1<<20), daysToCap)
		}
	}
	log.Print(msg)

	// Edge-triggered high-water WARN so operators see it before the hard cap.
	pct := size.PctOfBudget()
	if warn, cleared := m.updateHighWater(pct); warn {
		log.Printf("WARN db size %.1f%% of %d GiB budget (>= %.0f%% high-water) — reduce TRADE_RETENTION_DAYS to stay under the cap",
			pct, SizeBudgetBytes>>30, HighWaterPct)
	} else if cleared {
		log.Printf("db size back under high-water mark (%.1f%% of budget)", pct)
	}

	m.prevBytes = size.DatabaseBytes
	m.prevTime = now
	m.havesPrev = true
}

// updateHighWater applies edge-triggered high-water tracking for pct and
// reports the WARN/clear transitions. A 5-point hysteresis below HighWaterPct
// avoids flapping when size hovers around the threshold.
func (m *sizeMonitor) updateHighWater(pct float64) (warn, cleared bool) {
	switch {
	case pct >= HighWaterPct && !m.warned:
		m.warned = true
		return true, false
	case pct < HighWaterPct-5 && m.warned:
		m.warned = false
		return false, true
	}
	return false, false
}

func mib(b int64) float64 { return float64(b) / (1 << 20) }

func prune(ctx context.Context, store *Store, retentionDays int, archiving bool) {
	cutoff := time.Now().AddDate(0, 0, -retentionDays)
	n, err := PruneBefore(ctx, store.pool, cutoff, archiving)
	if err != nil {
		log.Printf("trade retention prune error: %v", err)
		return
	}
	if n > 0 {
		log.Printf("trade retention: pruned %d trades older than %s", n, cutoff.Format(time.DateOnly))
	}
}

// PruneBefore deletes trades executed before cutoff and returns how many went.
// With archiving on, the delete is additionally bounded by the archiver's
// cursor in the same statement: a trade leaves the live table only once its day
// is in a committed day-file. With no cursor yet (nothing archived), the
// subquery is NULL and nothing is deleted.
func PruneBefore(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, archiving bool) (int64, error) {
	sql := `DELETE FROM trades WHERE executed_at < $1`
	args := []any{cutoff}
	if archiving {
		sql += ` AND executed_at < (SELECT value_time FROM sim_state WHERE key = $2)`
		args = append(args, ArchiveCursorKey)
	}
	result, err := pool.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
