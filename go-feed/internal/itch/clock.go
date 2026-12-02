package itch

import (
	"sync"
	"time"
)

// Clock assigns per-message ITCH timestamps (nanoseconds since midnight UTC)
// and keeps the session date those timestamps count from.
//
// Every message gets its own timestamp, strictly greater than the previous
// one stamped by this Clock — except that adjacent messages sharing a non-zero
// ExecGroup (the executions of one aggressive order) share one timestamp, as
// a real matching engine reports them. Within one session date the sequence is
// therefore monotone non-decreasing for everything stamped by one Clock; at a
// midnight rollover it restarts near zero, and the Clock reports the rollover
// so the caller can put the new date on the wire first (see Stamp).
//
// The timestamp and the date of a message are derived from the same reading,
// so a consumer that combines them gets back exactly the instant stamped.
//
// Clock is safe for concurrent use, but monotonicity on a *stream* also needs
// the caller to deliver messages in stamping order (Manager holds one lock
// across stamp and fan-out for exactly that reason).
type Clock struct {
	mu   sync.Mutex
	day  string // session date of last, YYYY-MM-DD; "" before the first stamp
	last int64
	now  func() time.Time
}

// SessionZone names the zone the ITCH timestamp midnight counts from. It is
// sent on the wire as the session-start message's "tz".
const SessionZone = "UTC"

// sessionLoc is the location SessionZone names.
var sessionLoc = time.UTC

// NewClock returns a Clock reading the system time.
func NewClock() *Clock { return &Clock{now: time.Now} }

// NewClockAt returns a Clock reading now instead of the system time.
func NewClockAt(now func() time.Time) *Clock { return &Clock{now: now} }

// Rollover reports that the session date changed at msgs[Before], the first
// message of the new day in the slice passed to Stamp.
//
// Normally Msg is a session-start message the Clock inserted for the new date;
// it belongs on the stream immediately before msgs[Before]. When msgs[Before]
// is itself a session start, nothing is inserted: InPlace is set, msgs[Before]
// already carries the new date, and Msg is a copy of it. The day has changed
// for every stream the Clock stamps, so the caller still owes the new date to
// every stream other than the one msgs is bound for.
type Rollover struct {
	Before  int
	Msg     Message
	InPlace bool
}

// Stamp sets Timestamp on every message in msgs, in order, and Date on every
// session-start message (IsSessionStart) among them.
//
// When the session date changes at a message that is not itself a session
// start, Stamp returns a Rollover carrying a freshly stamped session-start
// message for the new date; the caller must deliver it before msgs[Before].
// When it changes at a session start, Stamp returns an InPlace Rollover (see
// Rollover). The first stamp a Clock ever makes establishes its date and never reports a
// rollover. msgs is stamped in place; the result is nil on every ordinary day.
func (c *Clock) Stamp(msgs []Message) []Rollover {
	c.mu.Lock()
	defer c.mu.Unlock()
	var rolls []Rollover
	for i := range msgs {
		if i > 0 && msgs[i].ExecGroup != 0 && msgs[i].ExecGroup == msgs[i-1].ExecGroup {
			msgs[i].Timestamp = msgs[i-1].Timestamp
			continue
		}
		ts, rolled := c.next()
		if rolled && !IsSessionStart(&msgs[i]) {
			start := SessionStart()
			start.Timestamp = ts
			start.Date = c.day
			rolls = append(rolls, Rollover{Before: i, Msg: start})
			ts, _ = c.next() // the date goes first; the message follows it
		}
		msgs[i].Timestamp = ts
		if IsSessionStart(&msgs[i]) {
			msgs[i].Date = c.day
			if rolled {
				rolls = append(rolls, Rollover{Before: i, Msg: msgs[i], InPlace: true})
			}
		}
	}
	return rolls
}

// next reads the clock once and returns the timestamp for it, and whether the
// session date moved forward. A reading on an earlier date than the session's
// (the clock stepped back across midnight) is jitter: the session date stays
// and the sequence advances by one, as it does for any backward step.
func (c *Clock) next() (int64, bool) {
	r := c.now().In(sessionLoc)
	day := r.Format(time.DateOnly)
	midnight := time.Date(r.Year(), r.Month(), r.Day(), 0, 0, 0, 0, sessionLoc)
	t := r.Sub(midnight).Nanoseconds()

	switch {
	case c.day == "":
		c.day, c.last = day, t
		return t, false
	case day > c.day: // YYYY-MM-DD orders lexically
		c.day, c.last = day, t
		return t, true
	case day == c.day && t > c.last:
		c.last = t
		return t, false
	default:
		c.last++
		return c.last, false
	}
}
