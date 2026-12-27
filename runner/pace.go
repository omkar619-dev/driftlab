// The pace of a run: one value every interval, and the report, at the end of
// the run, of the pace it really had (DESIGN.md, Pace).

package main

import (
	"fmt"
	"io"
	"slices"
	"time"
)

// pace holds a run to one value every interval. Each value is due an interval
// after the one before it was due, not after it was taken, so neither the
// pipe nor a wait that ends late adds up over the run. A value that is
// overdue when the run gets to it goes out at once, and the next is due an
// interval after that: what a stall held back isn't made up. So a client that
// stops taking values shows as a gap, and never gets a burst from the runner.
type pace struct {
	interval time.Duration
	due      time.Time         // when the last value was due; zero before the first
	now      func() time.Time  // the clock
	until    func(t time.Time) // returns once t has come
}

// newPace is a pace on the real clock.
func newPace(interval time.Duration) *pace {
	return &pace{interval: interval, now: time.Now, until: waitUntil}
}

// wait returns once the next value is due. The first is due at once.
func (pc *pace) wait() {
	now := pc.now()
	if pc.due.IsZero() {
		pc.due = now
		return
	}
	pc.due = pc.due.Add(pc.interval)
	if now.After(pc.due) {
		pc.due = now
		return
	}
	pc.until(pc.due)
}

// restart makes the value the run is about to send due now. A fault that
// starts on the loop holds the values back while docker acts, and the value
// it held shouldn't be followed at once by another.
func (pc *pace) restart() {
	pc.due = pc.now()
}

// paceCheck writes, at the end of the runner's stderr, the time from one
// publish to the next as the run really had it, at the median and at the 90th
// percentile, beside the interval the run was to keep. sent is when each
// publish was sent.
func paceCheck(logs io.Writer, interval time.Duration, sent []time.Time) {
	if len(sent) < 2 {
		return
	}
	gaps := make([]time.Duration, len(sent)-1)
	for i := range gaps {
		gaps[i] = sent[i+1].Sub(sent[i])
	}
	slices.Sort(gaps)
	median, p90 := gaps[len(gaps)/2], gaps[len(gaps)*9/10]
	fmt.Fprintf(logs, "pace check: a value every %v at the median and %v at the 90th percentile, for an interval of %v\n",
		median.Round(time.Microsecond), p90.Round(time.Microsecond), interval)
}
