package main

import (
	"testing"
	"time"
)

// fakeClock is a clock that moves only when a test moves it. A wait on it
// ends late, as a real one does.
type fakeClock struct {
	t    time.Time
	late time.Duration
}

func (c *fakeClock) now() time.Time    { return c.t }
func (c *fakeClock) until(t time.Time) { c.t = t.Add(c.late) }

// Each value goes out an interval after the one before it was due, whatever
// that one's round trip and a late wait cost, so nothing adds up. A value
// that takes longer than the interval holds the next one back, which then
// goes out at once, and the ones after it keep the interval: nothing is made
// up.
func TestPace(t *testing.T) {
	const us = time.Microsecond
	start := time.Unix(0, 0)
	c := &fakeClock{t: start, late: 60 * us}
	pc := &pace{interval: time.Millisecond, now: c.now, until: c.until}
	for i, v := range []struct {
		sent time.Duration // when the value should go out, after the start
		took time.Duration // how long it then takes to be taken
	}{
		{0, 250 * us},
		{1060 * us, 250 * us},
		{2060 * us, 5300 * us}, // the client stalls
		{7360 * us, 100 * us},  // overdue, so it goes out at once
		{8420 * us, 250 * us},  // an interval later, not at once
		{9420 * us, 250 * us},
	} {
		pc.wait()
		if got := c.t.Sub(start); got != v.sent {
			t.Fatalf("value %d went out after %v, want %v", i+1, got, v.sent)
		}
		c.t = c.t.Add(v.took)
	}
}

// After a fault that started on the loop, the value it held goes out, and the
// next one keeps the interval instead of following at once.
func TestPaceRestart(t *testing.T) {
	c := &fakeClock{t: time.Unix(0, 0)}
	pc := &pace{interval: time.Millisecond, now: c.now, until: c.until}
	pc.wait()
	pc.wait()
	c.t = c.t.Add(2 * time.Second) // the fault starts, and the loop waits for it
	pc.restart()
	held := c.t
	pc.wait()
	if got := c.t.Sub(held); got != time.Millisecond {
		t.Errorf("the value after the held one went out %v later, want 1ms", got)
	}
}

// waitUntil never returns early. How late it is depends on the machine, so
// that is measured in real runs, by the pace check.
func TestWaitUntil(t *testing.T) {
	for range 20 {
		due := time.Now().Add(500 * time.Microsecond)
		waitUntil(due)
		if early := time.Until(due); early > 0 {
			t.Fatalf("returned %v early", early)
		}
	}
	waitUntil(time.Now().Add(-time.Second)) // already past: returns at once
}
