package main

import (
	"syscall"
	"time"
)

// waitUntil returns once t has come. It asks the kernel to wait, with
// nanosleep, because Go's own time.Sleep can run well past a wait of a
// millisecond (DESIGN.md, Pace). A signal can end nanosleep early, so it asks
// again for whatever is left.
func waitUntil(t time.Time) {
	for left := time.Until(t); left > 0; left = time.Until(t) {
		ts := syscall.NsecToTimespec(int64(left))
		syscall.Nanosleep(&ts, nil)
	}
}
