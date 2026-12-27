//go:build !linux

package main

import "time"

// waitUntil returns once t has come. The runs that count are made on Linux,
// where wait_linux.go asks the kernel; anywhere else, Go's own sleep is good
// enough for the tests.
func waitUntil(t time.Time) {
	time.Sleep(time.Until(t))
}
