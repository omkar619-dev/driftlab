package main

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"
)

// The wait for the new topic ends only once every broker knows it, and a
// broker that knows it isn't asked again. The runner used to stop at the
// first broker that did, so on a cluster that had just started, a run could
// begin before the others had heard of its topic.
func TestWaitForEvery(t *testing.T) {
	want := map[int32]int{1: 1, 2: 3, 3: 2} // how many times each broker has to be asked
	asked := map[int32]int{}
	knows := func(_ context.Context, broker int32) bool {
		asked[broker]++
		return asked[broker] >= want[broker]
	}
	if err := waitForEvery(context.Background(), []int32{1, 2, 3}, "t", knows); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(asked, want) {
		t.Errorf("asked each broker %v times, want %v", asked, want)
	}
}

// A broker that never knows the topic ends the wait when the time runs out,
// and the error names that broker, and only that one.
func TestWaitForEveryTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	knows := func(_ context.Context, broker int32) bool { return broker != 2 }
	err := waitForEvery(ctx, []int32{1, 2, 3}, "t", knows)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "brokers [2] never") {
		t.Errorf("got error %v, want the deadline, naming broker 2", err)
	}
}
