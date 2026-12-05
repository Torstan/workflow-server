package worker

import (
	"math"
	"testing"
	"time"
)

func TestRemainingDurationNanos(t *testing.T) {
	maxSafe := math.MaxInt64 / int64(time.Millisecond)
	for _, tc := range []struct {
		in   int64
		want int64
	}{
		{-500, 0},
		{0, 0},
		{1, int64(time.Millisecond)},
		{maxSafe, maxSafe * int64(time.Millisecond)},
		{maxSafe + 1, math.MaxInt64},
		{math.MaxInt64, math.MaxInt64},
	} {
		if got := remainingDurationNanos(tc.in); got != tc.want {
			t.Errorf("remainingDurationNanos(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
