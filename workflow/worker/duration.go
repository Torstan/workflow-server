// +gobra

package worker

const (
	maxSafeRemainingMs int64 = 9223372036854
	maxDurationNanos   int64 = 9223372036854775807
)

// remainingDurationNanos converts workflow remaining milliseconds to nanoseconds
// without int64 multiplication overflow (clamping <= 0 to 0 and oversized values to MaxInt64).
// @ ensures 0 <= nanos && nanos <= 9223372036854775807
// @ ensures remainingMs <= 0 ==> nanos == 0
// @ ensures (0 < remainingMs && remainingMs <= 9223372036854) ==> nanos == remainingMs * 1000000
// @ ensures remainingMs > 9223372036854 ==> nanos == 9223372036854775807
// @ decreases
func remainingDurationNanos(remainingMs int64) (nanos int64) {
	if remainingMs <= 0 {
		return 0
	}
	if remainingMs > maxSafeRemainingMs {
		return maxDurationNanos
	}
	return remainingMs * 1000000
}
