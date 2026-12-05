// +gobra

package app

/*@
ghost
pure
requires effBase > 0 && maxBackoff > 0 && attempt >= 1
ensures 1 <= res && res <= maxBackoff
ensures effBase <= maxBackoff ==> res >= effBase
ensures effBase >= maxBackoff ==> res == maxBackoff
decreases attempt
func cappedExpBackoff(effBase, maxBackoff, attempt integer) (res integer) {
	return effBase >= maxBackoff ? maxBackoff :
		(attempt <= 1 ? effBase :
			(effBase >= maxBackoff - effBase ? maxBackoff :
				cappedExpBackoff(effBase + effBase, maxBackoff, attempt - 1)))
}

ghost
requires effBase > 0 && maxBackoff > 0 && attempt >= 1
ensures cappedExpBackoff(effBase, maxBackoff, attempt) <= cappedExpBackoff(effBase, maxBackoff, attempt + 1)
decreases attempt
func lemmaCappedExpBackoffStepMonotone(effBase, maxBackoff, attempt integer) {
	if effBase < maxBackoff && attempt > 1 && effBase < maxBackoff - effBase {
		lemmaCappedExpBackoffStepMonotone(effBase + effBase, maxBackoff, attempt - 1)
	}
}
@*/

// notifyBackoffNanos computes capped exponential backoff without int64 overflow.
// @ requires defaultBaseNanos > 0 && 0 < maxBackoffNanos && maxBackoffNanos <= 9223372036854775807 && 1 <= attempt && attempt <= 2147483647
// @ ensures 1 <= delay && delay <= maxBackoffNanos
// @ ensures integer(delay) == cappedExpBackoff(integer(baseNanos > 0 ? baseNanos : defaultBaseNanos), integer(maxBackoffNanos), integer(attempt))
// @ ensures (baseNanos > 0 && baseNanos <= maxBackoffNanos) ==> delay >= baseNanos
// @ ensures (baseNanos <= 0 && defaultBaseNanos <= maxBackoffNanos) ==> delay >= defaultBaseNanos
// @ ensures (attempt == 1 && baseNanos > 0) ==> delay == (baseNanos < maxBackoffNanos ? baseNanos : maxBackoffNanos)
// @ ensures (attempt == 1 && baseNanos <= 0) ==> delay == (defaultBaseNanos < maxBackoffNanos ? defaultBaseNanos : maxBackoffNanos)
// @ ensures attempt < 2147483647 ==> integer(delay) <= cappedExpBackoff(integer(baseNanos > 0 ? baseNanos : defaultBaseNanos), integer(maxBackoffNanos), integer(attempt + 1))
// @ decreases
func notifyBackoffNanos(baseNanos, defaultBaseNanos, maxBackoffNanos int64, attempt int) (delay int64) {
	effBase := baseNanos
	if effBase <= 0 {
		effBase = defaultBaseNanos
	}
	if effBase >= maxBackoffNanos {
		//@ if attempt < 2147483647 { lemmaCappedExpBackoffStepMonotone(integer(effBase), integer(maxBackoffNanos), integer(attempt)) }
		return maxBackoffNanos
	}
	delay = effBase
	//@ invariant 1 <= step && step <= attempt
	//@ invariant 1 <= delay && delay < maxBackoffNanos
	//@ invariant cappedExpBackoff(integer(delay), integer(maxBackoffNanos), integer(attempt - step + 1)) == cappedExpBackoff(integer(effBase), integer(maxBackoffNanos), integer(attempt))
	//@ decreases attempt - step
	for step := 1; step < attempt; step++ {
		if delay >= maxBackoffNanos-delay {
			//@ if attempt < 2147483647 { lemmaCappedExpBackoffStepMonotone(integer(effBase), integer(maxBackoffNanos), integer(attempt)) }
			return maxBackoffNanos
		}
		delay = delay + delay
	}
	//@ if attempt < 2147483647 { lemmaCappedExpBackoffStepMonotone(integer(effBase), integer(maxBackoffNanos), integer(attempt)) }
	return delay
}
