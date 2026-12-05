// +gobra

package store

import "workflowmvp/workflow/internal/model"

// settleAttempt decides a step's status when a worker reports a result or its execution expires.
// @ requires 1 <= maxAttempts && maxAttempts <= 2147483647
// @ requires 0 <= attempt && attempt <= maxAttempts
// @ requires pending ==> attempt < maxAttempts
// @ requires succeeded ==> reported
// @ ensures 0 <= used && used <= maxAttempts
// @ ensures used >= attempt
// @ ensures (pending && reported) ==> used == attempt + 1
// @ ensures (!pending || !reported) ==> used == attempt
// @ ensures next == model.Succeeded || next == model.Ready || next == model.Failed
// @ ensures succeeded ==> next == model.Succeeded
// @ ensures (!succeeded && used < maxAttempts) ==> next == model.Ready
// @ ensures (!succeeded && used == maxAttempts) ==> next == model.Failed
// @ ensures (pending && !reported) ==> (used == attempt && next == model.Ready)
// @ decreases
func settleAttempt(attempt, maxAttempts int, pending, reported, succeeded bool) (used int, next model.Status) {
	used = attempt
	if pending && reported {
		used++
	}
	if succeeded {
		return used, model.Succeeded
	}
	if used >= maxAttempts {
		return used, model.Failed
	}
	return used, model.Ready
}
