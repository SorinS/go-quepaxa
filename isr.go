package quepaxa

// ISR is the specialized constant-space interval summary register of the
// paper's Algorithm 3, generalized from integers to Proposal values with
// the zero Proposal as nil and better (max under Less) as the aggregate
// combinator.
//
// An ISR accepts a succession of values, each associated with a logical
// time step, and in response to each invocation returns a concise summary
// of the values presented so far in the current and immediately-prior
// steps. It is not concurrency-safe by itself; the Recorder serializes
// access.
type ISR struct {
	S  uint32   // current logical step, initially 0
	Fc Proposal // first value received in current step
	Ac Proposal // max value seen in current step
	Ap Proposal // max value seen in prior step
}

// Record implements Algorithm 3:
//
//	if s == S:      Ac = max(Ac, v)                       // aggregate
//	else if s > S:  Ap = (s == S+1) ? Ac : nil            // advance
//	                S = s; Fc = v; Ac = v
//	(s < S: v is obsolete, discard)
//	return (S, Fc, Ap)
//
// The returned triple is (s', f', a'): the register's current step, the
// first value recorded in that step, and the aggregate (max) of all values
// recorded in the immediately-prior step (nil if none).
func (r *ISR) Record(s uint32, v Proposal) (uint32, Proposal, Proposal) {
	switch {
	case s == r.S: // aggregate all values seen in this step
		r.Ac = better(r.Ac, v)
	case s > r.S: // advance to a higher step
		if s == r.S+1 { // exactly one step forward
			r.Ap = r.Ac // current aggregate now prior
		} else { // skipping one or more step(s)
			r.Ap = Proposal{} // we saw nothing in s-1
		}
		r.S = s  // advance to the new higher step
		r.Fc = v // record first proposal this step
		r.Ac = v // initial aggregate for this step
		// case s < r.S: v is obsolete; discard it.
	}
	return r.S, r.Fc, r.Ap
}
