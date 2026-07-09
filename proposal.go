// Package quepaxa implements the QuePaxa consensus protocol
// (Tennage et al., "QuePaxa: Escaping the tyranny of timeouts in consensus",
// SOSP 2023). Each replica plays a passive recorder role (an interval
// summary register per slot, Algorithm 3) and an active proposer role
// (Algorithm 4) that drives consensus by RPC-ing recorders.
package quepaxa

import "math"

// H is the reserved maximum priority, used only by the round-1 leader's
// fast-path proposal. Random priorities are drawn from [1, H-1].
const H uint64 = math.MaxUint64

// Proposal is a prioritized consensus proposal ⟨priority, proposer, value⟩.
// The paper compares proposals as one fixed-width integer concatenation;
// here the (Priority, Proposer) pair totally orders proposals, since two
// proposals with equal (Priority, Proposer) come from the same proposer and
// carry the same value. The zero Proposal is the ISR nil value.
type Proposal struct {
	Priority uint64
	Proposer uint32 // replica ID, tie-breaker
	Value    []byte
}

// IsNil reports whether p is the zero Proposal, which serves as the ISR's
// nil value (aggregate(v, nil) = v).
func (p Proposal) IsNil() bool {
	return p.Priority == 0 && p.Proposer == 0 && p.Value == nil
}

// Less reports whether p orders strictly below q under the
// (Priority, Proposer) lexicographic order.
func (p Proposal) Less(q Proposal) bool {
	if p.Priority != q.Priority {
		return p.Priority < q.Priority
	}
	return p.Proposer < q.Proposer
}

// Equals reports whether p and q have identical (Priority, Proposer).
// Such proposals are the same proposer's proposal and carry the same value.
func (p Proposal) Equals(q Proposal) bool {
	return p.Priority == q.Priority && p.Proposer == q.Proposer
}

// better returns the maximum of a and b under Less. It is the ISR
// aggregate combinator of Algorithm 3 (integer max), generalized to
// Proposal values; the zero Proposal acts as the identity.
func better(a, b Proposal) Proposal {
	if a.Less(b) {
		return b
	}
	return a
}

// bestOf returns the maximum proposal in ps under Less, skipping nil
// (zero) proposals. It returns the zero Proposal if ps is empty or
// contains only nil proposals.
func bestOf(ps []Proposal) Proposal {
	var best Proposal
	for _, p := range ps {
		if p.IsNil() {
			continue
		}
		best = better(best, p)
	}
	return best
}
