package quepaxa

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

// errStepOverflow reports that a slot's logical step reached the maximum
// representable value without a decision. The paper's step counter is
// unbounded, but the wire format (RecordRequest.Step, ISR.S) is uint32;
// wrapping to 0 would livelock the proposer (recorders discard steps below
// their current one), so overflow fails explicitly instead. Reaching it
// requires ~2^32 proposer round trips within a single undecided slot.
var errStepOverflow = errors.New("quepaxa: step counter overflow (slot undecided after 2^32 steps)")

// Proposer implements the active proposer role of the concrete QuePaxa
// protocol, Algorithm 4 of the paper. A Proposer drives consensus for a
// slot by guiding the recorders' ISRs through logical time-steps; multiple
// concurrently-active proposers cooperate rather than conflict.
//
// A Proposer is safe to reuse across slots, but a single Proposer must not
// run overlapping Propose calls if Rand is non-nil (rand.Rand is not
// concurrency-safe).
type Proposer struct {
	ID        uint32
	Peers     []uint32 // all replica IDs, including self
	Transport Transport
	Rand      *rand.Rand // seeded per-proposer; nil => global math/rand/v2 source
}

// randPriority draws a uniform random priority in [1, H-1] (H is reserved
// for the round-1 leader).
func (p *Proposer) randPriority() uint64 {
	if p.Rand != nil {
		return 1 + p.Rand.Uint64N(H-1)
	}
	return 1 + rand.Uint64N(H-1)
}

// retryBackoff is the pause before re-sending a step whose quorum became
// unreachable (too many RPC errors in one round trip).
const retryBackoff = time.Millisecond

// Propose drives consensus for slot with preferred value v, following
// Algorithm 4 faithfully. isLeader marks this proposer as the agreed
// round-1 leader: the leader attaches the reserved maximum priority H to
// its round-1 phase-0 proposals, enabling the single-round-trip fast path
// (§4.2.5); everyone else (and everyone in rounds ≥ 2) uses independent
// random priorities per recorder. Propose returns the decided value,
// which may differ from v. It blocks until decision or ctx cancellation.
func (p *Proposer) Propose(ctx context.Context, slot uint64, v []byte, isLeader bool) ([]byte, error) {
	n := len(p.Peers)
	quorum := n/2 + 1

	s := uint32(4)                                          // round 1, phase 0
	prop := Proposal{Priority: H, Proposer: p.ID, Value: v} // proposal template

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Prepare one proposal per recorder. In phase 0 of every round —
		// except round 1 when this proposer is the leader — the proposer
		// chooses an independent random priority on behalf of each recorder.
		props := make([]Proposal, n)
		randomize := s%4 == 0 && (s > 4 || !isLeader)
		for k := range p.Peers {
			pj := prop
			if randomize {
				pj.Priority = p.randPriority()
			}
			props[k] = pj
		}

		// Send record(slot, s, pj) to every recorder j in parallel.
		type outcome struct {
			reply RecordReply
			err   error
		}
		// The step is passed by value: the main loop advances s after only
		// a quorum of replies, so straggler goroutines from this round trip
		// must not observe the mutation (data race and, worse, a stale
		// proposal stamped with the wrong protocol step).
		ch := make(chan outcome, n)
		for k, j := range p.Peers {
			go func(j uint32, step uint32, pj Proposal) {
				reply, err := p.Transport.Record(ctx, j, RecordRequest{
					Slot:     slot,
					Step:     step,
					Proposal: pj,
				})
				ch <- outcome{reply: reply, err: err}
			}(j, s, props[k])
		}

		// Await the first majority quorum of successful replies.
		replies := make([]RecordReply, 0, quorum)
		var decidedValue []byte
		decided := false
		for received := 0; received < n && len(replies) < quorum && !decided; received++ {
			select {
			case out := <-ch:
				if out.err != nil {
					continue // failed RPC: keep waiting for the rest
				}
				if out.reply.Decided {
					decided, decidedValue = true, out.reply.Value
					continue
				}
				replies = append(replies, out.reply)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if decided {
			// Fast-out: some recorder already knows the final decision.
			return decidedValue, nil
		}
		if len(replies) < quorum {
			// Quorum became impossible this round trip; retry the same step.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(retryBackoff):
			}
			continue
		}

		// Classify the quorum: all replies at our step, or someone ahead.
		// (Recorders guarantee s' >= s in replies to recorded requests, so
		// these two branches are exhaustive.)
		allCurrent := true
		ahead := replies[0]
		for _, r := range replies {
			if r.Step != s {
				allCurrent = false
			}
			if r.Step > ahead.Step {
				ahead = r
			}
		}

		if allCurrent {
			switch s % 4 {
			case 0: // phase 0: propose
				// Fast path: if every recorder in the quorum saw the
				// leader's H-priority proposal first, it can never be
				// superseded — decide immediately (§4.2.5). Requiring the
				// quorum's first proposals to be the *same* proposal (not
				// merely all priority H) guards against divergent decisions
				// if two proposers ever run as leader concurrently (a
				// misconfiguration); with a single leader per slot the two
				// conditions coincide.
				fast := replies[0].First.Priority == H
				for _, r := range replies[1:] {
					if !r.First.Equals(replies[0].First) {
						fast = false
						break
					}
				}
				if fast {
					value := replies[0].First.Value
					p.broadcastDecide(slot, value)
					return value, nil
				}
				prop = bestFirst(replies)
			case 1: // phase 1: spread E — no action required
			case 2: // phase 2: gather E, spread C
				// Decision test: our (universal) proposal equals the best
				// existent proposal, i.e. best of the prior-step aggregates.
				if prop.Equals(bestAgg(replies)) {
					p.broadcastDecide(slot, prop.Value)
					return prop.Value, nil
				}
			case 3: // phase 3: gather C
				// Adopt the best common proposal as next round's template.
				// If every a' in the quorum is nil (recorders skipped the
				// prior step), keep the current template.
				if b := bestAgg(replies); !b.IsNil() {
					prop = b
				}
			}
			if s == math.MaxUint32 {
				return nil, errStepOverflow
			}
			s++ // advance to next step
		} else if ahead.Step > s {
			// Catch-up: another proposer is ahead in logical time. Adopt
			// the highest step s' seen and its first-value f' as the new
			// proposal template.
			s = ahead.Step
			prop = ahead.First
		}
	}
}

// broadcastDecide notifies every replica of the decision (best-effort,
// asynchronous via the Transport).
func (p *Proposer) broadcastDecide(slot uint64, value []byte) {
	for _, j := range p.Peers {
		p.Transport.Decide(j, slot, value)
	}
}

// bestFirst returns the best (max) first-value proposal f' over a set of
// replies, skipping nil proposals.
func bestFirst(replies []RecordReply) Proposal {
	ps := make([]Proposal, len(replies))
	for i, r := range replies {
		ps[i] = r.First
	}
	return bestOf(ps)
}

// bestAgg returns the best (max) prior-step aggregate a' over a set of
// replies, skipping nil proposals.
func bestAgg(replies []RecordReply) Proposal {
	ps := make([]Proposal, len(replies))
	for i, r := range replies {
		ps[i] = r.Agg
	}
	return bestOf(ps)
}
