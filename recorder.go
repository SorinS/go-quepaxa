package quepaxa

import (
	"bytes"
	"sync"
)

// RecordRequest is a proposer-to-recorder record RPC for one slot's ISR
// (Algorithm 3 invocation record(s, v)).
type RecordRequest struct {
	Slot     uint64
	Step     uint32
	Proposal Proposal
}

// RecordReply carries the ISR summary (s', f', a') for the slot, or a
// fast-out decision if the slot has already been decided.
type RecordReply struct {
	Slot    uint64
	Step    uint32   // s': recorder's current step for the slot
	First   Proposal // f': first proposal of current step
	Agg     Proposal // a': aggregate (max) of prior step
	Decided bool     // fast-out: slot already decided
	Value   []byte   // decided value if Decided
}

// slotState is a Recorder's per-slot state: one ISR plus an optional
// final decision.
type slotState struct {
	isr     ISR
	decided bool
	value   []byte
}

// Recorder is a replica's passive role: a set of per-slot interval summary
// registers (Algorithm 3) plus recorded decisions. All methods are safe
// for concurrent use.
type Recorder struct {
	mu    sync.Mutex
	slots map[uint64]*slotState
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder {
	return &Recorder{slots: make(map[uint64]*slotState)}
}

// slot returns the state for a slot, creating it if needed.
// The caller must hold r.mu.
func (r *Recorder) slot(slot uint64) *slotState {
	st, ok := r.slots[slot]
	if !ok {
		st = &slotState{}
		r.slots[slot] = st
	}
	return st
}

// HandleRecord applies a record RPC to the slot's ISR and returns its
// summary. If the slot is already decided it short-circuits with
// Decided=true instead (safe: the decision is final).
func (r *Recorder) HandleRecord(req RecordRequest) RecordReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.slot(req.Slot)
	if st.decided {
		return RecordReply{
			Slot:    req.Slot,
			Step:    st.isr.S,
			Decided: true,
			Value:   st.value,
		}
	}
	s, f, a := st.isr.Record(req.Step, req.Proposal)
	return RecordReply{Slot: req.Slot, Step: s, First: f, Agg: a}
}

// HandleDecide records a final decision for the slot. It is idempotent:
// the first writer wins and later calls are no-ops (by agreement they can
// only carry the same value). The value is stored as a private copy so
// later caller-side mutation of the slice cannot corrupt the recorded
// decision.
func (r *Recorder) HandleDecide(slot uint64, value []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.slot(slot)
	if st.decided {
		return
	}
	st.decided = true
	st.value = bytes.Clone(value)
}

// Decision returns the decided value for the slot, if any.
func (r *Recorder) Decision(slot uint64) ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.slots[slot]
	if !ok || !st.decided {
		return nil, false
	}
	return st.value, true
}
