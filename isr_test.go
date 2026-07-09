package quepaxa

import (
	"testing"
)

func prop(prio uint64, id uint32, val string) Proposal {
	return Proposal{Priority: prio, Proposer: id, Value: []byte(val)}
}

// --- Proposal helpers -------------------------------------------------

func TestProposalIsNil(t *testing.T) {
	if !(Proposal{}).IsNil() {
		t.Error("zero Proposal should be nil")
	}
	cases := []Proposal{
		{Priority: 1},
		{Proposer: 1},
		{Value: []byte{}}, // non-nil empty slice is not the nil proposal
		prop(3, 2, "x"),
	}
	for _, p := range cases {
		if p.IsNil() {
			t.Errorf("%+v should not be nil", p)
		}
	}
}

func TestProposalLessAndEquals(t *testing.T) {
	a := prop(1, 2, "a")
	b := prop(2, 1, "b")
	c := prop(2, 3, "c")
	c2 := prop(2, 3, "c")

	if !a.Less(b) || b.Less(a) {
		t.Error("priority must dominate ordering")
	}
	if !b.Less(c) || c.Less(b) {
		t.Error("proposer must break priority ties")
	}
	if c.Less(c2) || c2.Less(c) {
		t.Error("equal (Priority, Proposer) must not be Less either way")
	}
	if !c.Equals(c2) || c.Equals(b) || a.Equals(b) {
		t.Error("Equals must compare (Priority, Proposer) only")
	}
}

func TestBetter(t *testing.T) {
	lo, hi := prop(1, 1, "lo"), prop(2, 1, "hi")
	if got := better(lo, hi); !got.Equals(hi) {
		t.Errorf("better(lo, hi) = %+v, want hi", got)
	}
	if got := better(hi, lo); !got.Equals(hi) {
		t.Errorf("better(hi, lo) = %+v, want hi", got)
	}
	// Zero proposal is the identity.
	if got := better(Proposal{}, lo); !got.Equals(lo) {
		t.Errorf("better(nil, lo) = %+v, want lo", got)
	}
	if got := better(lo, Proposal{}); !got.Equals(lo) {
		t.Errorf("better(lo, nil) = %+v, want lo", got)
	}
}

func TestBestOf(t *testing.T) {
	if got := bestOf(nil); !got.IsNil() {
		t.Errorf("bestOf(nil slice) = %+v, want nil proposal", got)
	}
	if got := bestOf([]Proposal{{}, {}}); !got.IsNil() {
		t.Errorf("bestOf(all nil) = %+v, want nil proposal", got)
	}
	ps := []Proposal{prop(3, 1, "a"), {}, prop(7, 2, "b"), prop(7, 1, "c")}
	if got := bestOf(ps); !got.Equals(prop(7, 2, "b")) {
		t.Errorf("bestOf = %+v, want {7,2}", got)
	}
}

// --- ISR (Algorithm 3) ------------------------------------------------

func TestISRZeroValue(t *testing.T) {
	var r ISR
	if r.S != 0 || !r.Fc.IsNil() || !r.Ac.IsNil() || !r.Ap.IsNil() {
		t.Fatalf("zero ISR must start at step 0 with nil registers: %+v", r)
	}
}

// Recording several values at the same step aggregates them with max,
// while Fc stays the first value of the step.
func TestISRSameStepAggregation(t *testing.T) {
	var r ISR
	first := prop(5, 1, "first")

	s, f, a := r.Record(4, first)
	if s != 4 || !f.Equals(first) || !a.IsNil() {
		t.Fatalf("Record(4, first) = (%d, %+v, %+v), want (4, first, nil)", s, f, a)
	}

	s, f, a = r.Record(4, prop(9, 2, "big"))
	if s != 4 || !f.Equals(first) || !a.IsNil() {
		t.Fatalf("second Record(4) = (%d, %+v, %+v), want Fc unchanged, Ap nil", s, f, a)
	}
	if !r.Ac.Equals(prop(9, 2, "big")) {
		t.Errorf("Ac = %+v, want max {9,2}", r.Ac)
	}

	// A smaller value must not lower the aggregate.
	r.Record(4, prop(1, 3, "small"))
	if !r.Ac.Equals(prop(9, 2, "big")) {
		t.Errorf("Ac lowered by smaller value: %+v", r.Ac)
	}
	if !r.Fc.Equals(first) {
		t.Errorf("Fc changed within a step: %+v", r.Fc)
	}
}

// Advancing exactly one step carries the current aggregate into Ap.
func TestISRAdvanceByOneCarriesAcToAp(t *testing.T) {
	var r ISR
	r.Record(4, prop(3, 1, "a"))
	r.Record(4, prop(8, 2, "b")) // Ac at step 4 is {8,2}

	next := prop(5, 3, "c")
	s, f, a := r.Record(5, next)
	if s != 5 {
		t.Fatalf("S = %d, want 5", s)
	}
	if !f.Equals(next) {
		t.Errorf("Fc = %+v, want first value of new step", f)
	}
	if !a.Equals(prop(8, 2, "b")) {
		t.Errorf("Ap = %+v, want prior step's aggregate {8,2}", a)
	}
	if !r.Ac.Equals(next) {
		t.Errorf("Ac = %+v, want reset to new step's value", r.Ac)
	}
}

// Skipping one or more steps clears Ap to nil (nothing was seen at S-1).
func TestISRSkipClearsAp(t *testing.T) {
	var r ISR
	r.Record(4, prop(8, 2, "b"))

	v := prop(2, 1, "v")
	s, f, a := r.Record(7, v) // skips steps 5 and 6
	if s != 7 || !f.Equals(v) {
		t.Fatalf("Record(7) = (%d, %+v, ...), want (7, v)", s, f)
	}
	if !a.IsNil() {
		t.Errorf("Ap = %+v, want nil after skipping steps", a)
	}
}

// Values for steps below S are obsolete: state and return are those of S.
func TestISRStaleDiscard(t *testing.T) {
	var r ISR
	cur := prop(4, 1, "cur")
	r.Record(6, cur)
	before := r

	s, f, a := r.Record(5, prop(H, 9, "stale"))
	if s != 6 || !f.Equals(cur) || !a.IsNil() {
		t.Errorf("stale Record = (%d, %+v, %+v), want current summary (6, cur, nil)", s, f, a)
	}
	if r.S != before.S || !r.Fc.Equals(before.Fc) ||
		!r.Ac.Equals(before.Ac) || !r.Ap.Equals(before.Ap) {
		t.Errorf("stale record mutated ISR: %+v -> %+v", before, r)
	}
}

// End-to-end return-value check across a step sequence, including that the
// first record of a fresh ISR at step 0 aggregates into the zero state.
func TestISRReturnValues(t *testing.T) {
	var r ISR

	// Step 0 is the initial step: recording at s=0 aggregates.
	s, f, a := r.Record(0, prop(2, 1, "z"))
	if s != 0 || !f.IsNil() || !a.IsNil() {
		t.Fatalf("Record(0) on fresh ISR = (%d, %+v, %+v); Fc keeps its initial nil", s, f, a)
	}
	if !r.Ac.Equals(prop(2, 1, "z")) {
		t.Fatalf("Ac = %+v, want {2,1}", r.Ac)
	}

	// Advance 0 -> 1: Ap becomes step 0's aggregate.
	one := prop(6, 2, "one")
	s, f, a = r.Record(1, one)
	if s != 1 || !f.Equals(one) || !a.Equals(prop(2, 1, "z")) {
		t.Fatalf("Record(1) = (%d, %+v, %+v), want (1, one, {2,1})", s, f, a)
	}

	// Aggregate at step 1, then advance to 2 and see it in Ap.
	r.Record(1, prop(9, 3, "one-max"))
	s, f, a = r.Record(2, prop(1, 4, "two"))
	if s != 2 || !f.Equals(prop(1, 4, "two")) || !a.Equals(prop(9, 3, "one-max")) {
		t.Fatalf("Record(2) = (%d, %+v, %+v), want (2, two, {9,3})", s, f, a)
	}
}
