package quepaxa

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// Slots have independent ISRs: activity in one slot never leaks into another.
func TestRecorderPerSlotIsolation(t *testing.T) {
	r := NewRecorder()

	rep1 := r.HandleRecord(RecordRequest{Slot: 1, Step: 4, Proposal: prop(7, 1, "s1")})
	if rep1.Slot != 1 || rep1.Step != 4 || !rep1.First.Equals(prop(7, 1, "s1")) ||
		!rep1.Agg.IsNil() || rep1.Decided {
		t.Fatalf("slot 1 reply = %+v", rep1)
	}

	// A fresh slot starts at step 0 regardless of slot 1's progress.
	rep2 := r.HandleRecord(RecordRequest{Slot: 2, Step: 4, Proposal: prop(3, 2, "s2")})
	if rep2.Slot != 2 || rep2.Step != 4 || !rep2.First.Equals(prop(3, 2, "s2")) ||
		!rep2.Agg.IsNil() {
		t.Fatalf("slot 2 reply = %+v", rep2)
	}

	// Advancing slot 2 must not disturb slot 1's ISR.
	r.HandleRecord(RecordRequest{Slot: 2, Step: 5, Proposal: prop(4, 2, "s2b")})
	rep1b := r.HandleRecord(RecordRequest{Slot: 1, Step: 4, Proposal: prop(1, 3, "low")})
	if rep1b.Step != 4 || !rep1b.First.Equals(prop(7, 1, "s1")) {
		t.Errorf("slot 1 disturbed by slot 2 activity: %+v", rep1b)
	}

	// Deciding slot 1 must not decide slot 2.
	r.HandleDecide(1, []byte("d1"))
	if _, ok := r.Decision(2); ok {
		t.Error("slot 2 reported decided after deciding slot 1")
	}
	if v, ok := r.Decision(1); !ok || !bytes.Equal(v, []byte("d1")) {
		t.Errorf("Decision(1) = (%q, %v), want (d1, true)", v, ok)
	}
}

// After HandleDecide, HandleRecord short-circuits with the decision and
// stops mutating the ISR; HandleDecide itself is first-writer-wins.
func TestRecorderDecidedShortCircuit(t *testing.T) {
	r := NewRecorder()
	r.HandleRecord(RecordRequest{Slot: 3, Step: 4, Proposal: prop(5, 1, "v")})

	r.HandleDecide(3, []byte("final"))
	r.HandleDecide(3, []byte("final")) // idempotent no-op

	rep := r.HandleRecord(RecordRequest{Slot: 3, Step: 9, Proposal: prop(H, 2, "late")})
	if !rep.Decided || !bytes.Equal(rep.Value, []byte("final")) {
		t.Fatalf("reply after decide = %+v, want Decided=true Value=final", rep)
	}
	if rep.Slot != 3 {
		t.Errorf("reply Slot = %d, want 3", rep.Slot)
	}

	// The late record must not have advanced the ISR.
	rep2 := r.HandleRecord(RecordRequest{Slot: 3, Step: 4, Proposal: prop(1, 1, "x")})
	if !rep2.Decided || rep2.Step != 4 {
		t.Errorf("ISR advanced after decision: %+v", rep2)
	}

	// Deciding a slot never touched by HandleRecord also works.
	r.HandleDecide(8, []byte("fresh"))
	if v, ok := r.Decision(8); !ok || !bytes.Equal(v, []byte("fresh")) {
		t.Errorf("Decision(8) = (%q, %v), want (fresh, true)", v, ok)
	}
	if _, ok := r.Decision(99); ok {
		t.Error("Decision on unknown slot reported decided")
	}
}

// Hammer one Recorder from many goroutines across slots; run with -race.
// Checks monotone steps per slot and that decisions are stable: every
// goroutine attempts a DISTINCT decision value per slot, so first-writer-
// wins is actually exercised — the first decision observed for a slot is
// pinned and must never change afterwards (a last-writer-wins or torn
// HandleDecide would be caught).
func TestRecorderConcurrency(t *testing.T) {
	r := NewRecorder()
	const (
		slots      = 8
		goroutines = 16
		records    = 200
	)

	// pinned[slot] is the first decision value any goroutine observed via
	// Decision; once set it must never change.
	var pinMu sync.Mutex
	pinned := make([][]byte, slots)
	observe := func(slot uint64, v []byte) {
		pinMu.Lock()
		defer pinMu.Unlock()
		if pinned[slot] == nil {
			pinned[slot] = bytes.Clone(v)
			return
		}
		if !bytes.Equal(v, pinned[slot]) {
			t.Errorf("Decision(%d) changed: observed %q after %q", slot, v, pinned[slot])
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < records; i++ {
				slot := uint64((g + i) % slots)
				step := uint32(4 + i%10)
				rep := r.HandleRecord(RecordRequest{
					Slot:     slot,
					Step:     step,
					Proposal: prop(uint64(i)+1, uint32(g), fmt.Sprintf("g%d-%d", g, i)),
				})
				if !rep.Decided && rep.Step < step {
					t.Errorf("reply step %d < request step %d", rep.Step, step)
					return
				}
				if i%50 == 0 {
					// Distinct value per (goroutine, attempt): only one of
					// the racing writers may win, and its value must stick.
					r.HandleDecide(slot, []byte(fmt.Sprintf("decided-%d-g%d-i%d", slot, g, i)))
				}
				if v, ok := r.Decision(slot); ok {
					prefix := []byte(fmt.Sprintf("decided-%d-", slot))
					if !bytes.HasPrefix(v, prefix) {
						t.Errorf("Decision(%d) = %q, want prefix %q", slot, v, prefix)
						return
					}
					observe(slot, v)
				}
			}
		}(g)
	}
	wg.Wait()

	// Every slot must have ended up decided, still holding the first value
	// that was observed for it.
	for s := uint64(0); s < slots; s++ {
		v, ok := r.Decision(s)
		if !ok {
			t.Errorf("slot %d: not decided", s)
			continue
		}
		observe(s, v)
		if pinned[s] == nil || !bytes.Equal(v, pinned[s]) {
			t.Errorf("slot %d: Decision = %q, want pinned %q", s, v, pinned[s])
		}
	}
}
