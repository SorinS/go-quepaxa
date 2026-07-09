package quepaxa

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// testCluster joins n replicas (IDs 0..n-1) to a fresh MemNetwork and
// returns the network, the peer list, and each replica's Transport.
func testCluster(n int) (*MemNetwork, []uint32, map[uint32]Transport) {
	net := NewMemNetwork()
	peers := make([]uint32, n)
	transports := make(map[uint32]Transport, n)
	for i := 0; i < n; i++ {
		id := uint32(i)
		peers[i] = id
		transports[id] = net.Join(id, NewRecorder(), nil)
	}
	return net, peers, transports
}

// randomDelay installs a thread-safe random per-message delay in [0, max).
func randomDelay(net *MemNetwork, seed uint64, max time.Duration) {
	rng := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	var mu sync.Mutex
	net.SetDelay(func(from, to uint32) time.Duration {
		mu.Lock()
		defer mu.Unlock()
		return time.Duration(rng.Int64N(int64(max)))
	})
}

func newTestProposer(id uint32, peers []uint32, tr Transport, seed uint64) *Proposer {
	return &Proposer{
		ID:        id,
		Peers:     peers,
		Transport: tr,
		Rand:      rand.New(rand.NewPCG(seed, uint64(id)+1)),
	}
}

// runConcurrent runs one Propose call per entry of values (proposer i
// proposes values[i]; proposer 0 is the leader iff withLeader) and checks
// agreement (all results equal) and validity (result is a proposed value).
// ids selects which proposers are active. Returns the decided value.
func runConcurrent(t *testing.T, peers []uint32, transports map[uint32]Transport,
	ids []uint32, values map[uint32]string, withLeader bool, seed uint64) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	results := make(map[uint32]string, len(ids))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, id := range ids {
		pr := newTestProposer(id, peers, transports[id], seed*1000+uint64(id))
		wg.Add(1)
		go func(id uint32, pr *Proposer) {
			defer wg.Done()
			got, err := pr.Propose(ctx, 0, []byte(values[id]), withLeader && id == ids[0])
			if err != nil {
				t.Errorf("proposer %d: Propose failed: %v", id, err)
				return
			}
			mu.Lock()
			results[id] = string(got)
			mu.Unlock()
		}(id, pr)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}

	decided := results[ids[0]]
	for _, id := range ids {
		if results[id] != decided {
			t.Fatalf("agreement violated: proposer %d got %q, proposer %d got %q",
				ids[0], decided, id, results[id])
		}
	}
	valid := false
	for _, v := range values {
		if decided == v {
			valid = true
			break
		}
	}
	if !valid {
		t.Fatalf("validity violated: decided %q not among proposed values %v", decided, values)
	}
	return decided
}

// TestFastPathSingleLeader: n=3, only the leader proposes, no delays.
// The leader's H-priority proposal must decide (fast path, round 1) with
// the leader's own value.
func TestFastPathSingleLeader(t *testing.T) {
	_, peers, transports := testCluster(3)
	pr := newTestProposer(0, peers, transports[0], 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := pr.Propose(ctx, 7, []byte("leader-value"), true)
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}
	if string(got) != "leader-value" {
		t.Fatalf("fast path decided %q, want %q", got, "leader-value")
	}
}

// TestAgreementValidityWithRandomDelays: n=5, all five propose
// concurrently (proposer 0 is leader) under random per-message delays of
// 0–5ms, repeated over 50 seeds. All Propose calls must return the same
// value, and it must be one of the proposed values.
func TestAgreementValidityWithRandomDelays(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		net, peers, transports := testCluster(5)
		randomDelay(net, uint64(iter)+1, 5*time.Millisecond)

		values := make(map[uint32]string, 5)
		for _, id := range peers {
			values[id] = fmt.Sprintf("iter%d-val%d", iter, id)
		}
		runConcurrent(t, peers, transports, peers, values, true, uint64(iter)+1)
	}
}

// TestLeaderlessAgreement: n=5, all proposers leaderless (all priorities
// random). Agreement and validity must still hold; decision takes an
// expected O(1) number of randomized rounds.
func TestLeaderlessAgreement(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		net, peers, transports := testCluster(5)
		randomDelay(net, 100+uint64(iter), 5*time.Millisecond)

		values := make(map[uint32]string, 5)
		for _, id := range peers {
			values[id] = fmt.Sprintf("ldrless%d-val%d", iter, id)
		}
		runConcurrent(t, peers, transports, peers, values, false, 100+uint64(iter))
	}
}

// TestMinorityRecorderFailure: n=5 with 2 recorders down. The remaining
// three proposers must still reach a decision (quorum of 3 available).
func TestMinorityRecorderFailure(t *testing.T) {
	net, peers, transports := testCluster(5)
	randomDelay(net, 999, 2*time.Millisecond)
	net.SetDown(3, true)
	net.SetDown(4, true)

	active := []uint32{0, 1, 2}
	values := map[uint32]string{0: "surv-0", 1: "surv-1", 2: "surv-2"}
	runConcurrent(t, peers, transports, active, values, true, 999)
}

// TestCatchUpLaggard: a laggard proposer joining after the slot has been
// driven ahead must catch up and return the already-agreed value.
func TestCatchUpLaggard(t *testing.T) {
	_, peers, transports := testCluster(3)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	first := newTestProposer(0, peers, transports[0], 5)
	want, err := first.Propose(ctx, 0, []byte("early"), true)
	if err != nil {
		t.Fatalf("leader Propose failed: %v", err)
	}

	// The laggard starts at step 4 against recorders that are ahead (or
	// already know the decision via the leader's Decide broadcast).
	laggard := newTestProposer(1, peers, transports[1], 6)
	got, err := laggard.Propose(ctx, 0, []byte("late"), false)
	if err != nil {
		t.Fatalf("laggard Propose failed: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("laggard decided %q, want %q", got, want)
	}
}
