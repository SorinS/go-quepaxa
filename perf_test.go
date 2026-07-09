package quepaxa

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Consensus-core benchmarks (Proposer/Recorder over a zero-delay MemNetwork).
// These measure implementation overhead per decided slot, not network cost:
// add SetDelay to emulate a network, or subtract known RTTs analytically
// (fast path = 1 round trip, leaderless ≈ 2 rounds of 4 steps each).
//
//	go test -bench . -benchtime 2s
// ---------------------------------------------------------------------------

// BenchmarkFastPath measures per-slot decide latency for a lone leader
// (the paper's single-round-trip fast path), across cluster sizes.
func BenchmarkFastPath(b *testing.B) {
	for _, n := range []int{3, 5, 7, 9} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			_, peers, transports := testCluster(n)
			pr := newTestProposer(0, peers, transports[0], 1)
			value := []byte("benchmark-value")
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := pr.Propose(ctx, uint64(i), value, true); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkLeaderless measures per-slot decide latency with a lone active
// proposer in leaderless mode (random priorities, no fast path): the
// asynchronous fallback's cost when uncontended.
func BenchmarkLeaderless(b *testing.B) {
	for _, n := range []int{3, 5, 7} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			_, peers, transports := testCluster(n)
			pr := newTestProposer(0, peers, transports[0], 1)
			value := []byte("benchmark-value")
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := pr.Propose(ctx, uint64(i), value, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkContended measures per-slot latency when every replica's
// proposer races on the same slot (hedging worst case: all activated).
func BenchmarkContended(b *testing.B) {
	for _, n := range []int{3, 5} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			_, peers, transports := testCluster(n)
			proposers := make([]*Proposer, n)
			for i := range proposers {
				proposers[i] = newTestProposer(uint32(i), peers, transports[uint32(i)], uint64(i)+1)
			}
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var wg sync.WaitGroup
				for j, pr := range proposers {
					wg.Add(1)
					go func(j int, pr *Proposer) {
						defer wg.Done()
						v := fmt.Appendf(nil, "value-%d", j)
						if _, err := pr.Propose(ctx, uint64(i), v, j == 0); err != nil && ctx.Err() == nil {
							b.Error(err)
						}
					}(j, pr)
				}
				wg.Wait()
			}
		})
	}
}

// BenchmarkSMRThroughput measures end-to-end committed commands per second
// through the Node layer (batching amortizes consensus cost, so this is
// far higher than 1/slot-latency). b.N commands are pre-submitted round-
// robin; the benchmark runs until node 0 has committed all of them.
func BenchmarkSMRThroughput(b *testing.B) {
	for _, n := range []int{3, 5} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			net := NewMemNetwork()
			peers := make([]uint32, n)
			for i := range peers {
				peers[i] = uint32(i)
			}
			nodes := make([]*Node, n)
			for i, id := range peers {
				nodes[i] = NewNode(Config{ID: id, Peers: peers, HedgeDelay: 10 * time.Millisecond}, net)
			}
			for i := 0; i < b.N; i++ {
				nodes[i%n].Submit(fmt.Appendf(nil, "cmd-%d", i))
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				committed := 0
				for e := range nodes[0].Committed() {
					committed += len(decodeBatch(e.Value))
					if committed >= b.N {
						return
					}
				}
			}()
			// Other nodes' channels must be drained so their run loops
			// never block on a full Committed buffer.
			for _, node := range nodes[1:] {
				go func(node *Node) {
					for range node.Committed() {
					}
				}(node)
			}

			b.ResetTimer()
			start := time.Now()
			for _, node := range nodes {
				node.Start()
			}
			<-done
			elapsed := time.Since(start)
			b.StopTimer()
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "cmds/s")
			for _, node := range nodes {
				node.Stop()
			}
		})
	}
}

// ---------------------------------------------------------------------------
// N-instance integration test with performance reporting.
//
//	go test -run TestClusterIntegration -v
//
// Starts N full nodes on an emulated network, drives client load against
// them, verifies safety (identical logs, exactly-once commands), and
// reports throughput and submit→commit latency percentiles.
// ---------------------------------------------------------------------------

type perfProfile struct {
	name      string
	replicas  int
	maxDelay  time.Duration // per-message emulated network delay in [0, maxDelay)
	hedge     time.Duration // δ
	perNode   int           // commands submitted per node
	submitGap time.Duration // pacing between a node's submissions
}

func TestClusterIntegration(t *testing.T) {
	profiles := []perfProfile{
		{name: "lan/n=3", replicas: 3, maxDelay: 500 * time.Microsecond, hedge: 10 * time.Millisecond, perNode: 100, submitGap: 500 * time.Microsecond},
		{name: "lan/n=5", replicas: 5, maxDelay: 500 * time.Microsecond, hedge: 10 * time.Millisecond, perNode: 60, submitGap: 500 * time.Microsecond},
		{name: "lan/n=7", replicas: 7, maxDelay: 500 * time.Microsecond, hedge: 10 * time.Millisecond, perNode: 40, submitGap: 500 * time.Microsecond},
		{name: "wan/n=5", replicas: 5, maxDelay: 15 * time.Millisecond, hedge: 100 * time.Millisecond, perNode: 15, submitGap: 5 * time.Millisecond},
	}
	for _, p := range profiles {
		t.Run(p.name, func(t *testing.T) {
			if testing.Short() && (p.replicas > 5 || p.maxDelay >= time.Millisecond) {
				t.Skip("skipping large/slow profile in -short mode")
			}
			runClusterIntegration(t, p)
		})
	}
}

func runClusterIntegration(t *testing.T, p perfProfile) {
	net := NewMemNetwork()
	randomDelay(net, uint64(p.replicas)*7919, p.maxDelay)

	peers := make([]uint32, p.replicas)
	for i := range peers {
		peers[i] = uint32(i)
	}
	nodes := make([]*Node, p.replicas)
	for i, id := range peers {
		nodes[i] = NewNode(Config{ID: id, Peers: peers, HedgeDelay: p.hedge}, net)
	}

	// Collectors: per node, keep the full log and stamp the arrival time of
	// each command first seen in that node's committed stream.
	total := p.replicas * p.perNode
	var mu sync.Mutex
	logs := make([][]Entry, p.replicas)
	commitAt := make([]map[string]time.Time, p.replicas)
	seen := make([]int, p.replicas) // distinct commands committed per node
	allDone := make(chan struct{})
	var collectors sync.WaitGroup
	for i := range nodes {
		commitAt[i] = make(map[string]time.Time, total)
		collectors.Add(1)
		go func(i int) {
			defer collectors.Done()
			for e := range nodes[i].Committed() {
				now := time.Now()
				mu.Lock()
				logs[i] = append(logs[i], e)
				for _, c := range decodeBatch(e.Value) {
					if _, dup := commitAt[i][string(c)]; !dup {
						commitAt[i][string(c)] = now
						seen[i]++
					}
				}
				done := true
				for j := range seen {
					if seen[j] < total {
						done = false
						break
					}
				}
				mu.Unlock()
				if done {
					select {
					case <-allDone:
					default:
						close(allDone)
					}
				}
			}
		}(i)
	}

	for _, node := range nodes {
		node.Start()
	}
	start := time.Now()

	// Client load: each node receives its own paced stream of unique commands.
	submitAt := make(map[string]time.Time, total)
	var subMu sync.Mutex
	var submitters sync.WaitGroup
	for i := range nodes {
		submitters.Add(1)
		go func(i int) {
			defer submitters.Done()
			for k := 0; k < p.perNode; k++ {
				cmd := fmt.Sprintf("n%d-cmd-%04d", i, k)
				subMu.Lock()
				submitAt[cmd] = time.Now()
				subMu.Unlock()
				nodes[i].Submit([]byte(cmd))
				time.Sleep(p.submitGap)
			}
		}(i)
	}
	submitters.Wait()

	select {
	case <-allDone:
	case <-time.After(60 * time.Second):
		mu.Lock()
		for i := range nodes {
			t.Logf("node %d: %d/%d commands, %d slots", i, seen[i], total, len(logs[i]))
		}
		mu.Unlock()
		t.Fatal("timed out waiting for all commands to commit on all nodes")
	}
	elapsed := time.Since(start)

	for _, node := range nodes {
		node.Stop()
	}
	collectors.Wait()

	// --- Safety checks ---
	mu.Lock()
	defer mu.Unlock()
	minLen := len(logs[0])
	for _, l := range logs[1:] {
		minLen = min(minLen, len(l))
	}
	if minLen == 0 {
		t.Fatal("a node committed no slots")
	}
	for k := range minLen {
		for i := 1; i < p.replicas; i++ {
			if logs[i][k].Slot != logs[0][k].Slot || string(logs[i][k].Value) != string(logs[0][k].Value) {
				t.Fatalf("logs diverge at index %d (slot %d): node 0 %q vs node %d %q",
					k, logs[0][k].Slot, logs[0][k].Value, i, logs[i][k].Value)
			}
		}
	}
	for i := range nodes {
		for k, e := range logs[i] {
			if e.Slot != uint64(k) {
				t.Fatalf("node %d: out-of-order slot %d at index %d", i, e.Slot, k)
			}
		}
		counts := make(map[string]int)
		for _, e := range logs[i][:minLen] {
			for _, c := range decodeBatch(e.Value) {
				counts[string(c)]++
			}
		}
		for cmd, c := range counts {
			if c != 1 {
				t.Fatalf("node %d: command %q committed %d times, want exactly 1", i, cmd, c)
			}
		}
	}

	// --- Performance report ---
	// Latency of a command = first commit on its submitting node − submit time.
	var lats []time.Duration
	for cmd, at := range submitAt {
		node := int(cmd[1] - '0') // "n<i>-..."
		if ct, ok := commitAt[node][cmd]; ok {
			lats = append(lats, ct.Sub(at))
		}
	}
	slices.Sort(lats)
	pct := func(q float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		i := min(int(q*float64(len(lats))), len(lats)-1)
		return lats[i]
	}
	t.Logf("%s: %d replicas, %d commands in %v", p.name, p.replicas, total, elapsed.Round(time.Millisecond))
	t.Logf("  throughput: %.0f cmds/s over %d slots (%.1f cmds/slot)",
		float64(total)/elapsed.Seconds(), minLen, float64(total)/float64(minLen))
	t.Logf("  commit latency: p50=%v p95=%v p99=%v max=%v",
		pct(0.50).Round(10*time.Microsecond), pct(0.95).Round(10*time.Microsecond),
		pct(0.99).Round(10*time.Microsecond), lats[len(lats)-1].Round(10*time.Microsecond))
}
