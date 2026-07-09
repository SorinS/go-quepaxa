package quepaxa

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

// collectLogs starts a goroutine per node draining its Committed channel
// into a shared slice. Returns a snapshot function and a wait function
// (call after stopping all nodes to join the collectors).
func collectLogs(nodes []*Node) (snapshot func(i int) []Entry, wait func()) {
	logs := make([][]Entry, len(nodes))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func(i int, node *Node) {
			defer wg.Done()
			for e := range node.Committed() {
				mu.Lock()
				logs[i] = append(logs[i], e)
				mu.Unlock()
			}
		}(i, node)
	}
	snapshot = func(i int) []Entry {
		mu.Lock()
		defer mu.Unlock()
		out := make([]Entry, len(logs[i]))
		copy(out, logs[i])
		return out
	}
	wait = wg.Wait
	return snapshot, wait
}

// logContainsAll reports whether the decoded batches of log cover every
// command in cmds.
func logContainsAll(log []Entry, cmds [][]byte) bool {
	for _, want := range cmds {
		if countInLog(log, want) == 0 {
			return false
		}
	}
	return true
}

func countInLog(log []Entry, cmd []byte) int {
	count := 0
	for _, e := range log {
		for _, c := range decodeBatch(e.Value) {
			if bytes.Equal(c, cmd) {
				count++
			}
		}
	}
	return count
}

// TestSMRLogConvergence: 3 nodes, distinct commands submitted to each,
// several slots decided under random network delays. All nodes must emit
// identical committed logs (over their common prefix) containing every
// submitted command exactly once; no-op slots are allowed.
func TestSMRLogConvergence(t *testing.T) {
	net := NewMemNetwork()
	randomDelay(net, 4242, 2*time.Millisecond)

	peers := []uint32{0, 1, 2}
	nodes := make([]*Node, len(peers))
	for i, id := range peers {
		nodes[i] = NewNode(Config{ID: id, Peers: peers, HedgeDelay: 20 * time.Millisecond}, net)
	}

	snapshot, wait := collectLogs(nodes)
	for _, node := range nodes {
		node.Start()
	}

	var allCmds [][]byte
	submit := func(i int, cmd string) {
		nodes[i].Submit([]byte(cmd))
		allCmds = append(allCmds, []byte(cmd))
	}
	submit(0, "n0-cmd-a")
	submit(0, "n0-cmd-b")
	submit(1, "n1-cmd-a")
	submit(2, "n2-cmd-a")
	// Stagger a late submission across slot boundaries.
	time.Sleep(10 * time.Millisecond)
	submit(2, "n2-cmd-b")

	// Wait until every node's log contains every submitted command.
	deadline := time.Now().Add(15 * time.Second)
	for {
		done := true
		for i := range nodes {
			if !logContainsAll(snapshot(i), allCmds) {
				done = false
				break
			}
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			for i := range nodes {
				t.Logf("node %d log: %d entries", i, len(snapshot(i)))
			}
			t.Fatal("timed out waiting for all commands to commit on all nodes")
		}
		time.Sleep(2 * time.Millisecond)
	}

	for _, node := range nodes {
		node.Stop()
	}
	wait()

	// Each node's log: in-order slots, every command exactly once.
	finals := make([][]Entry, len(nodes))
	for i := range nodes {
		finals[i] = snapshot(i)
		for k, e := range finals[i] {
			if e.Slot != uint64(k) {
				t.Fatalf("node %d: entry %d has slot %d, want %d", i, k, e.Slot, k)
			}
		}
		for _, cmd := range allCmds {
			if got := countInLog(finals[i], cmd); got != 1 {
				t.Fatalf("node %d: command %q committed %d times, want exactly 1", i, cmd, got)
			}
		}
	}

	// Identical logs over the common prefix (nodes stop at slightly
	// different slots; every emitted slot must match across nodes).
	minLen := len(finals[0])
	for _, l := range finals[1:] {
		if len(l) < minLen {
			minLen = len(l)
		}
	}
	if minLen == 0 {
		t.Fatal("no committed entries")
	}
	for k := 0; k < minLen; k++ {
		for i := 1; i < len(finals); i++ {
			if finals[i][k].Slot != finals[0][k].Slot || !bytes.Equal(finals[i][k].Value, finals[0][k].Value) {
				t.Fatalf("logs diverge at slot %d: node 0 has %q, node %d has %q",
					finals[0][k].Slot, finals[0][k].Value, i, finals[i][k].Value)
			}
		}
	}
}

// TestNodeStartStop: nodes with no submitted commands decide no-op slots
// and shut down cleanly (Committed closes after Stop).
func TestNodeStartStop(t *testing.T) {
	net := NewMemNetwork()
	peers := []uint32{0, 1, 2}
	nodes := make([]*Node, len(peers))
	for i, id := range peers {
		nodes[i] = NewNode(Config{ID: id, Peers: peers, HedgeDelay: 5 * time.Millisecond}, net)
	}
	snapshot, wait := collectLogs(nodes)
	for _, node := range nodes {
		node.Start()
	}
	time.Sleep(50 * time.Millisecond)
	for _, node := range nodes {
		node.Stop()
	}
	wait()
	for i := range nodes {
		log := snapshot(i)
		if len(log) == 0 {
			t.Fatalf("node %d committed no slots", i)
		}
		for k, e := range log {
			if e.Slot != uint64(k) {
				t.Fatalf("node %d: out-of-order slot %d at index %d", i, e.Slot, k)
			}
		}
	}
}

// TestBatchRoundTrip exercises the length-prefix batch encoding used for
// node proposal values.
func TestBatchRoundTrip(t *testing.T) {
	if encodeBatch(nil) != nil {
		t.Fatal("empty batch must encode as nil (no-op)")
	}
	if got := decodeBatch(nil); len(got) != 0 {
		t.Fatalf("decodeBatch(nil) = %v, want empty", got)
	}
	cmds := [][]byte{[]byte("a"), {}, []byte("longer command payload"), []byte{0, 1, 2}}
	got := decodeBatch(encodeBatch(cmds))
	if len(got) != len(cmds) {
		t.Fatalf("round trip returned %d commands, want %d", len(got), len(cmds))
	}
	for i := range cmds {
		if !bytes.Equal(got[i], cmds[i]) {
			t.Fatalf("command %d: got %q, want %q", i, got[i], cmds[i])
		}
	}
}
