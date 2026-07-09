package quepaxa

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"sync"
	"time"
)

// Config configures a Node (one replica of the replicated state machine).
type Config struct {
	ID         uint32
	Peers      []uint32      // all replica IDs, including ID; same order on all nodes
	HedgeDelay time.Duration // δ; base hedging delay for delayed proposer activation
}

// Entry is one committed log entry: the value decided for a slot. The
// value is a (possibly empty, i.e. no-op) length-prefix-encoded batch of
// submitted commands.
type Entry struct {
	Slot  uint64
	Value []byte
}

// Node is a minimal SMR layer over QuePaxa consensus. Each node runs a
// recorder plus a proposer and decides slots sequentially. For slot k the
// leader is Peers[k % n] — a simple rotating stand-in for the paper's
// epoch/multi-armed-bandit leader tuning (§5.3), sufficient for testing.
//
// Hedging (delayed proposer activation, §5.2): the proposer at ring
// distance d after the slot's leader waits d×δ after the slot opens and
// proposes only if the slot is not yet decided locally; the leader waits 0.
type Node struct {
	cfg       Config
	recorder  *Recorder
	proposer  *Proposer
	transport Transport

	mu      sync.Mutex
	queue   [][]byte          // pending commands, FIFO
	decided map[uint64][]byte // locally-known decisions per slot
	signals map[uint64]chan struct{}
	started bool

	committed chan Entry
	stopc     chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
}

// NewNode creates a node, joins it to net (wiring its recorder and decide
// callback), and sets up its proposer. Call Start to begin deciding slots.
//
// NewNode panics if cfg.ID is not contained in cfg.Peers: silently
// accepting such a configuration would make this node mistake itself for
// Peers[0] in the leader rotation and act as a second leader for
// Peers[0]'s slots, breaking the single-leader-per-slot contract.
func NewNode(cfg Config, net *MemNetwork) *Node {
	valid := false
	for _, id := range cfg.Peers {
		if id == cfg.ID {
			valid = true
			break
		}
	}
	if !valid {
		panic("quepaxa: Config.ID must be one of Config.Peers")
	}
	n := &Node{
		cfg:       cfg,
		recorder:  NewRecorder(),
		decided:   make(map[uint64][]byte),
		signals:   make(map[uint64]chan struct{}),
		committed: make(chan Entry, 1024),
		stopc:     make(chan struct{}),
	}
	n.transport = net.Join(cfg.ID, n.recorder, n.onDecide)
	n.proposer = &Proposer{
		ID:        cfg.ID,
		Peers:     cfg.Peers,
		Transport: n.transport,
		Rand:      rand.New(rand.NewPCG(uint64(cfg.ID)+1, uint64(time.Now().UnixNano()))),
	}
	return n
}

// Start launches the node's slot-driving loop. It is idempotent, and a
// no-op after Stop.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started {
		return
	}
	n.started = true
	// wg.Add must happen under n.mu, before Stop can observe started ==
	// true: Stop only calls wg.Wait after that observation, keeping the
	// Add ordered before the Wait as the WaitGroup contract requires.
	n.wg.Add(1)
	go n.run()
}

// Stop shuts the node down and waits for its loop to exit. The Committed
// channel is closed once Stop returns, whether or not the node was ever
// started.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopc) })
	n.mu.Lock()
	if !n.started {
		// The run loop was never launched (and, with started set, never
		// will be), so take over its duty of closing the channel: the
		// documented contract is that Committed is closed after Stop.
		n.started = true
		close(n.committed)
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	n.wg.Wait()
}

// Submit enqueues a command for inclusion in a future slot's batch.
func (n *Node) Submit(cmd []byte) {
	c := bytes.Clone(cmd)
	n.mu.Lock()
	n.queue = append(n.queue, c)
	n.mu.Unlock()
}

// Committed returns the channel of committed log entries. Every node
// emits every slot exactly once, in slot order; the channel is closed
// after Stop.
func (n *Node) Committed() <-chan Entry {
	return n.committed
}

// onDecide records a decision learned via the transport (or locally) and
// wakes any waiter for that slot. First writer wins; by agreement, later
// calls can only carry the same value.
func (n *Node) onDecide(slot uint64, value []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.decided[slot]; ok {
		return
	}
	n.decided[slot] = value
	if ch, ok := n.signals[slot]; ok {
		close(ch)
		delete(n.signals, slot)
	}
}

// decideSignal returns a channel closed when slot decides, or the value
// directly if it already has.
func (n *Node) decideSignal(slot uint64) (sig <-chan struct{}, value []byte, done bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if v, ok := n.decided[slot]; ok {
		return nil, v, true
	}
	ch, ok := n.signals[slot]
	if !ok {
		ch = make(chan struct{})
		n.signals[slot] = ch
	}
	return ch, nil, false
}

func (n *Node) getDecided(slot uint64) ([]byte, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	v, ok := n.decided[slot]
	return v, ok
}

// pendingValue snapshots the queue as this node's proposal value: the
// whole pending batch, length-prefix encoded. An empty queue yields an
// empty (no-op) value.
func (n *Node) pendingValue() []byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	return encodeBatch(n.queue)
}

// removeCommitted drops from the queue any command contained in the
// decided value; commands not chosen stay queued for the next slot.
func (n *Node) removeCommitted(value []byte) {
	cmds := decodeBatch(value)
	if len(cmds) == 0 {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	remain := n.queue[:0]
	for _, q := range n.queue {
		committed := false
		for _, c := range cmds {
			if bytes.Equal(q, c) {
				committed = true
				break
			}
		}
		if !committed {
			remain = append(remain, q)
		}
	}
	n.queue = remain
}

// run decides slots sequentially and emits each decided slot exactly once,
// in order, on the Committed channel.
func (n *Node) run() {
	defer n.wg.Done()
	defer close(n.committed)
	for slot := uint64(0); ; slot++ {
		value, ok := n.runSlot(slot)
		if !ok {
			return // stopping
		}
		n.removeCommitted(value)
		// The entry carries a private copy of the decided value: the
		// consumer may mutate or recycle Entry.Value freely without
		// corrupting protocol state (the decided value's backing array is
		// shared across recorders, the decided map, and in-flight replies).
		select {
		case n.committed <- Entry{Slot: slot, Value: bytes.Clone(value)}:
		case <-n.stopc:
			return
		}
	}
}

// runSlot blocks until slot is decided (or the node stops) and returns
// the decided value. It applies the hedging schedule before activating
// this node's proposer.
func (n *Node) runSlot(slot uint64) ([]byte, bool) {
	sig, v, done := n.decideSignal(slot)
	if done {
		return v, true
	}

	nrep := len(n.cfg.Peers)
	leaderIdx := int(slot % uint64(nrep))
	selfIdx := 0
	for k, id := range n.cfg.Peers {
		if id == n.cfg.ID {
			selfIdx = k
			break
		}
	}
	dist := (selfIdx - leaderIdx + nrep) % nrep

	// Delayed activation: wait dist×δ, unless the slot decides first.
	if wait := time.Duration(dist) * n.cfg.HedgeDelay; wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-sig:
			timer.Stop()
			v, _ := n.getDecided(slot)
			return v, true
		case <-n.stopc:
			timer.Stop()
			return nil, false
		case <-timer.C:
		}
		if v, ok := n.getDecided(slot); ok {
			return v, true
		}
	}

	// Activate our proposer; cancel it as soon as the slot decides
	// elsewhere (Decide notification) or the node stops.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-sig:
		case <-n.stopc:
		case <-ctx.Done():
		}
		cancel()
	}()

	value, err := n.proposer.Propose(ctx, slot, n.pendingValue(), selfIdx == leaderIdx)
	if err == nil {
		n.onDecide(slot, value) // record locally; the Decide broadcast is async
		return value, true
	}

	// Propose was cancelled: either the slot decided via notification, or
	// we are stopping.
	if v, ok := n.getDecided(slot); ok {
		return v, true
	}
	select {
	case <-n.stopc:
		return nil, false
	case <-sig:
		v, _ := n.getDecided(slot)
		return v, true
	}
}

// encodeBatch encodes commands as a concatenation of uvarint-length-
// prefixed byte strings. An empty batch encodes as nil (a no-op value).
func encodeBatch(cmds [][]byte) []byte {
	if len(cmds) == 0 {
		return nil
	}
	var buf []byte
	for _, c := range cmds {
		buf = binary.AppendUvarint(buf, uint64(len(c)))
		buf = append(buf, c...)
	}
	return buf
}

// decodeBatch decodes a value produced by encodeBatch. Decoded command
// slices alias b. Trailing malformed data is ignored.
func decodeBatch(b []byte) [][]byte {
	var cmds [][]byte
	for len(b) > 0 {
		l, k := binary.Uvarint(b)
		if k <= 0 || l > uint64(len(b)-k) {
			return cmds
		}
		cmds = append(cmds, b[k:k+int(l)])
		b = b[k+int(l):]
	}
	return cmds
}
