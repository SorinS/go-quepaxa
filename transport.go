package quepaxa

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Transport abstracts the proposer-to-recorder RPC layer. All QuePaxa
// communication is RPC-style from proposers to recorders (§4.2.1);
// proposers never talk to each other and neither do recorders.
type Transport interface {
	// Record sends a record RPC to replica `to` and returns its reply.
	Record(ctx context.Context, to uint32, req RecordRequest) (RecordReply, error)
	// Decide notifies replica `to` of a decision (best-effort, may be async).
	Decide(to uint32, slot uint64, value []byte)
}

// MemNetwork is an in-memory Transport implementation connecting the
// recorders of a set of replicas. It supports injectable per-message
// delays and per-replica failures for tests; each message is delivered
// in its own goroutine, so delays naturally reorder messages.
type MemNetwork struct {
	mu    sync.Mutex
	nodes map[uint32]*memEndpoint
	delay func(from, to uint32) time.Duration
	down  map[uint32]bool
}

type memEndpoint struct {
	recorder *Recorder
	onDecide func(slot uint64, value []byte)
}

// NewMemNetwork creates an empty in-memory network.
func NewMemNetwork() *MemNetwork {
	return &MemNetwork{
		nodes: make(map[uint32]*memEndpoint),
		down:  make(map[uint32]bool),
	}
}

// Join registers replica id with its recorder and optional decide
// callback, and returns the Transport that replica uses to reach the
// other replicas. onDecide (may be nil) is invoked asynchronously when a
// Decide notification for this replica arrives.
func (n *MemNetwork) Join(id uint32, r *Recorder, onDecide func(slot uint64, value []byte)) Transport {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[id] = &memEndpoint{recorder: r, onDecide: onDecide}
	return &memTransport{net: n, from: id}
}

// SetDelay installs a per-message delay function. fn is called once per
// message leg (request and reply legs of a Record RPC are delayed
// independently) and may randomize internally; it must be safe for
// concurrent use. A nil fn removes all delays.
func (n *MemNetwork) SetDelay(fn func(from, to uint32) time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay = fn
}

// SetDown marks replica id as down (or back up). RPCs addressed to a
// down replica fail with an error; Decide notifications to it are dropped.
func (n *MemNetwork) SetDown(id uint32, down bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.down[id] = down
}

func (n *MemNetwork) delayFor(from, to uint32) time.Duration {
	n.mu.Lock()
	fn := n.delay
	n.mu.Unlock()
	if fn == nil {
		return 0
	}
	return fn(from, to)
}

func (n *MemNetwork) endpoint(id uint32) (ep *memEndpoint, down bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.nodes[id], n.down[id]
}

// memTransport is the per-replica handle returned by Join.
type memTransport struct {
	net  *MemNetwork
	from uint32
}

// Record implements Transport. The RPC runs in its own goroutine: the
// request is delivered to the target recorder after the injected request
// delay regardless of ctx (a message in flight cannot be recalled), while
// the caller stops waiting as soon as ctx is done.
func (t *memTransport) Record(ctx context.Context, to uint32, req RecordRequest) (RecordReply, error) {
	type outcome struct {
		reply RecordReply
		err   error
	}
	ch := make(chan outcome, 1)
	go func() {
		if d := t.net.delayFor(t.from, to); d > 0 {
			time.Sleep(d)
		}
		ep, down := t.net.endpoint(to)
		if ep == nil || down {
			ch <- outcome{err: fmt.Errorf("quepaxa: replica %d unreachable", to)}
			return
		}
		reply := ep.recorder.HandleRecord(req)
		if d := t.net.delayFor(to, t.from); d > 0 {
			time.Sleep(d)
		}
		ch <- outcome{reply: reply}
	}()
	select {
	case out := <-ch:
		return out.reply, out.err
	case <-ctx.Done():
		return RecordReply{}, ctx.Err()
	}
}

// Decide implements Transport. It is asynchronous and best-effort:
// notifications to down or unknown replicas are silently dropped.
func (t *memTransport) Decide(to uint32, slot uint64, value []byte) {
	go func() {
		if d := t.net.delayFor(t.from, to); d > 0 {
			time.Sleep(d)
		}
		ep, down := t.net.endpoint(to)
		if ep == nil || down {
			return
		}
		ep.recorder.HandleDecide(slot, value)
		if ep.onDecide != nil {
			ep.onDecide(slot, value)
		}
	}()
}
