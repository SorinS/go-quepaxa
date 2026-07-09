# go-quepaxa

A Go implementation of **QuePaxa**, the randomized consensus protocol from
[*QuePaxa: Escaping the tyranny of timeouts in consensus*](https://bford.info/pub/os/quepaxa/quepaxa.pdf)
(Tennage et al., SOSP 2023). A copy of the paper is in [`docs/`](docs/quepaxa.pdf).

QuePaxa combines a Paxos-like leader fast path (one round trip in the common
case) with a fully asynchronous randomized fallback: rounds never abort each
other, so there are no view changes and no liveness-critical timeouts. Instead
of timeouts, backup proposers activate on a *hedging schedule* — non-interfering
redundant effort that is safe even when triggered early.

## How it maps to the paper

Each replica plays two roles, communicating only proposer → recorder (RPC):

| File | Paper artifact |
|---|---|
| `proposal.go` | Prioritized proposals ⟨priority, proposer, value⟩; `H` is the reserved leader priority |
| `isr.go` | **Algorithm 3** — constant-space interval summary register (ISR), generalized to `Proposal` values |
| `recorder.go` | §4.2.1 passive recorder role: one ISR per slot, plus a decided-value fast-out |
| `proposer.go` | **Algorithm 4** — the four-phase proposer: propose / spread E / gather E + spread C / gather C, with the round-1 leader fast path and proposer catch-up |
| `node.go` | §5 SMR layer: rotating per-slot leader, hedged delayed activation of backup proposers, command batching, committed log |
| `transport.go` | `Transport` interface + `MemNetwork`, an in-memory network with injectable per-message delays and crashed replicas |

Consensus per slot runs in rounds of four logical clock steps starting at
`s = 4`. In round 1 the designated leader proposes with priority `H` and
decides after a single round trip if its proposal reached a majority of
recorders first; every other round is leaderless, with each proposer choosing
an independent random priority in `[1, H-1]` *per recorder*. A proposer decides
when its working proposal equals the best majority prior-step aggregate
(the `best(E) = best(U)` test of Algorithm 1), which terminates with
probability ≥ 1/2 per round regardless of network scheduling.

Simplifications vs. the paper's full system: the leader rotates round-robin per
slot rather than being tuned by the multi-armed-bandit epoch mechanism (§5.3),
the transport is in-memory rather than TCP/gRPC, and reconfiguration and batch-ID
dissemination (§6.1) are not implemented.

## Usage

```go
net := quepaxa.NewMemNetwork()

peers := []uint32{0, 1, 2}
var nodes []*quepaxa.Node
for _, id := range peers {
    n := quepaxa.NewNode(quepaxa.Config{
        ID:         id,
        Peers:      peers,
        HedgeDelay: 10 * time.Millisecond, // δ: backup proposer activation delay
    }, net)
    n.Start()
    nodes = append(nodes, n)
}

nodes[0].Submit([]byte("set x=1"))

entry := <-nodes[2].Committed() // every node emits the identical log, in slot order
_ = entry.Slot                  // decided slot number
_ = entry.Value                 // decided batch (decode with the node layer's framing)
```

The `Proposer`/`Recorder` layer can also be used directly for single-shot
consensus on one slot — see `proposer_test.go`.

## Tests

```sh
go test -race ./...
```

The suite covers the ISR state machine against Algorithm 3, recorder slot
isolation and decision stability under concurrency, the leader fast path,
agreement + validity across 100 randomized-delay cluster runs (leader-based and
leaderless), progress with a minority of recorders crashed, proposer catch-up,
and multi-node SMR log convergence. Standard library only; requires Go ≥ 1.22.

## Performance

Two levels of measurement (see `perf_test.go`; `make benchmark`, `make test-integration`):

- **Consensus-core benchmarks** run the `Proposer`/`Recorder` layer over a
  zero-delay in-memory network, isolating implementation overhead per decided
  slot: the leader fast path, the uncontended leaderless fallback, and the
  worst case with every proposer racing on one slot.
- **`TestClusterIntegration`** starts N full nodes (N = 3/5/7) on an emulated
  network (LAN ≈ 0–500µs and WAN ≈ 0–15ms per-message delay), drives paced
  client load at each node, verifies safety (identical logs, exactly-once
  commands), and reports throughput plus submit→commit latency percentiles.

Reference numbers on an Apple M2 (in-memory transport, so protocol cost only):

| Metric | Result |
|---|---|
| Fast path, n=3 / n=9 | ~5.1µs / ~13.6µs per slot |
| Leaderless uncontended, n=5 | ~19µs per slot |
| All-proposers contended, n=5 | ~55µs per slot |
| SMR throughput, n=3 | ~12k cmds/s (batched) |
| LAN profile n=5, end-to-end | ~8.7k cmds/s, p50 latency 2.6ms |
| WAN profile n=5, end-to-end | p50 latency ~89ms (≈ 3 emulated RTTs) |

Emulated delays measure protocol round-trip structure, not real network
stacks — for wire-level numbers a TCP/gRPC `Transport` implementation would
be needed (the paper's prototype uses gRPC + Protobuf).
