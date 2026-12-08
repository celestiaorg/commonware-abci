# Multimmit integration plan (abci-multimmit)

Pinned upstream: commonwarexyz/monorepo branch cl/multimmit @ aaa1b89a513eea51d4e2ed83cc7c7ec6dcb2a3b9
(draft PR #4995). Builds with rust 1.95; upstream example `examples/log-multimmit` needs 6 nodes.
User-facing docs: multimmit/README.md.

Layout: `multimmit/` = separate cargo workspace (root Cargo.toml `exclude = ["multimmit"]`),
depends on `../abci` (no commonware deps) + commonware crates by git rev. simplex stays on 2026.11.0.

## Mapping Multimmit -> ABCI
- Every validator is a producer (chain i = participant i, participants = node keys sorted).
- Producer body = { timestamp_ms, txs, (later: transition cert, registry txs, evidence, attestation) }.
  verify(): wait for marshal custody, header match, timestamp <= now + 3s, size bounds.
- Lanes: tx owner = hash(first signer pubkey from SDK TxRaw.AuthInfo) mod producers (fallback tx hash);
  producer includes tx if owner == me or tx age > 3s; exclude txs in own in-flight blocks.
  Same sender -> same lane, so sequences stay ordered.
- Marshal Update stream: Block{index, block, ack}, Boundary{through, record, ack}.
  ABCI block = batch of delivered blocks, sealed at a Boundary when
  pending non-empty and (max_ts - last_abci_time >= block_time or pending >= cap). Deterministic.
  ABCI time = max(prev+1ms, max ts in batch). Txs = concatenation in output order.
  Hold acks until the ABCI block commits; persist last executed OutputIndex in driver meta; skip
  redelivered updates <= executed index.
- Producers heartbeat: empty body every block_time when mempool empty (time advances).

## Milestones
M1 [DONE] single epoch, equal weights, node key signs (identity=signing). devnet 6 validators + 1 full node,
   e2e: liveness, tx burst, app-hash equality, f=1 fault tolerance (stop 1 of 6).
M2 [DEFERRED by user: equal votes for now] stake weights: vendor consensus+cryptography at pin, weight-sum instead of counts
   (faults.rs thresholds; ~100 call sites: view_quorum 27, designation 13, da 22, nullification 20,
   safe_rank 8, final_rank 9; algebra/tips.rs dense counts -> weighted). Thresholds as stake fractions:
   safe >1/5, nullification >2/5, final >3/5, DA >=3/5 (n-2f), view n-f >=4/5.
M3 [DONE] epochs: engine+marshal per epoch, new genesis facts per epoch; epoch end = ABCI height multiple of len;
   epoch-e outputs after the last sealed block are discarded (txs stay in mempool);
   transition certs in producer bodies (first ABCI block of e+1 sealed only once a batch carries a valid one);
   registry, separate consensus keys (port signing_keys patch to ed25519 certificate macro).
M4 [DEFERRED by user, documented as limitations: double-sign evidence; stake weights is M2]
   evidence (multimmit equivocation activities), decided_last_commit (attestations in bodies),
   state sync (marshal floor_at/install_floor + transition certs), e2e parity, README.

## Status notes
- M3 done: engine+marshal per epoch on mux sub-channels, configs from post-state of epoch end,
  registry txs in bodies, observers (full nodes) follow, separate node/consensus keys via vendored
  commonware-cryptography (signing_keys patch + verify_aggregates fix).
- p2p memory: each channel's inbound mailbox reserves quota-burst x (max_peers x tracked sets) slots;
  keep quotas ~1024/s and MAX_PEERS small (32 -> ~500MB/node).
- Next (M4): transition certs in first bodies of an epoch, state sync from genesis via certs + marshal
  floors, double-sign evidence, decided_last_commit from L-QC signers, e2e + README.
