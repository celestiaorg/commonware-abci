# Deploying a public devnet (Vultr)

`scripts/deploy/vultr.py` stands up a celestia-app chain on `abci-simplex` across several Vultr
regions, with a celestia-node bridge, a blob generator and the [explorer](../explorer/README.md),
where visitors' browsers verify and sample blocks with Lumina. It was used for a demo with four
validators in North America (New Jersey, Chicago, Dallas, Los Angeles) at 1 s blocks.

> **Experimental and unaudited.** For test networks only. Servers bill hourly until `down`.

## Requirements

Locally, built for the servers' OS (Ubuntu 26.04 x64 by default, `OS_NAME`):

| Artifact | Build |
|---|---|
| `build/celestia-appd` | `scripts/build-celestia-app.sh` |
| `target/release/abci-simplex` | `cargo build --release` |
| `../celestia-node/build/celestia` | `commonware` branch of [Ferret-san/celestia-node](https://github.com/Ferret-san/celestia-node/tree/commonware): `make build` |
| `explorer/dist` | `explorer/build.sh` (needs the [Lumina fork](https://github.com/Ferret-san/lumina/tree/commonware)) |
| `caddy` | on `PATH` (copied to the server for HTTPS) |

And a Vultr API key with access to instances, firewalls and SSH keys (Account → API; allow your
IP in the key's access control).

## Use

```sh
export VULTR_API_KEY=...
python3 scripts/deploy/vultr.py up        # servers, genesis, services, bridge, explorer (~10 min)
python3 scripts/deploy/vultr.py status    # heights and app hashes per node, explorer URL
python3 scripts/deploy/vultr.py ssh 0     # or: ssh infra
python3 scripts/deploy/vultr.py down      # delete servers, firewall group, SSH key
```

`up` prints the explorer URL, `https://<ip-with-dashes>.sslip.io/` (sslip.io resolves it to the IP,
and Caddy gets a certificate for it: browsers allow WebTransport only from HTTPS pages). It's
idempotent: re-running it reuses existing servers and leaves running nodes alone.

Knobs (environment): `VALIDATOR_REGIONS` (edit the list in the script), `STAKES` (default
`300,300,100,100`), `VALIDATOR_PLAN` (`vc2-2c-4gb`), `INFRA_PLAN`, `COLOCATE=1` (run the full node,
bridge, explorer and blob generator on val0's server instead of a fifth one), `CHAIN_ID`,
`BRIDGE_CORE` (which node the bridge reads from, default 0).

State (server ids, IPs, generated keys and genesis) is kept in `.deploy/` (git-ignored); the SSH
key the script creates is `.deploy/id_ed25519`.

## Layout

- One validator per region: `celestia-appd` + `abci-simplex` as systemd units `cw-app<i>` and
  `cw-node<i>`. The app unit is `BindsTo` the node unit, so they always stop and start together.
- On val0's server (or the infra server): a full node, `cw-bridge` (celestia-node bridge with TCP,
  QUIC and WebTransport on 2121), `cw-blobgen` (`scripts/deploy/blobgen.py`), `cw-bootnodes.timer`
  (refreshes the bridge's WebTransport addresses for the page every minute) and Caddy (explorer,
  RPC proxied under `/rpc`).
- A firewall group opens consensus p2p, 2121 (TCP/UDP), 443/80; SSH everywhere.

## Updating binaries on a running devnet

```sh
cargo build --release && explorer/build.sh      # and/or rebuild celestia
scripts/deploy/rollout.sh                       # upload, stop all nodes+apps together, swap, start
```

Stop all validators at the same time (as `rollout.sh` does) rather than one by one; see below.

## Lessons (read before changing the setup)

- **Never restart an app without its node.** If `abci-simplex` restarts while `celestia-appd` keeps
  running, the node replays its in-flight block into an app that still holds that block's
  uncommitted state, which computes a different app hash and commits it. The validator then
  rejects every proposal ("app hash mismatch with proposer's attestation") and, with enough stake
  down, the chain halts. Hence `BindsTo=`.
- **The bridge must read from a node that has every finalization certificate.** A node that
  caught up by backfill (a late-joining full node, or any node after a restart) doesn't store the
  certificates of the heights it backfilled, so the bridge can't fetch their proofs and stops
  syncing ("fetching header from p2p at height N: no trusted peers"). The bridge reads node0,
  which runs from genesis, and re-runs of `up` don't restart running nodes.
- **Blocks finalized through a descendant.** On a real network some blocks never get their own
  certificate (their finalize votes don't reach a quorum in time) and are finalized by a later
  block's. Their proofs use version 3: the later certificate plus the header chain down to the
  block ([celestia-node.md](celestia-node.md#trust-model)). Older binaries stall at the first
  such block.
- **Shrex limits slow browser sampling.** The bridge's per-IP rate limiter and stream limits made
  most sample requests from a single heavy client wait past Lumina's timeouts. The deploy sets
  `CELESTIA_SHREX_DISABLE_RATE_LIMITING=1` and `CELESTIA_SHREX_DISABLE_RESOURCE_LIMITS=1` on the
  bridge: fine for a demo, not for a public network.
- **Memory.** With `COLOCATE=1`, val0's 4 GB server runs two nodes, two apps, the bridge and Caddy;
  it fits but has little headroom. Use a bigger `VALIDATOR_PLAN` or `COLOCATE=0` for longer runs.
- **Starting over.** To reset the chain on the same servers: stop `cw-*` on every server, delete
  `/opt/cw/val*`, `/opt/cw/bridge` and `/opt/cw/client`, delete `.deploy/homes`, and run `up`.
