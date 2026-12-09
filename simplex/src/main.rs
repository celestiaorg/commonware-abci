//! `abci-simplex`: run Commonware simplex consensus in front of an ABCI application.
//!
//! ```text
//!  +---------------------------- abci-simplex (Rust) ----------------------------+     +- simd (Go) -+
//!  | orchestrator: one stake-weighted simplex engine per epoch (votes/certs)     |     |             |
//!  | marshal (blocks, backfill) --finalized--> Executor ----------------------------ABCI->  Cosmos SDK |
//!  | App (propose/verify: txs, attestation, evidence, registry, next config)      |     |  app        |
//!  | sync (snapshots, blocks) | registry + mempool gossip | CometBFT-style RPC     |     |             |
//!  +------------------------------------------------------------------------------+     +-------------+
//! ```

mod application;
mod block;
mod byzantine;
mod config;
mod epochs;
mod evidence;
mod light;
mod mempool;
mod sync;
mod transition;

use application::{App, Executor, Finalizer, RegistryPool, RegistryState, Shared};
use block::{Block, MAX_BLOCK_BYTES, MAX_TX_BYTES, MAX_TXS, MAX_VALIDATORS, Scheme};
use clap::{Parser, Subcommand};
use commonware_abci::{Config as DriverConfig, Driver, Genesis, NodeKey, ValidatorKey, rpc};
use commonware_broadcast::buffered;
use commonware_codec::{DecodeExt as _, Encode as _};
use commonware_consensus::{
    marshal::{
        self,
        core::Actor as MarshalActor,
        resolver::p2p as marshal_resolver,
        standard::{Inline, Standard},
    },
    simplex,
    types::{Epoch, Height, ViewDelta},
};
use commonware_cryptography::{
    ChaCha20Poly1305, Digested, Digestible, Signer as _, certificate::Verifier as _, ed25519,
    sha256,
};
use commonware_p2p::{Manager as _, Recipients, authenticated::discovery, max_message_size};
use commonware_parallel::Sequential;
use commonware_runtime::{
    Handle, Quota, Runner as _, Supervisor as _, buffer::paged::CacheRef, tokio as cw_tokio,
};
use commonware_storage::{archive::prunable, translator::TwoCap};
use commonware_stream::{
    cups::{self, Cups},
    sake::{self, Sake},
};
use commonware_utils::{NZDuration, NZU16, NZU32, NZU64, NZUsize, ordered::Set, union};
use config::{Action, ChainConfig, RegistryTx, decode_hex_key, key_bytes, to_public};
use epochs::{Epochs, Orchestrator, SimplexParams};
use evidence::EvidencePool;
use serde_json::{Value, json};
use std::{
    io::{Read as _, Write as _},
    net::SocketAddr,
    num::{NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tracing::{debug, error, info, warn};

pub(crate) const NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_SIMPLEX_";
const MAILBOX_SIZE: NonZeroUsize = NZUsize!(1024);
const IO_BUFFER: NonZeroUsize = NZUsize!(1024 * 1024);
const ITEMS_PER_SECTION: NonZeroU64 = NZU64!(4096);

// Channels
const VOTES: u64 = 0;
const CERTIFICATES: u64 = 1;
const RESOLVER: u64 = 2;
const BROADCAST: u64 = 3;
const BACKFILL: u64 = 4;
const MEMPOOL: u64 = 5;
const REGISTRY: u64 = 6;
const SYNC: u64 = 7;

#[derive(Parser, Debug)]
#[command(
    about = "Commonware simplex consensus driving an ABCI application (e.g. a Cosmos SDK chain)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run a node.
    Start(StartArgs),
    /// Print this node's p2p (node) key (hex), from config/node_key.json.
    ShowNodeKey {
        #[arg(long)]
        home: PathBuf,
    },
    /// Print this node's consensus (validator) key (hex), from config/priv_validator_key.json.
    ShowValidatorKey {
        #[arg(long)]
        home: PathBuf,
    },
    /// Submit a consensus registry transaction signed with this node's validator key.
    Registry {
        #[arg(long)]
        home: PathBuf,
        /// RPC endpoint of any node.
        #[arg(long, default_value = "http://127.0.0.1:26657")]
        node: String,
        #[command(subcommand)]
        action: RegistryCommand,
    },
}

#[derive(Subcommand, Debug)]
enum RegistryCommand {
    /// Bind this validator's consensus key to its node key (config/node_key.json).
    BindNodeKey,
    /// Allow a full node (hex node key) on the network. Requires being a current validator.
    AddObserver { key: String },
    /// Remove a full node. Requires being a current validator.
    RemoveObserver { key: String },
}

#[derive(Parser, Debug)]
struct StartArgs {
    /// CometBFT-style home directory (config/genesis.json, config/priv_validator_key.json,
    /// config/node_key.json).
    #[arg(long)]
    home: PathBuf,
    /// ABCI application address.
    #[arg(long, default_value = "tcp://127.0.0.1:26658")]
    abci: String,
    /// Directory for consensus storage and the block index (default: <home>/simplex).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// P2P listen address.
    #[arg(long, default_value = "127.0.0.1:3000")]
    p2p: SocketAddr,
    /// P2P address peers dial (default: --p2p). Set it when listening on 0.0.0.0 or behind NAT,
    /// e.g. --p2p 0.0.0.0:3000 --p2p-dialable 203.0.113.7:3000.
    #[arg(long)]
    p2p_dialable: Option<SocketAddr>,
    /// Bootstrap peers as <hex node key>@<ip:port> (comma separated).
    #[arg(long, value_delimiter = ',')]
    bootstrappers: Vec<String>,
    /// CometBFT-compatible RPC listen address.
    #[arg(long, default_value = "127.0.0.1:26657")]
    rpc: SocketAddr,
    /// Serve celestia-core's gRPC BlockAPI (and the Commonware light-client proofs) here, for
    /// celestia-node bridges. Point the app's `config.toml` `rpc.grpc_laddr` at it: celestia-app
    /// proxies BlockAPI from its own gRPC port to that address.
    #[arg(long)]
    grpc: Option<SocketAddr>,
    /// Node name reported over RPC.
    #[arg(long, default_value = "abci-simplex")]
    moniker: String,
    /// State sync from a snapshot instead of replaying from genesis: validator sets are verified
    /// epoch by epoch from the genesis validator set. Requires an empty application and peers
    /// serving snapshots (`snapshot-interval` = epoch length).
    #[arg(long)]
    state_sync: bool,
    /// Optional: start state sync from a trusted block (`<height>:<hex block hash>`) instead of
    /// genesis (faster on long chains, and immune to long-range attacks). Implies --state-sync.
    #[arg(long)]
    state_sync_trust: Option<String>,
}

fn decode_key(hex_key: &str) -> ed25519::PublicKey {
    to_public(&decode_hex_key(hex_key).expect("key must be 32 bytes of hex")).expect("invalid key")
}

fn private_key(seed: &[u8; 32]) -> ed25519::PrivateKey {
    ed25519::PrivateKey::decode(bytes::Bytes::copy_from_slice(seed)).expect("invalid ed25519 seed")
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::ShowNodeKey { home } => {
            let k = NodeKey::load(&home.join("config/node_key.json")).expect("node key");
            println!("{}", hex::encode(k.public_key));
        }
        Command::ShowValidatorKey { home } => {
            let k = ValidatorKey::load(&home.join("config/priv_validator_key.json"))
                .expect("validator key");
            println!("{}", hex::encode(k.public_key));
        }
        Command::Registry { home, node, action } => {
            if let Err(err) = registry_cli(&home, &node, action) {
                eprintln!("error: {err:#}");
                std::process::exit(1);
            }
        }
        Command::Start(args) => start(args),
    }
}

// ---------------------------------------------------------------------------------------------
// Registry CLI (tiny JSON-RPC client)
// ---------------------------------------------------------------------------------------------

fn rpc_call(node: &str, method: &str, params: Value) -> anyhow::Result<Value> {
    let addr = node
        .trim_start_matches("http://")
        .trim_start_matches("tcp://")
        .trim_end_matches('/');
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
    let mut stream = std::net::TcpStream::connect(addr)?;
    write!(
        stream,
        "POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut resp = String::new();
    stream.read_to_string(&mut resp)?;
    let json_start = resp.find("\r\n\r\n").map(|i| i + 4).unwrap_or(0);
    let v: Value = serde_json::from_str(resp[json_start..].trim())?;
    if let Some(e) = v.get("error") {
        anyhow::bail!("{method}: {e}");
    }
    Ok(v["result"].clone())
}

fn registry_cli(home: &Path, node: &str, action: RegistryCommand) -> anyhow::Result<()> {
    let key = ValidatorKey::load(&home.join("config/priv_validator_key.json"))?;
    let genesis = Genesis::load(&home.join("config/genesis.json"))?;
    let signer = private_key(&key.seed);
    let action = match action {
        RegistryCommand::BindNodeKey => {
            let nk = NodeKey::load(&home.join("config/node_key.json"))?;
            Action::BindNodeKey(nk.public_key)
        }
        RegistryCommand::AddObserver { key } => Action::AddObserver(decode_hex_key(&key)?),
        RegistryCommand::RemoveObserver { key } => Action::RemoveObserver(decode_hex_key(&key)?),
    };
    let reg = rpc_call(node, "simplex_registry", json!({}))?;
    let nonce = reg["nonces"][hex::encode(key.public_key)]
        .as_u64()
        .unwrap_or(0)
        + 1;
    let tx = RegistryTx::sign(&genesis.chain_id, &signer, nonce, action);
    let res = rpc_call(
        node,
        "simplex_submit",
        json!({"tx": hex::encode(tx.encode())}),
    )?;
    println!("{}", json!({"id": res["id"], "nonce": nonce}));
    Ok(())
}

/// Consensus-specific RPC methods.
fn rpc_extension(shared: Shared, marshal: sync::MarshalCell) -> rpc::Extension {
    Arc::new(move |method: String, params: Value| {
        let shared = shared.clone();
        let marshal = marshal.clone();
        Box::pin(async move {
            match method.as_str() {
                "simplex_block" => {
                    let offset = shared.driver.genesis().initial_height - 1;
                    let Some(h) = params
                        .get("height")
                        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok()))
                    else {
                        return Some(Err("missing height".to_string()));
                    };
                    let Some(m) = marshal.get() else {
                        return Some(Err("not ready".to_string()));
                    };
                    let Some(b) = m.get_block(Height::new((h - offset).max(0) as u64)).await else {
                        return Some(Err(format!("block {h} not available")));
                    };
                    let b = b.inner();
                    Some(Ok(json!({
                        "height": h,
                        "epoch": shared.epochs.epoch_of(b.height).get(),
                        "view": b.view,
                        "transition": b.transition.as_ref().map(|t| json!({
                            "epoch": t.epoch,
                            "app_hash": hex::encode_upper(&t.app_hash),
                            "signers": t.signatures.len(),
                            "validators": t.config.validators.len(),
                        })),
                        "evidence": b.evidence.iter().map(|inc| json!({
                            "kind": inc.evidence.kind(),
                            "epoch": inc.evidence.epoch(),
                            "view": inc.evidence.view(),
                            "infraction_height": inc.height.get() as i64 + offset,
                        })).collect::<Vec<_>>(),
                    })))
                }
                "simplex_submit" => {
                    let res = (|| {
                        let hex_tx = params
                            .get("tx")
                            .and_then(Value::as_str)
                            .ok_or("missing tx")?;
                        let raw = hex::decode(hex_tx.trim_start_matches("0x"))
                            .map_err(|e| e.to_string())?;
                        let tx = RegistryTx::decode(bytes::Bytes::from(raw))
                            .map_err(|e| e.to_string())?;
                        shared
                            .registry_pool
                            .add(&shared.chain_id(), tx, true)
                            .map(|id| json!({"id": hex::encode(id)}))
                    })();
                    Some(res.map_err(|e: String| e))
                }
                "simplex_registry" => {
                    let state = shared.registry.lock().unwrap().clone();
                    let r = &state.registry;
                    Some(Ok(json!({
                        "height": state.height,
                        "bindings": r.bindings.iter().map(|(c, n)| (hex::encode(c), json!(hex::encode(n)))).collect::<serde_json::Map<_, _>>(),
                        "observers": r.observers.iter().map(hex::encode).collect::<Vec<_>>(),
                        "nonces": r.nonces.iter().map(|(k, n)| (hex::encode(k), json!(n))).collect::<serde_json::Map<_, _>>(),
                    })))
                }
                "simplex_epoch" => {
                    let offset = shared.driver.genesis().initial_height - 1;
                    let executed = (shared.driver.state().height - offset).max(0) as u64;
                    let current = shared.epochs.epoch_of(Height::new(executed + 1));
                    let epoch = params
                        .get("epoch")
                        .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
                        .map(Epoch::new)
                        .unwrap_or(current);
                    let Some(set) = shared.epochs.set(epoch) else {
                        return Some(Err(format!("epoch {epoch} not known")));
                    };
                    let m = &set.members;
                    Some(Ok(json!({
                        "epoch": epoch.get(),
                        "current_epoch": current.get(),
                        "epoch_length": shared.epochs.chain.epoch_length,
                        "first_height": shared.epochs.first(epoch).get() as i64 + offset,
                        "last_height": shared.epochs.last(epoch).get() as i64 + offset,
                        "total_power": m.total_power(),
                        "validators": m.participants.iter().enumerate().map(|(i, node)| json!({
                            "node_key": hex::encode(key_bytes(node)),
                            "consensus_key": hex::encode(m.consensus[i]),
                            "address": hex::encode_upper(commonware_abci::genesis::address(&m.consensus[i])),
                            "power": m.powers[i],
                        })).collect::<Vec<_>>(),
                        "observers": m.observers.iter().map(|k| hex::encode(key_bytes(k))).collect::<Vec<_>>(),
                    })))
                }
                _ => None,
            }
        })
    })
}

// ---------------------------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------------------------

fn start(args: StartArgs) {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,commonware_p2p=warn,commonware_broadcast=warn".into()),
        )
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let vkey = ValidatorKey::load(&args.home.join("config/priv_validator_key.json"))
        .expect("failed to load validator key");
    let nkey =
        NodeKey::load(&args.home.join("config/node_key.json")).expect("failed to load node key");
    let genesis =
        Genesis::load(&args.home.join("config/genesis.json")).expect("failed to load genesis");
    let chain = ChainConfig::from_genesis(&genesis).expect("invalid simplex genesis section");
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(|| args.home.join("simplex"));
    std::fs::create_dir_all(&data_dir).expect("failed to create data dir");

    let consensus_key = private_key(&vkey.seed);
    let node_key = private_key(&nkey.seed);
    assert_eq!(consensus_key.public_key().as_ref(), &vkey.public_key[..]);
    assert_eq!(node_key.public_key().as_ref(), &nkey.public_key[..]);
    let equivocate = std::env::var("ABCI_SIMPLEX_TEST_EQUIVOCATE").is_ok_and(|v| v == "1");
    info!(
        consensus_key = hex::encode(vkey.public_key),
        node_key = hex::encode(nkey.public_key),
        chain_id = genesis.chain_id,
        epoch_length = chain.epoch_length,
        block_time_ms = chain.block_time_ms,
        "loaded keys"
    );

    let bootstrappers: Vec<_> = args
        .bootstrappers
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (pk, addr) = s
                .split_once('@')
                .expect("bootstrapper must be <node key>@<addr>");
            let addr = SocketAddr::from_str(addr).expect("bootstrapper address");
            (decode_key(pk), addr.into())
        })
        .collect::<Vec<(ed25519::PublicKey, _)>>();
    let trust = args.state_sync_trust.as_ref().map(|t| {
        let (h, hash) = t
            .split_once(':')
            .expect("--state-sync-trust <height>:<hash>");
        (
            h.parse::<i64>().expect("trust height"),
            decode_hex_key(hash).expect("trust hash"),
        )
    });

    let runtime_cfg = cw_tokio::Config::new().with_storage_directory(data_dir.join("storage"));
    let executor = cw_tokio::Runner::new(runtime_cfg);
    executor.start(async move |mut context| {
        // ---- ABCI ---------------------------------------------------------------------------
        let driver = Driver::connect(DriverConfig {
            abci_addr: args.abci.clone(),
            genesis: genesis.clone(),
            data_dir: data_dir.clone(),
            max_block_txs: MAX_TXS,
            max_block_bytes: MAX_BLOCK_BYTES,
            max_tx_bytes: MAX_TX_BYTES,
            mempool_size: 10_000,
            connect_timeout: Duration::from_secs(60),
            state_sync: args.state_sync || trust.is_some(),
        })
        .await
        .expect("failed to connect to ABCI application");
        let offset = genesis.initial_height - 1;

        let namespace = union(NAMESPACE, genesis.chain_id.as_bytes());
        let epochs = Epochs::new(
            driver.clone(),
            namespace.clone(),
            consensus_key.clone(),
            chain.clone(),
        );
        let shared = Shared {
            driver: driver.clone(),
            epochs: epochs.clone(),
            evidence: EvidencePool::default(),
            registry_pool: RegistryPool::default(),
            registry: Arc::new(Mutex::new(RegistryState::load(&driver).unwrap_or_default())),
        };
        let synced_before = sync::saved_floor(&driver).is_some();
        if !driver.awaiting_restore() && !synced_before {
            application::init_genesis(&shared).expect("failed to initialize genesis epochs");
        }

        let marshal_cell: sync::MarshalCell = Arc::new(OnceLock::new());
        {
            let driver = driver.clone();
            let cfg = rpc::Config {
                listen: args.rpc,
                moniker: args.moniker.clone(),
                validator: Some(vkey.public_key),
                version: format!("commonware-abci-simplex/{}", env!("CARGO_PKG_VERSION")),
                extension: Some(rpc_extension(shared.clone(), marshal_cell.clone())),
            };
            tokio::spawn(async move {
                if let Err(err) = rpc::serve(driver, cfg).await {
                    error!(?err, "RPC server failed");
                }
            });
        }
        if let Some(listen) = args.grpc {
            let driver = driver.clone();
            let cfg = commonware_abci::grpc::Config {
                listen,
                moniker: args.moniker.clone(),
                validator: Some(vkey.public_key),
                source: light::source(shared.clone(), marshal_cell.clone()),
            };
            tokio::spawn(async move {
                if let Err(err) = commonware_abci::grpc::serve(driver, cfg).await {
                    error!(?err, "gRPC BlockAPI server failed");
                }
            });
        }

        debug!("stage: p2p");
        // ---- P2P (node key) -------------------------------------------------------------------
        let n = MAX_VALIDATORS as u32;
        let consensus_payload = simplex::max_payload_size::<Scheme, sha256::Digest>(n);
        let marshal_payload = marshal::max_payload_size::<Standard<Block>, Scheme>(n, &());
        let p2p_cfg = discovery::Config::local(
            Cups::<_, ChaCha20Poly1305>::new(
                Sake {
                    signer: node_key.clone(),
                    synchrony_bound: Duration::from_secs(5),
                    max_handshake_age: Duration::from_secs(10),
                    version: sake::Version::V1,
                },
                cups::Version::V1,
            ),
            &union(&namespace, b"_P2P"),
            args.p2p,
            args.p2p_dialable.unwrap_or(args.p2p),
            bootstrappers.clone(),
            NZUsize!(MAX_VALIDATORS + 64),
            max_message_size([consensus_payload, marshal_payload, sync::MAX_CHUNK + 65_536]),
            MAILBOX_SIZE,
        );
        let (mut network, mut oracle) = discovery::Network::new(context.child("network"), p2p_cfg);
        debug!("stage: network created");
        // commonware-p2p preallocates each channel's inbound queue at
        // `max_peers * burst` slots (max_peers ~= (MAX_VALIDATORS + 64) * tracked sets),
        // and the router mailbox at the sum of all channels. With the default burst
        // (== rate) a 1000/s channel reserved ~1 GB and a node ~10 GB at startup, so
        // keep the sustained rates but cap the burst.
        let fast = Quota::per_second(NZU32!(1_000)).allow_burst(NZU32!(64));
        let slow = Quota::per_second(NZU32!(100)).allow_burst(NZU32!(16));
        let votes = network.register(VOTES, fast);
        let certificates = network.register(CERTIFICATES, fast);
        let resolver_net = network.register(RESOLVER, slow);
        let broadcast_net = network.register(BROADCAST, slow);
        let backfill_net = network.register(BACKFILL, slow);
        let mempool_net = network.register(MEMPOOL, fast);
        let registry_net = network.register(REGISTRY, slow);
        let sync_net = network.register(SYNC, fast);
        let network_handle = network.start();
        debug!("stage: network started");
        mempool::start(driver.clone(), mempool_net);
        start_registry_gossip(shared.clone(), registry_net);
        debug!("stage: gossip started");
        let sync_client = sync::start(shared.clone(), marshal_cell.clone(), sync_net);
        sync::start_transition_collector(sync_client.clone(), shared.clone());

        // ---- State sync -----------------------------------------------------------------------
        let mut synced = None;
        if driver.awaiting_restore() {
            let peers: Vec<_> = bootstrappers.iter().map(|(pk, _)| pk.clone()).collect();
            assert!(!peers.is_empty(), "state sync requires --bootstrappers");
            let _ = oracle.track(0, Set::from_iter_dedup(peers.clone()));
            loop {
                match sync::state_sync(&sync_client, &peers, &shared, &mut context, trust).await {
                    Ok(s) => {
                        synced = Some(s);
                        break;
                    }
                    Err(err) => {
                        if !driver.awaiting_restore() {
                            panic!("state sync failed after restore started: {err:#}");
                        }
                        warn!(?err, "state sync attempt failed, retrying");
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                }
            }
        }

        debug!("stage: marshal");
        // ---- Block dissemination + backfill (marshal) -----------------------------------------
        let page_cache = CacheRef::new(NZU16!(16_384), NZUsize!(10_000));
        let (broadcast_engine, buffer) = buffered::Engine::new(
            context.child("broadcast"),
            buffered::Config {
                public_key: node_key.public_key(),
                mailbox_size: MAILBOX_SIZE,
                deque_size: 16,
                priority: false,
                codec_config: (),
                peer_provider: oracle.clone(),
                blocker: oracle.clone(),
                strategy: Sequential,
            },
        );
        let broadcast_handle = broadcast_engine.start(broadcast_net);

        let resolver = marshal_resolver::init(
            context.child("marshal_resolver"),
            marshal_resolver::Config {
                public_key: node_key.public_key(),
                peer_provider: oracle.clone(),
                blocker: oracle.clone(),
                mailbox_size: MAILBOX_SIZE,
                fetch_timeout: NZDuration!(Duration::from_secs(2)),
                fetch_retry_delay: Duration::from_millis(100),
                priority_requests: false,
                priority_responses: false,
            },
            backfill_net,
        );

        debug!("stage: archives");
        let finalizations_by_height = prunable::Archive::init(
            context.child("finalizations_by_height"),
            archive_config(
                "finalizations",
                page_cache.clone(),
                Scheme::certificate_codec_config_unbounded(),
            ),
        )
        .await
        .expect("finalizations archive");
        let finalized_blocks = prunable::Archive::init(
            context.child("finalized_blocks"),
            archive_config("blocks", page_cache.clone(), ()),
        )
        .await
        .expect("blocks archive");

        let genesis_block = Block::genesis(genesis.file_hash, driver.genesis_time_ms());
        let genesis_digest = genesis_block.digest();
        let start_point = match sync::saved_floor(&driver) {
            Some(floor) => marshal::Start::Floor(floor),
            None => marshal::Start::Genesis(Digested::precomputed(genesis_block, genesis_digest)),
        };

        debug!("stage: marshal init");
        let (marshal_actor, marshal_mailbox, _floor) = MarshalActor::init(
            context.child("marshal"),
            finalizations_by_height,
            finalized_blocks,
            marshal::Config {
                provider: epochs.clone(),
                epocher: epochs.epocher().clone(),
                start: start_point,
                partition_prefix: "marshal".to_string(),
                mailbox_size: MAILBOX_SIZE,
                view_retention: ViewDelta::new(10),
                prunable_items_per_section: ITEMS_PER_SECTION,
                page_cache: page_cache.clone(),
                replay_buffer: IO_BUFFER,
                key_write_buffer: IO_BUFFER,
                value_write_buffer: IO_BUFFER,
                block_codec_config: (),
                max_repair: NZUsize!(10),
                max_pending_acks: NZUsize!(1),
                strategy: Sequential,
            },
        )
        .await;
        let _ = marshal_cell.set(marshal_mailbox.clone());

        // ---- Execution ------------------------------------------------------------------------
        debug!("stage: executor");
        let executor = Executor::new(shared.clone());
        if let Some(s) = synced {
            info!(
                from = s.snapshot_height.get() as i64 + offset + 1,
                to = s
                    .blocks
                    .last()
                    .map(|b| b.inner().height.get() as i64 + offset),
                "state sync: executing blocks after the snapshot"
            );
            for b in &s.blocks {
                executor
                    .execute(b)
                    .await
                    .expect("failed to execute synced block");
            }
            info!(height = driver.state().height, "state sync complete");
        }
        let (finalizer, finalized) = Finalizer::new();
        let marshal_handle = marshal_actor.start(finalizer, buffer, resolver);
        // If the app lost state (e.g. restored from an older backup), catch it up from marshal's
        // archive before resuming consensus.
        executor
            .replay(&marshal_mailbox)
            .await
            .expect("failed to replay finalized blocks");
        debug!("stage: replayed");
        let executed = Height::new((driver.state().height - offset).max(0) as u64);
        let start_epoch = epochs.epoch_of(executed.next());
        let (enter_tx, enter_rx) = tokio::sync::mpsc::unbounded_channel();
        Finalizer::run(executor, finalized, enter_tx);

        // ---- Consensus ------------------------------------------------------------------------
        let block_time = Duration::from_millis(chain.block_time_ms);
        let app = App::new(
            shared.clone(),
            marshal_mailbox.clone(),
            block_time,
            Duration::from_millis(500),
        );
        let inline = Inline::new(
            context.child("inline"),
            app,
            marshal_mailbox.clone(),
            epochs.epocher().clone(),
        );
        let orchestrator = Orchestrator {
            context: context.child("consensus"),
            epochs: epochs.clone(),
            oracle: oracle.clone(),
            marshal: marshal_mailbox.clone(),
            application: inline,
            evidence: shared.evidence.clone(),
            params: SimplexParams {
                block_time,
                mailbox_size: MAILBOX_SIZE,
                io_buffer: IO_BUFFER,
                page_cache,
                equivocate,
            },
            genesis: genesis_digest,
        };
        let orchestrator_handle =
            orchestrator.start(start_epoch, enter_rx, votes, certificates, resolver_net);
        info!(
            p2p = %args.p2p,
            rpc = %args.rpc,
            epoch = %start_epoch,
            "node started"
        );

        if let Err(err) = Handle::select([
            network_handle,
            broadcast_handle,
            marshal_handle,
            orchestrator_handle,
        ])
        .await
        {
            error!(?err, "node task failed");
        }
    });
}

/// Gossip registry transactions submitted locally; admit those received from peers.
fn start_registry_gossip<S, R>(shared: Shared, (mut sender, mut receiver): (S, R))
where
    S: commonware_p2p::Sender<PublicKey = ed25519::PublicKey>,
    R: commonware_p2p::Receiver<PublicKey = ed25519::PublicKey>,
{
    let mut local = shared.registry_pool.subscribe();
    tokio::spawn(async move {
        while let Ok(tx) = local.recv().await {
            sender.send(Recipients::All, tx.encode(), false);
        }
    });
    tokio::spawn(async move {
        while let Ok((peer, msg)) = receiver.recv().await {
            match RegistryTx::decode(bytes::Bytes::copy_from_slice(msg.as_ref())) {
                Ok(tx) => {
                    if let Err(err) = shared.registry_pool.add(&shared.chain_id(), tx, false) {
                        tracing::debug!(?peer, err, "peer registry tx rejected");
                    }
                }
                Err(err) => tracing::debug!(?peer, ?err, "invalid registry tx"),
            }
        }
    });
}

fn archive_config<C>(
    name: &str,
    page_cache: CacheRef,
    codec_config: C,
) -> prunable::Config<TwoCap, C> {
    prunable::Config {
        translator: TwoCap,
        metadata_partition: format!("{name}-metadata"),
        key_partition: format!("{name}-key"),
        key_page_cache: page_cache,
        value_partition: format!("{name}-value"),
        compression: None,
        codec_config,
        items_per_section: ITEMS_PER_SECTION,
        key_write_buffer: IO_BUFFER,
        value_write_buffer: IO_BUFFER,
        replay_buffer: IO_BUFFER,
    }
}
