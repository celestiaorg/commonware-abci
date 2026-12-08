//! `abci-multimmit`: drive an ABCI application (e.g. a Cosmos SDK chain) with Commonware
//! Multimmit consensus.
//!
//! - Every validator produces its own chain of blocks (Multimmit producer chains) from the ABCI
//!   mempool; transactions are routed to lanes by signer ([`lanes`]).
//! - Marshal delivers finalized blocks of all chains in one order; [`executor`] seals them into
//!   ABCI blocks deterministically and executes them.
//! - One Multimmit instance per epoch ([`instance`]); the validator set and registry of epoch
//!   `e + 1` are the state after epoch `e`'s last block. Participants are identified by node
//!   (p2p) keys and sign with their consensus keys; non-validators follow as observers.

mod app;
mod body;
mod committee;
mod config;
mod executor;
mod instance;
mod lanes;
mod light;
mod mempool;
mod shared;

use body::Limits;
use clap::{Parser, Subcommand};
use commonware_abci::{Config as DriverConfig, Driver, Genesis, NodeKey, ValidatorKey, rpc};
use commonware_codec::{DecodeExt as _, Encode as _};
use commonware_cryptography::{ChaCha20Poly1305, ed25519};
use commonware_p2p::{Recipients, authenticated::discovery, utils::mux::Muxer};
use commonware_parallel::{Rayon, rayon::ThreadPoolBuilder};
use commonware_runtime::{Quota, Runner as _, Supervisor as _, tokio as cw_tokio};
use commonware_stream::{
    cups::{self, Cups},
    sake::{self, Sake},
};
use commonware_utils::{NZU32, NZUsize};
use config::{Action, ChainConfig, EpochConfig, RegistryTx, decode_hex_key, key_bytes};
use serde_json::{Value, json};
use shared::{Epochs, RegistryPool, RegistryState, Shared};
use std::{
    collections::BTreeMap,
    io::{Read as _, Write as _},
    net::SocketAddr,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};
use tracing::{error, info, warn};

const P2P_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_P2P";
const DATA_CHANNEL: u64 = 0;
const CONSENSUS_CHANNEL: u64 = 1;
const CERTIFICATE_CHANNEL: u64 = 2;
const ENGINE_RESOLVER_CHANNEL: u64 = 3;
const MARSHAL_RESOLVER_CHANNEL: u64 = 4;
const MARSHAL_BROADCAST_CHANNEL: u64 = 5;
const MEMPOOL_CHANNEL: u64 = 6;
const REGISTRY_CHANNEL: u64 = 7;
const MAILBOX_SIZE: NonZeroUsize = NZUsize!(1_024);

/// Per producer block (ABCI block limits are applied when sealing).
const MAX_BLOCK_TXS: usize = 2_000;
/// celestia-app's `MaxTxSize` (blob transactions).
const MAX_TX_BYTES: usize = 8 * 1024 * 1024;
const MAX_BODY_TX_BYTES: usize = 8 * 1024 * 1024;
/// Most peers one node tracks (validators + observers of the tracked epochs).
const MAX_PEERS: NonZeroUsize = NZUsize!(32);

#[derive(Parser)]
#[command(
    name = "abci-multimmit",
    about = "Drive an ABCI application with Commonware Multimmit"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a node.
    Start(StartArgs),
    /// Print this node's p2p identity (hex), from config/node_key.json.
    ShowNodeKey {
        #[arg(long)]
        home: PathBuf,
    },
    /// Print this node's consensus key (hex), from config/priv_validator_key.json.
    ShowValidatorKey {
        #[arg(long)]
        home: PathBuf,
    },
    /// Submit a consensus registry transaction signed with this node's consensus key.
    Registry {
        #[arg(long)]
        home: PathBuf,
        /// RPC address of a node, e.g. http://127.0.0.1:26657
        #[arg(long, default_value = "http://127.0.0.1:26657")]
        node: String,
        #[command(subcommand)]
        action: RegistryCommand,
    },
}

#[derive(Subcommand)]
enum RegistryCommand {
    /// Bind this validator's consensus key to its node key (config/node_key.json).
    BindNodeKey,
    /// Allow a full node (hex node key) onto the network (validators only).
    AddObserver { key: String },
    /// Remove a full node (validators only).
    RemoveObserver { key: String },
}

#[derive(Parser)]
struct StartArgs {
    #[arg(long)]
    home: PathBuf,
    #[arg(long, default_value = "tcp://127.0.0.1:26658")]
    abci: String,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1:3000")]
    p2p: SocketAddr,
    /// Bootstrap peers as <hex node key>@<ip:port> (comma separated).
    #[arg(long, value_delimiter = ',')]
    bootstrappers: Vec<String>,
    #[arg(long, default_value = "127.0.0.1:26657")]
    rpc: SocketAddr,
    /// Serve celestia-core's gRPC BlockAPI and Commonware light proofs here (for celestia-node
    /// bridges; point the app's `rpc.grpc_laddr` at it).
    #[arg(long)]
    grpc: Option<SocketAddr>,
    #[arg(long, default_value = "abci-multimmit")]
    moniker: String,
}

fn private_key(seed: &[u8; 32]) -> ed25519::PrivateKey {
    ed25519::PrivateKey::decode(bytes::Bytes::copy_from_slice(seed)).expect("invalid ed25519 seed")
}

fn main() {
    match Cli::parse().command {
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
    let reg = rpc_call(node, "multimmit_registry", json!({}))?;
    let nonce = reg["nonces"][hex::encode(key.public_key)]
        .as_u64()
        .unwrap_or(0)
        + 1;
    let tx = RegistryTx::sign(&genesis.chain_id, &signer, nonce, action);
    let res = rpc_call(
        node,
        "multimmit_submit",
        json!({"tx": hex::encode(tx.encode())}),
    )?;
    println!("{}", json!({"id": res["id"], "nonce": nonce}));
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// RPC extension
// ---------------------------------------------------------------------------------------------

fn rpc_extension(shared: Shared) -> rpc::Extension {
    Arc::new(move |method: String, params: Value| {
        let shared = shared.clone();
        Box::pin(async move {
            match method.as_str() {
                "multimmit_submit" => {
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
                "multimmit_registry" => {
                    let state = shared.registry.lock().unwrap().clone();
                    let r = &state.registry;
                    Some(Ok(json!({
                        "height": state.height,
                        "bindings": r.bindings.iter().map(|(c, n)| (hex::encode(c), json!(hex::encode(n)))).collect::<serde_json::Map<_, _>>(),
                        "observers": r.observers.iter().map(hex::encode).collect::<Vec<_>>(),
                        "nonces": r.nonces.iter().map(|(k, n)| (hex::encode(k), json!(n))).collect::<serde_json::Map<_, _>>(),
                    })))
                }
                "multimmit_epoch" => {
                    let current = shared.current_epoch();
                    let epoch = params
                        .get("epoch")
                        .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
                        .unwrap_or(current);
                    let Some(m) = shared.config(epoch).and_then(|c| c.members().ok()) else {
                        return Some(Err(format!("epoch {epoch} not known")));
                    };
                    Some(Ok(json!({
                        "epoch": epoch,
                        "current_epoch": current,
                        "epoch_length": shared.epochs.len,
                        "first_height": shared.epochs.first(epoch),
                        "last_height": shared.epochs.last(epoch),
                        "total_power": m.total_power(),
                        "validators": m.participants.iter().enumerate().map(|(i, node)| json!({
                            "chain": i,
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

// ---------------------------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------------------------

fn start(args: StartArgs) {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                "info,commonware_p2p=warn,commonware_broadcast=warn,commonware_consensus=warn"
                    .into()
            }),
        )
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let vkey = ValidatorKey::load(&args.home.join("config/priv_validator_key.json"))
        .expect("validator key");
    let nkey = NodeKey::load(&args.home.join("config/node_key.json")).expect("node key");
    let genesis = Genesis::load(&args.home.join("config/genesis.json")).expect("genesis");
    let chain = ChainConfig::from_genesis(&genesis).expect("invalid consensus genesis section");
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(|| args.home.join("multimmit"));
    std::fs::create_dir_all(&data_dir).expect("data dir");
    let node_key = private_key(&nkey.seed);
    let consensus_key = private_key(&vkey.seed);
    info!(
        consensus_key = hex::encode(vkey.public_key),
        node_key = hex::encode(nkey.public_key),
        chain_id = genesis.chain_id,
        epoch_length = chain.epoch_length,
        block_time_ms = chain.block_time_ms,
        "loaded keys"
    );
    let bootstrappers: Vec<(ed25519::PublicKey, _)> = args
        .bootstrappers
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (pk, addr) = s
                .split_once('@')
                .expect("bootstrapper must be <node key>@<addr>");
            (
                config::to_public(&decode_hex_key(pk).expect("bootstrapper key")).expect("key"),
                SocketAddr::from_str(addr).expect("address").into(),
            )
        })
        .collect();

    let runtime = cw_tokio::Config::new().with_storage_directory(data_dir.join("storage"));
    cw_tokio::Runner::new(runtime).start(async move |context| {
        let driver = Driver::connect(DriverConfig {
            abci_addr: args.abci.clone(),
            genesis: genesis.clone(),
            data_dir: data_dir.clone(),
            max_block_txs: 10_000,
            max_block_bytes: 4 * 1024 * 1024,
            max_tx_bytes: MAX_TX_BYTES,
            mempool_size: 10_000,
            connect_timeout: Duration::from_secs(60),
            state_sync: false,
        })
        .await
        .expect("failed to connect to the ABCI application");
        let offset = genesis.initial_height - 1;
        let registry = RegistryState::load(&driver).unwrap_or(RegistryState {
            height: offset,
            registry: chain.genesis_registry(),
        });
        let shared = Shared {
            driver: driver.clone(),
            chain: chain.clone(),
            epochs: Epochs::new(chain.epoch_length, offset),
            registry: Arc::new(Mutex::new(registry)),
            registry_pool: RegistryPool::default(),
            current: Arc::new(AtomicU64::new(0)),
        };
        if shared.config(0).is_none() {
            let validators = driver.validators_at(offset).expect("genesis validators");
            let genesis_config = EpochConfig::new(&validators, chain.genesis_registry());
            shared
                .store_config(0, &genesis_config)
                .expect("store genesis config");
        }
        let current = executor::ensure_current_config(&shared).expect("epoch configuration");

        // ---- RPC ------------------------------------------------------------------------------
        {
            let driver = driver.clone();
            let cfg = rpc::Config {
                listen: args.rpc,
                moniker: args.moniker.clone(),
                validator: Some(vkey.public_key),
                version: format!("commonware-abci-multimmit/{}", env!("CARGO_PKG_VERSION")),
                extension: Some(rpc_extension(shared.clone())),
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
                source: light::source(shared.clone()),
            };
            tokio::spawn(async move {
                if let Err(err) = commonware_abci::grpc::serve(driver, cfg).await {
                    error!(?err, "gRPC BlockAPI server failed");
                }
            });
        }

        // ---- P2P ------------------------------------------------------------------------------
        let limits = Limits {
            max_txs: MAX_BLOCK_TXS,
            max_tx_bytes: MAX_TX_BYTES,
            max_bytes: MAX_BODY_TX_BYTES,
        };
        // p2p reserves buffers per peer sized by the largest message: keep it to two blocks.
        let max_message = (instance::max_response_bytes(&limits) + 4096) as u32;
        let p2p = discovery::Config::local(
            Cups::<_, ChaCha20Poly1305>::new(
                Sake {
                    signer: node_key.clone(),
                    synchrony_bound: Duration::from_secs(5),
                    max_handshake_age: Duration::from_secs(10),
                    version: sake::Version::V1,
                },
                cups::Version::V1,
            ),
            P2P_NAMESPACE,
            args.p2p,
            args.p2p,
            bootstrappers,
            MAX_PEERS,
            max_message,
            // Per-peer, per-channel queues are reserved up front.
            NZUsize!(128),
        );
        let (mut network, oracle) = discovery::Network::new(context.child("network"), p2p);
        // Each channel's inbound mailbox reserves one quota burst per retainable peer
        // (max peers x tracked peer sets), so quotas directly size memory.
        let quota = Quota::per_second(NZU32!(1_024));
        let mut mux = |id: u64, name: &'static str| {
            let (s, r) = network.register(id, quota);
            let (m, h) = Muxer::new(context.child(name), s, r);
            m.start();
            h
        };
        let mut muxes = instance::Muxes {
            data: mux(DATA_CHANNEL, "data_mux"),
            consensus: mux(CONSENSUS_CHANNEL, "consensus_mux"),
            certificates: mux(CERTIFICATE_CHANNEL, "certificates_mux"),
            engine_resolver: mux(ENGINE_RESOLVER_CHANNEL, "engine_resolver_mux"),
            marshal_resolver: mux(MARSHAL_RESOLVER_CHANNEL, "marshal_resolver_mux"),
            marshal_broadcast: mux(MARSHAL_BROADCAST_CHANNEL, "marshal_broadcast_mux"),
        };
        let mempool_net = network.register(MEMPOOL_CHANNEL, Quota::per_second(NZU32!(1_024)));
        let registry_net = network.register(REGISTRY_CHANNEL, Quota::per_second(NZU32!(16)));
        network.start();
        mempool::start(driver.clone(), mempool_net);
        start_registry_gossip(shared.clone(), registry_net);

        // ---- Epochs ---------------------------------------------------------------------------
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let executor = executor::start(
            shared.clone(),
            Duration::from_millis(chain.block_time_ms),
            entered_tx,
        );
        let mut node = instance::NodeCtx {
            shared: shared.clone(),
            node_key: node_key.clone(),
            consensus_key,
            oracle,
            strategy: Rayon::new(ThreadPoolBuilder::new(NZUsize!(2))).expect("pool"),
            critical: Rayon::new(ThreadPoolBuilder::new(NZUsize!(2))).expect("pool"),
            executor,
            producer: Arc::default(),
            limits,
            max_body_tx_bytes: MAX_BODY_TX_BYTES,
        };
        let mut instances: BTreeMap<u64, instance::Instance> = BTreeMap::new();
        // The previous epoch's instance keeps serving peers that are still finishing it.
        let first = current.saturating_sub(1);
        for e in first..=current {
            if shared.config(e).is_none() {
                continue;
            }
            match instance::start(&context, &mut node, &mut muxes, e).await {
                Ok(i) => {
                    instances.insert(e, i);
                }
                Err(err) => warn!(?err, epoch = e, "cannot start epoch instance"),
            }
        }
        info!(p2p = %args.p2p, rpc = %args.rpc, epoch = current, "node started");
        while let Some(e) = entered.recv().await {
            if !instances.contains_key(&e) {
                match instance::start(&context, &mut node, &mut muxes, e).await {
                    Ok(i) => {
                        instances.insert(e, i);
                    }
                    Err(err) => {
                        error!(?err, epoch = e, "cannot start epoch instance; halting");
                        std::process::exit(2);
                    }
                }
            }
            let old: Vec<u64> = instances.keys().copied().filter(|x| *x + 1 < e).collect();
            for o in old {
                if let Some(i) = instances.remove(&o) {
                    info!(epoch = o, "stopping epoch instance");
                    i.abort();
                }
            }
        }
    });
}
