//! `abci-multimmit`: drive an ABCI application with Commonware Multimmit consensus.

mod app;
mod body;
mod committee;
mod executor;
mod lanes;
mod mempool;

use body::Limits;
use clap::{Parser, Subcommand};
use commonware_abci::{Config as DriverConfig, Driver, Genesis, NodeKey, ValidatorKey, rpc};
use commonware_codec::DecodeExt as _;
use commonware_consensus::multimmit::{
    self, Engine, Planes,
    marshal::{
        Config as MarshalConfig, Limits as MarshalLimits, SchemeVerifier, open as open_marshal,
    },
};
use commonware_cryptography::{ChaCha20Poly1305, Sha256, Signer as _, ed25519};
use commonware_p2p::{
    Manager as _,
    authenticated::{self, discovery},
};
use commonware_parallel::{Rayon, rayon::ThreadPoolBuilder};
use commonware_runtime::{
    Quota, Runner as _, Supervisor as _,
    buffer::paged::{self, CacheRef},
    tokio as cw_tokio,
};
use commonware_stream::{
    cups::{self, Cups},
    sake::{self, Sake},
};
use commonware_utils::{NZDuration, NZU32, NZUsize, ordered::Set};
use serde_json::Value;
use std::{
    collections::BTreeMap, net::SocketAddr, num::NonZeroUsize, path::PathBuf, str::FromStr,
    time::Duration,
};
use tracing::{error, info};

const P2P_NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_MULTIMMIT_P2P";
const DATA_CHANNEL: u64 = 0;
const CONSENSUS_CHANNEL: u64 = 1;
const CERTIFICATE_CHANNEL: u64 = 2;
const ENGINE_RESOLVER_CHANNEL: u64 = 3;
const MARSHAL_RESOLVER_CHANNEL: u64 = 4;
const MARSHAL_BROADCAST_CHANNEL: u64 = 5;
const MEMPOOL_CHANNEL: u64 = 6;
const PARTITION_PREFIX: &str = "abci_multimmit";
const MAILBOX_SIZE: NonZeroUsize = NZUsize!(1_024);

/// Per producer block (ABCI block limits are applied when sealing).
const MAX_BLOCK_TXS: usize = 2_000;
const MAX_TX_BYTES: usize = 64 * 1024;
const MAX_BODY_TX_BYTES: usize = 1024 * 1024;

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
    #[arg(long, default_value = "abci-multimmit")]
    moniker: String,
}

fn private_key(seed: &[u8; 32]) -> ed25519::PrivateKey {
    ed25519::PrivateKey::decode(bytes::Bytes::copy_from_slice(seed)).expect("invalid ed25519 seed")
}

fn public_key(b: &[u8]) -> ed25519::PublicKey {
    ed25519::PublicKey::decode(bytes::Bytes::copy_from_slice(b)).expect("invalid ed25519 key")
}

fn decode32(s: &str) -> [u8; 32] {
    hex::decode(s.trim().trim_start_matches("0x"))
        .ok()
        .and_then(|b| b.try_into().ok())
        .expect("expected 32 bytes of hex")
}

/// Consensus parameters from genesis.json (`"multimmit"` section, else `"simplex"`).
struct ChainConfig {
    block_time_ms: u64,
    /// consensus key -> node key
    node_keys: BTreeMap<[u8; 32], [u8; 32]>,
}

impl ChainConfig {
    fn from_genesis(g: &Genesis) -> Self {
        let section = g.section("multimmit").or_else(|| g.section("simplex"));
        let mut cfg = Self {
            block_time_ms: 1000,
            node_keys: BTreeMap::new(),
        };
        if let Some(s) = section {
            if let Some(v) = s
                .get("block_time_ms")
                .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
            {
                cfg.block_time_ms = v;
            }
            if let Some(m) = s.get("node_keys").and_then(Value::as_object) {
                for (c, n) in m {
                    if let Some(n) = n.as_str() {
                        cfg.node_keys.insert(decode32(c), decode32(n));
                    }
                }
            }
        }
        cfg
    }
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
        Command::Start(args) => start(args),
    }
}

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
    let chain = ChainConfig::from_genesis(&genesis);
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(|| args.home.join("multimmit"));
    std::fs::create_dir_all(&data_dir).expect("data dir");
    let node_key = private_key(&nkey.seed);
    info!(
        consensus_key = hex::encode(vkey.public_key),
        node_key = hex::encode(nkey.public_key),
        chain_id = genesis.chain_id,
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
                public_key(&decode32(pk)),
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

        // ---- Committee (genesis validator set; one producer chain per validator) --------------
        let validators = driver.validators_at(offset).expect("genesis validators");
        let node_of = |c: &[u8; 32]| chain.node_keys.get(c).copied().unwrap_or(*c);
        let mut by_node: Vec<([u8; 32], [u8; 32])> = validators
            .iter()
            .map(|v| (node_of(&v.public_key), v.public_key))
            .collect();
        by_node.sort();
        let participants = Set::from_iter_dedup(by_node.iter().map(|(n, _)| public_key(n)));
        let producers: Vec<[u8; 32]> = by_node.iter().map(|(_, c)| *c).collect();
        let committee = committee::Committee::new(
            &genesis.chain_id,
            &genesis.file_hash,
            commonware_consensus::types::Epoch::zero(),
            participants.clone(),
            &node_key,
        )
        .expect("committee");
        info!(
            participants = participants.len(),
            me = ?committee.me,
            chain = ?committee.my_chain(),
            "multimmit committee"
        );

        // ---- RPC ------------------------------------------------------------------------------
        {
            let driver = driver.clone();
            let cfg = rpc::Config {
                listen: args.rpc,
                moniker: args.moniker.clone(),
                validator: Some(vkey.public_key),
                version: format!("commonware-abci-multimmit/{}", env!("CARGO_PKG_VERSION")),
                extension: None,
            };
            tokio::spawn(async move {
                if let Err(err) = rpc::serve(driver, cfg).await {
                    error!(?err, "RPC server failed");
                }
            });
        }

        // ---- P2P ------------------------------------------------------------------------------
        let limits = Limits {
            max_txs: MAX_BLOCK_TXS,
            max_tx_bytes: MAX_TX_BYTES,
        };
        let max_block = limits.max_body_bytes() + 512;
        let marshal_limits = MarshalLimits::for_block_bytes(NonZeroUsize::new(max_block).unwrap());
        let max_message = (marshal_limits.max_response_bytes.get() + 1024).max(1024 * 1024) as u32;
        let max_peers = authenticated::peer_set_limit(participants.iter(), &node_key.public_key());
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
            max_peers,
            max_message,
            MAILBOX_SIZE,
        );
        let (mut network, mut oracle) = discovery::Network::new(context.child("network"), p2p);
        oracle.track(0, participants.clone());
        let quota = Quota::per_second(NZU32!(1_024));
        let data = network.register(DATA_CHANNEL, quota);
        let consensus = network.register(CONSENSUS_CHANNEL, quota);
        let certificates = network.register(CERTIFICATE_CHANNEL, quota);
        let engine_resolver = network.register(ENGINE_RESOLVER_CHANNEL, quota);
        let marshal_resolver = network.register(MARSHAL_RESOLVER_CHANNEL, quota);
        let marshal_broadcast = network.register(MARSHAL_BROADCAST_CHANNEL, quota);
        let mempool_net = network.register(MEMPOOL_CHANNEL, Quota::per_second(NZU32!(10_000)));
        network.start();
        mempool::start(driver.clone(), mempool_net);

        // ---- Marshal --------------------------------------------------------------------------
        let strategy = Rayon::new(ThreadPoolBuilder::new(NZUsize!(2))).expect("pool");
        let (broadcast_engine, buffer) = commonware_broadcast::buffered::Engine::new(
            context.child("body_broadcast"),
            commonware_broadcast::buffered::Config {
                public_key: node_key.public_key(),
                mailbox_size: MAILBOX_SIZE,
                deque_size: 1_024,
                priority: false,
                codec_config: limits,
                peer_provider: oracle.clone(),
                blocker: oracle.clone(),
                strategy: strategy.clone(),
            },
        );
        broadcast_engine.start(marshal_broadcast);
        let mcfg = MarshalConfig::new(
            committee.protocol.genesis().clone(),
            PARTITION_PREFIX.into(),
            CacheRef::new(paged::page_size(16_384), NZUsize!(256)),
            committee.codec(),
            limits,
        )
        .with_limits(MarshalLimits {
            max_pending_acks: NZUsize!(4_096),
            ..marshal_limits
        })
        .with_payments(committee.protocol.parameters());
        let (mut service, bridge) = open_marshal(context.child("marshal"), mcfg, buffer)
            .await
            .expect("marshal storage");
        let (resolver_engine, resolver_mailbox) = commonware_resolver::p2p::Engine::new(
            context.child("body_resolver"),
            commonware_resolver::p2p::Config {
                peer_provider: oracle.clone(),
                blocker: oracle.clone(),
                consumer: bridge.clone(),
                producer: bridge,
                mailbox_size: MAILBOX_SIZE,
                me: Some(node_key.public_key()),
                fetch_timeout: NZDuration!(Duration::from_secs(2)),
                fetch_retry_delay: Duration::from_millis(100),
                priority_requests: true,
                priority_responses: true,
            },
        );
        resolver_engine.start(marshal_resolver);
        let relay = service.relay(committee.my_chain());
        let verifier = SchemeVerifier::new(
            context.child("marshal_verifier"),
            committee.verifier.clone(),
            strategy.clone(),
        );
        let executor = executor::start(executor::Config {
            driver: driver.clone(),
            block_time: Duration::from_millis(chain.block_time_ms),
            producers,
        });
        let (marshal, _marshal_handle) = service.start(resolver_mailbox, verifier, executor);

        // ---- Consensus ------------------------------------------------------------------------
        let application = app::App::new(
            driver.clone(),
            marshal.clone(),
            committee.my_chain(),
            committee.chains(),
            Duration::from_millis(chain.block_time_ms),
            MAX_BLOCK_TXS,
            MAX_BODY_TX_BYTES,
        );
        let critical = Rayon::new(ThreadPoolBuilder::new(NZUsize!(2))).expect("pool");
        let engine = Engine::open(
            context.child("engine"),
            multimmit::Config::<Sha256, _, _, _, _, _, _, _> {
                scheme: committee.scheme.clone(),
                genesis: committee.protocol.genesis().clone(),
                tuning: committee::tuning(
                    Duration::from_millis(chain.block_time_ms + 2_000),
                    Duration::from_millis(chain.block_time_ms / 4),
                ),
                automaton: application,
                relay,
                reporter: marshal,
                strategy,
                critical_strategy: critical,
                blocker: oracle,
                partition_prefix: PARTITION_PREFIX.into(),
                page_cache: CacheRef::new(paged::page_size(16_384), NZUsize!(2)),
                mailbox_size: MAILBOX_SIZE,
            },
        )
        .await
        .expect("engine opens");
        let mut running = engine.start(Planes {
            data,
            consensus,
            certificates,
            resolver: engine_resolver,
        });
        running.ready().await.expect("engine ready");
        info!(p2p = %args.p2p, rpc = %args.rpc, "node started");
        let _ = running.join().await;
        error!("consensus engine stopped");
    });
}
