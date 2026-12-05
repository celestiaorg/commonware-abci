//! `abci-simplex`: run Commonware simplex consensus in front of an ABCI application.
//!
//! ```text
//!  +-------------------- abci-simplex (Rust) --------------------+        +---- simd (Go) ----+
//!  | orchestrator: one simplex engine per epoch (votes/certs)     |        |                   |
//!  |        |                                                     |  ABCI  |                   |
//!  | marshal (blocks, backfill) --finalized--> Finalizer --------------->  |  Cosmos SDK app   |
//!  |   App (propose/verify)                                       | socket |  (--with-comet=   |
//!  |        \______ commonware-abci Driver (mempool, index, RPC) -------->  |   false)          |
//!  +--------------------------------------------------------------+        +-------------------+
//! ```

mod application;
mod block;
mod epochs;
mod mempool;

use application::{App, Executor, Finalizer};
use block::{Block, MAX_BLOCK_BYTES, MAX_TX_BYTES, MAX_TXS, MAX_VALIDATORS, Scheme};
use clap::Parser;
use commonware_abci::{Config as DriverConfig, Driver, Genesis, ValidatorKey, rpc};
use commonware_broadcast::buffered;
use commonware_codec::DecodeExt as _;
use commonware_consensus::{
    marshal::{
        self,
        core::Actor as MarshalActor,
        resolver::p2p as marshal_resolver,
        standard::{Inline, Standard},
    },
    simplex,
    types::{Epoch, Epocher as _, FixedEpocher, Height, ViewDelta},
};
use commonware_cryptography::{
    ChaCha20Poly1305, Digested, Digestible, Signer as _, certificate::Verifier as _, ed25519,
    sha256,
};
use commonware_p2p::{authenticated::discovery, max_message_size};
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
use epochs::{Epochs, Orchestrator, SimplexParams};
use std::{
    net::SocketAddr,
    num::{NonZeroU64, NonZeroUsize},
    path::PathBuf,
    str::FromStr,
    time::Duration,
};
use tracing::{error, info};

const NAMESPACE: &[u8] = b"_COMMONWARE_ABCI_SIMPLEX_";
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

#[derive(Parser, Debug)]
#[command(
    about = "Commonware simplex consensus driving an ABCI application (e.g. a Cosmos SDK chain)"
)]
struct Args {
    /// CometBFT-style home directory (reads config/genesis.json and config/priv_validator_key.json).
    #[arg(long)]
    home: PathBuf,
    /// ABCI application address.
    #[arg(long, default_value = "tcp://127.0.0.1:26658")]
    abci: String,
    /// Directory for consensus storage and the block index (default: <home>/simplex).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// P2P listen/dial address.
    #[arg(long, default_value = "127.0.0.1:3000")]
    p2p: SocketAddr,
    /// Bootstrap peers as <hex ed25519 pubkey>@<ip:port> (comma separated).
    #[arg(long, value_delimiter = ',')]
    bootstrappers: Vec<String>,
    /// Keys (hex) of non-validator nodes allowed to connect and follow the chain (full nodes and
    /// future validators). Must be configured consistently across the network.
    #[arg(long, value_delimiter = ',')]
    observers: Vec<String>,
    /// CometBFT-compatible RPC listen address.
    #[arg(long, default_value = "127.0.0.1:26657")]
    rpc: SocketAddr,
    /// Minimum interval between blocks (ms).
    #[arg(long, default_value_t = 1000)]
    block_time_ms: u64,
    /// Blocks per epoch. Validator-set changes take effect at epoch boundaries. Must be the same
    /// on every node.
    #[arg(long, default_value_t = 100)]
    epoch_length: u64,
    /// Node name reported over RPC.
    #[arg(long, default_value = "abci-simplex")]
    moniker: String,
    /// Print this node's ed25519 public key (hex) and exit.
    #[arg(long)]
    show_key: bool,
}

fn decode_key(hex_key: &str) -> ed25519::PublicKey {
    ed25519::PublicKey::decode(bytes::Bytes::from(
        hex::decode(hex_key.trim()).expect("key must be hex"),
    ))
    .expect("invalid ed25519 public key")
}

fn main() {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,commonware_p2p=warn,commonware_broadcast=warn".into()),
        )
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let key = ValidatorKey::load(&args.home.join("config/priv_validator_key.json"))
        .expect("failed to load validator key");
    if args.show_key {
        println!("{}", hex::encode(key.public_key));
        return;
    }
    let genesis =
        Genesis::load(&args.home.join("config/genesis.json")).expect("failed to load genesis");
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(|| args.home.join("simplex"));
    std::fs::create_dir_all(&data_dir).expect("failed to create data dir");

    let signer = ed25519::PrivateKey::decode(bytes::Bytes::copy_from_slice(&key.seed))
        .expect("invalid ed25519 seed");
    assert_eq!(
        signer.public_key().as_ref(),
        &key.public_key[..],
        "priv_validator_key.json is inconsistent"
    );
    info!(
        public_key = hex::encode(key.public_key),
        chain_id = genesis.chain_id,
        "loaded node key"
    );

    let bootstrappers: Vec<_> = args
        .bootstrappers
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (pk, addr) = s
                .split_once('@')
                .expect("bootstrapper must be <pubkey>@<addr>");
            let addr = SocketAddr::from_str(addr).expect("bootstrapper address");
            (decode_key(pk), addr.into())
        })
        .collect();
    let observers = Set::from_iter_dedup(
        args.observers
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| decode_key(s)),
    );

    let runtime_cfg = cw_tokio::Config::new().with_storage_directory(data_dir.join("storage"));
    let executor = cw_tokio::Runner::new(runtime_cfg);
    executor.start(async move |context| {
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
        })
        .await
        .expect("failed to connect to ABCI application");
        {
            let driver = driver.clone();
            let cfg = rpc::Config {
                listen: args.rpc,
                moniker: args.moniker.clone(),
                validator: Some(key.public_key),
                version: format!("commonware-abci-simplex/{}", env!("CARGO_PKG_VERSION")),
            };
            tokio::spawn(async move {
                if let Err(err) = rpc::serve(driver, cfg).await {
                    error!(?err, "RPC server failed");
                }
            });
        }

        // ---- Epochs ---------------------------------------------------------------------------
        let namespace = union(NAMESPACE, genesis.chain_id.as_bytes());
        let epocher = FixedEpocher::new(NonZeroU64::new(args.epoch_length).expect("epoch length"));
        let epochs = Epochs::new(
            driver.clone(),
            namespace.clone(),
            signer.clone(),
            epocher.clone(),
        );
        let offset = genesis.initial_height - 1;
        let executed = Height::new((driver.state().height - offset).max(0) as u64);
        // Every epoch whose boundary the app has executed (needed to verify old certificates).
        let current = epochs.epoch_of(executed.next());
        for e in 0..=current.get() {
            epochs.ensure(Epoch::new(e)).expect("register epoch");
        }

        // ---- P2P ------------------------------------------------------------------------------
        let n = MAX_VALIDATORS as u32;
        let consensus_payload = simplex::max_payload_size::<Scheme, sha256::Digest>(n);
        let marshal_payload = marshal::max_payload_size::<Standard<Block>, Scheme>(n, &());
        let p2p_cfg = discovery::Config::local(
            Cups::<_, ChaCha20Poly1305>::new(
                Sake {
                    signer: signer.clone(),
                    synchrony_bound: Duration::from_secs(5),
                    max_handshake_age: Duration::from_secs(10),
                    version: sake::Version::V1,
                },
                cups::Version::V1,
            ),
            &union(&namespace, b"_P2P"),
            args.p2p,
            args.p2p,
            bootstrappers,
            NZUsize!(MAX_VALIDATORS + 64),
            max_message_size([consensus_payload, marshal_payload]),
            MAILBOX_SIZE,
        );
        let (mut network, oracle) = discovery::Network::new(context.child("network"), p2p_cfg);
        let fast = Quota::per_second(NZU32!(1_000));
        let slow = Quota::per_second(NZU32!(100));
        let votes = network.register(VOTES, fast);
        let certificates = network.register(CERTIFICATES, fast);
        let resolver_net = network.register(RESOLVER, slow);
        let broadcast_net = network.register(BROADCAST, slow);
        let backfill_net = network.register(BACKFILL, slow);
        let mempool_net = network.register(MEMPOOL, fast);
        let network_handle = network.start();
        mempool::start(driver.clone(), mempool_net);

        // ---- Block dissemination + backfill (marshal) -----------------------------------------
        let page_cache = CacheRef::new(NZU16!(16_384), NZUsize!(10_000));
        let (broadcast_engine, buffer) = buffered::Engine::new(
            context.child("broadcast"),
            buffered::Config {
                public_key: signer.public_key(),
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
                public_key: signer.public_key(),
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

        info!("initializing archives");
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
        let genesis_block = Digested::precomputed(genesis_block, genesis_digest);

        let (marshal_actor, marshal_mailbox, _floor) = MarshalActor::init(
            context.child("marshal"),
            finalizations_by_height,
            finalized_blocks,
            marshal::Config {
                provider: epochs.clone(),
                epocher: epocher.clone(),
                start: marshal::Start::Genesis(genesis_block),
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

        // ---- Execution ------------------------------------------------------------------------
        info!("marshal initialized");
        let (finalizer, finalized) = Finalizer::new();
        let marshal_handle = marshal_actor.start(finalizer, buffer, resolver);
        let executor = Executor::new(driver.clone(), epochs.clone());
        // If the app lost state (e.g. restored from an older backup), catch it up from marshal's
        // archive before resuming consensus.
        executor
            .replay(&marshal_mailbox)
            .await
            .expect("failed to replay finalized blocks");
        info!("replay complete");
        let executed = Height::new((driver.state().height - offset).max(0) as u64);
        let start_epoch = epochs.epoch_of(executed.next());
        for e in 0..=start_epoch.get() {
            epochs.ensure(Epoch::new(e)).expect("register epoch");
        }
        let (enter_tx, enter_rx) = tokio::sync::mpsc::unbounded_channel();
        Finalizer::run(executor, finalized, enter_tx);

        // ---- Consensus ------------------------------------------------------------------------
        let app = App::new(
            driver.clone(),
            marshal_mailbox.clone(),
            epochs.clone(),
            Duration::from_millis(args.block_time_ms),
            Duration::from_millis(500),
        );
        let inline = Inline::new(
            context.child("inline"),
            app,
            marshal_mailbox.clone(),
            epocher.clone(),
        );
        let orchestrator = Orchestrator {
            context: context.child("consensus"),
            epochs: epochs.clone(),
            oracle: oracle.clone(),
            marshal: marshal_mailbox.clone(),
            application: inline,
            params: SimplexParams {
                block_time: Duration::from_millis(args.block_time_ms),
                mailbox_size: MAILBOX_SIZE,
                io_buffer: IO_BUFFER,
                page_cache,
            },
            observers,
            genesis: genesis_digest,
        };
        let orchestrator_handle =
            orchestrator.start(start_epoch, enter_rx, votes, certificates, resolver_net);
        info!(
            p2p = %args.p2p,
            rpc = %args.rpc,
            epoch = %start_epoch,
            epoch_length = args.epoch_length,
            last_in_epoch = epocher.last(start_epoch).map(|h| h.get() as i64 + offset),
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
