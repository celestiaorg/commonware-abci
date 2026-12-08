//! Consensus-agnostic ABCI layer.
//!
//! ABCI splits a blockchain into a *consensus engine* (orders blocks) and an *application*
//! (executes them). The application is the ABCI **server** (a Cosmos SDK chain started with
//! `--with-comet=false` listens on `tcp://...:26658`); the consensus engine is the ABCI
//! **client**. This crate implements everything a consensus engine written in Rust needs to
//! replace CometBFT, without depending on any particular consensus protocol:
//!
//! - [`client`]: the ABCI socket protocol (length-prefixed protobuf, CometBFT v0.38 wire format).
//! - [`genesis`]: CometBFT `genesis.json` / `priv_validator_key.json` parsing.
//! - [`driver`]: handshake (`Info`/`InitChain`), mempool (`CheckTx`), proposal hooks
//!   (`PrepareProposal`/`ProcessProposal`) and execution (`FinalizeBlock`/`Commit`).
//! - [`store`]: persistent block / tx / event index and validator-set history (redb).
//! - [`rpc`]: a CometBFT-compatible JSON-RPC + websocket server so existing tooling works.
//!
//! A consensus implementation only has to (1) pick transactions via
//! [`driver::Driver::build_proposal`] when it leads, and (2) hand finalized blocks, in order, to
//! [`driver::Driver::finalize`] (which runs the authoritative `ProcessProposal`). Validator-set
//! changes are exposed through [`driver::Driver::validators_at`]. See the `simplex` crate in this
//! repository for a complete example.

pub mod client;
pub mod driver;
pub mod genesis;
pub mod grpc;
pub mod light;
pub mod proto_wire;
pub mod query;
pub mod rpc;
pub mod store;

/// Protobuf types (CometBFT v0.38 ABCI, wire compatible with v0.38-v0.40 / Cosmos SDK v0.50+).
pub use tendermint_proto::v0_38 as proto;

pub use driver::{
    BlockRecord, ChainState, CommitVote, Config, DataCommitment, Driver, FinalizedBlock,
    Misbehavior, Proposal, ProposalContext, TxHash, Validator, tx_hash,
};
pub use genesis::{Genesis, NodeKey, ValidatorKey};
