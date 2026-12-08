//! Socket ABCI client.
//!
//! In ABCI the *application* (e.g. a Cosmos SDK chain started with `--with-comet=false`) is the
//! server and the *consensus engine* is the client. This module implements the CometBFT socket
//! protocol: every message is a protobuf `Request`/`Response` prefixed with its length encoded as
//! an unsigned varint. The Go server buffers responses and only flushes its socket when it
//! receives a `Flush` request, so every call is followed by a `Flush`.

use crate::proto::abci::{
    self as pb, Request, Response, request::Value as Req, response::Value as Res,
};
use crate::{driver::DataCommitment, proto_wire};
use anyhow::{Context as _, anyhow, bail};
use bytes::{Bytes, BytesMut};
use prost::Message;
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter},
    sync::Mutex,
};
use tracing::{debug, info, warn};

type Reader = BufReader<Box<dyn AsyncRead + Send + Unpin>>;
type Writer = BufWriter<Box<dyn AsyncWrite + Send + Unpin>>;

/// Maximum size of a single ABCI message we are willing to read (CometBFT uses 100MB).
const MAX_MESSAGE_SIZE: usize = 100 * 1024 * 1024;

struct Conn {
    reader: Reader,
    writer: Writer,
    buf: BytesMut,
}

/// A single ABCI connection. Calls are serialized (ABCI is a strictly ordered protocol).
pub struct Client {
    name: &'static str,
    conn: Mutex<Conn>,
}

impl Client {
    /// Connect to `addr` (`tcp://host:port`, `host:port` or `unix:///path`), retrying until the
    /// application is reachable or `timeout` expires.
    pub async fn connect(
        name: &'static str,
        addr: &str,
        timeout: Duration,
    ) -> anyhow::Result<Self> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut logged = false;
        loop {
            match Self::dial(addr).await {
                Ok((reader, writer)) => {
                    let client = Self {
                        name,
                        conn: Mutex::new(Conn {
                            reader: BufReader::new(reader),
                            writer: BufWriter::new(writer),
                            buf: BytesMut::with_capacity(64 * 1024),
                        }),
                    };
                    let echo = client.echo("commonware-abci").await?;
                    debug!(conn = name, echo, "connected to ABCI application");
                    return Ok(client);
                }
                Err(err) => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(err.context(format!("failed to connect to ABCI app at {addr}")));
                    }
                    if !logged {
                        info!(conn = name, addr, "waiting for ABCI application");
                        logged = true;
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }

    #[allow(clippy::type_complexity)]
    async fn dial(
        addr: &str,
    ) -> anyhow::Result<(
        Box<dyn AsyncRead + Send + Unpin>,
        Box<dyn AsyncWrite + Send + Unpin>,
    )> {
        if let Some(path) = addr.strip_prefix("unix://") {
            #[cfg(unix)]
            {
                let stream = tokio::net::UnixStream::connect(path).await?;
                let (r, w) = stream.into_split();
                return Ok((Box::new(r), Box::new(w)));
            }
            #[cfg(not(unix))]
            bail!("unix sockets unsupported: {path}");
        }
        let hostport = addr.strip_prefix("tcp://").unwrap_or(addr);
        let stream = tokio::net::TcpStream::connect(hostport).await?;
        stream.set_nodelay(true)?;
        let (r, w) = stream.into_split();
        Ok((Box::new(r), Box::new(w)))
    }

    /// Send a request and wait for its response.
    pub async fn call(&self, req: Req) -> anyhow::Result<Res> {
        self.call_ext(req, &[]).await.map(|(res, _)| res)
    }

    /// Send a request with `extension` (raw protobuf fields) appended to the inner request
    /// message, and return the response together with the raw bytes of the inner response
    /// message. Used for fields of CometBFT forks (e.g. celestia-core) that `tendermint-proto`
    /// does not model.
    pub async fn call_ext(&self, req: Req, extension: &[u8]) -> anyhow::Result<(Res, Bytes)> {
        let mut conn = self.conn.lock().await;
        let conn = &mut *conn;
        let kind = request_name(&req);

        // Write request + flush
        let mut out = Vec::new();
        if extension.is_empty() {
            Request { value: Some(req) }.encode_length_delimited(&mut out)?;
        } else {
            let mut wrapped = Request { value: Some(req) }.encode_to_vec();
            let (field, inner) = proto_wire::split_single_field(&wrapped)
                .ok_or_else(|| anyhow!("cannot extend {kind} request"))?;
            let mut msg = inner.to_vec();
            msg.extend_from_slice(extension);
            wrapped.clear();
            proto_wire::put_bytes_field(&mut wrapped, field, &msg);
            prost::encoding::encode_varint(wrapped.len() as u64, &mut out);
            out.extend_from_slice(&wrapped);
        }
        Request {
            value: Some(Req::Flush(pb::RequestFlush {})),
        }
        .encode_length_delimited(&mut out)?;
        conn.writer.write_all(&out).await?;
        conn.writer.flush().await?;

        // Read response, then the flush response
        let (res, raw) = read_response(&mut conn.reader, &mut conn.buf).await?;
        let raw = proto_wire::split_single_field(&raw)
            .map(|(_, inner)| raw.slice_ref(inner))
            .unwrap_or_default();
        let res = match res.value {
            Some(Res::Exception(e)) => bail!("ABCI {} exception on {kind}: {}", self.name, e.error),
            Some(v) => v,
            None => bail!("ABCI {}: empty response to {kind}", self.name),
        };
        let (flush, _) = read_response(&mut conn.reader, &mut conn.buf).await?;
        if !matches!(flush.value, Some(Res::Flush(_))) {
            warn!(
                conn = self.name,
                "expected flush response, got {:?}", flush.value
            );
        }
        Ok((res, raw))
    }

    pub async fn echo(&self, message: &str) -> anyhow::Result<String> {
        match self
            .call(Req::Echo(pb::RequestEcho {
                message: message.to_string(),
            }))
            .await?
        {
            Res::Echo(r) => Ok(r.message),
            other => Err(unexpected("echo", other)),
        }
    }

    pub async fn info(&self, req: pb::RequestInfo) -> anyhow::Result<pb::ResponseInfo> {
        match self.call(Req::Info(req)).await? {
            Res::Info(r) => Ok(r),
            other => Err(unexpected("info", other)),
        }
    }

    pub async fn init_chain(
        &self,
        req: pb::RequestInitChain,
    ) -> anyhow::Result<pb::ResponseInitChain> {
        match self.call(Req::InitChain(req)).await? {
            Res::InitChain(r) => Ok(r),
            other => Err(unexpected("init_chain", other)),
        }
    }

    pub async fn query(&self, req: pb::RequestQuery) -> anyhow::Result<pb::ResponseQuery> {
        match self.call(Req::Query(req)).await? {
            Res::Query(r) => Ok(r),
            other => Err(unexpected("query", other)),
        }
    }

    pub async fn check_tx(&self, req: pb::RequestCheckTx) -> anyhow::Result<pb::ResponseCheckTx> {
        match self.call(Req::CheckTx(req)).await? {
            Res::CheckTx(r) => Ok(r),
            other => Err(unexpected("check_tx", other)),
        }
    }

    /// `PrepareProposal`, also returning the data commitment of celestia-core's extension
    /// (`ResponsePrepareProposal.square_size = 2`, `.data_root_hash = 3`) if the app set one.
    pub async fn prepare_proposal(
        &self,
        req: pb::RequestPrepareProposal,
    ) -> anyhow::Result<(pb::ResponsePrepareProposal, Option<DataCommitment>)> {
        match self.call_ext(Req::PrepareProposal(req), &[]).await? {
            (Res::PrepareProposal(r), raw) => {
                let square_size = proto_wire::varint_field(&raw, 2).unwrap_or(0);
                let data_root = proto_wire::bytes_field(&raw, 3).unwrap_or_default();
                let data = (!data_root.is_empty()).then(|| DataCommitment {
                    square_size,
                    data_root: Bytes::copy_from_slice(data_root),
                });
                Ok((r, data))
            }
            (other, _) => Err(unexpected("prepare_proposal", other)),
        }
    }

    /// `ProcessProposal`, passing `data` as celestia-core's extension fields
    /// (`RequestProcessProposal.square_size = 9`, `.data_root_hash = 10`).
    pub async fn process_proposal(
        &self,
        req: pb::RequestProcessProposal,
        data: Option<&DataCommitment>,
    ) -> anyhow::Result<pb::ResponseProcessProposal> {
        let mut ext = Vec::new();
        if let Some(d) = data {
            proto_wire::put_varint_field(&mut ext, 9, d.square_size);
            proto_wire::put_bytes_field(&mut ext, 10, &d.data_root);
        }
        match self.call_ext(Req::ProcessProposal(req), &ext).await? {
            (Res::ProcessProposal(r), _) => Ok(r),
            (other, _) => Err(unexpected("process_proposal", other)),
        }
    }

    pub async fn finalize_block(
        &self,
        req: pb::RequestFinalizeBlock,
    ) -> anyhow::Result<pb::ResponseFinalizeBlock> {
        match self.call(Req::FinalizeBlock(req)).await? {
            Res::FinalizeBlock(r) => Ok(r),
            other => Err(unexpected("finalize_block", other)),
        }
    }

    pub async fn list_snapshots(&self) -> anyhow::Result<pb::ResponseListSnapshots> {
        match self
            .call(Req::ListSnapshots(pb::RequestListSnapshots {}))
            .await?
        {
            Res::ListSnapshots(r) => Ok(r),
            other => Err(unexpected("list_snapshots", other)),
        }
    }

    pub async fn offer_snapshot(
        &self,
        req: pb::RequestOfferSnapshot,
    ) -> anyhow::Result<pb::ResponseOfferSnapshot> {
        match self.call(Req::OfferSnapshot(req)).await? {
            Res::OfferSnapshot(r) => Ok(r),
            other => Err(unexpected("offer_snapshot", other)),
        }
    }

    pub async fn load_snapshot_chunk(
        &self,
        req: pb::RequestLoadSnapshotChunk,
    ) -> anyhow::Result<pb::ResponseLoadSnapshotChunk> {
        match self.call(Req::LoadSnapshotChunk(req)).await? {
            Res::LoadSnapshotChunk(r) => Ok(r),
            other => Err(unexpected("load_snapshot_chunk", other)),
        }
    }

    pub async fn apply_snapshot_chunk(
        &self,
        req: pb::RequestApplySnapshotChunk,
    ) -> anyhow::Result<pb::ResponseApplySnapshotChunk> {
        match self.call(Req::ApplySnapshotChunk(req)).await? {
            Res::ApplySnapshotChunk(r) => Ok(r),
            other => Err(unexpected("apply_snapshot_chunk", other)),
        }
    }

    pub async fn commit(&self) -> anyhow::Result<pb::ResponseCommit> {
        match self.call(Req::Commit(pb::RequestCommit {})).await? {
            Res::Commit(r) => Ok(r),
            other => Err(unexpected("commit", other)),
        }
    }
}

async fn read_response(
    reader: &mut Reader,
    buf: &mut BytesMut,
) -> anyhow::Result<(Response, Bytes)> {
    // Read uvarint length
    let mut len: u64 = 0;
    let mut shift = 0;
    loop {
        let byte = reader
            .read_u8()
            .await
            .context("ABCI connection closed while reading length")?;
        len |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            bail!("invalid varint length prefix");
        }
    }
    let len = len as usize;
    if len > MAX_MESSAGE_SIZE {
        bail!("ABCI message too large: {len}");
    }
    buf.clear();
    buf.resize(len, 0);
    reader.read_exact(&mut buf[..]).await?;
    let raw = buf.split().freeze();
    let res = Response::decode(raw.clone())?;
    Ok((res, raw))
}

fn unexpected(what: &str, got: Res) -> anyhow::Error {
    anyhow!("unexpected ABCI response to {what}: {got:?}")
}

fn request_name(req: &Req) -> &'static str {
    match req {
        Req::Echo(_) => "echo",
        Req::Flush(_) => "flush",
        Req::Info(_) => "info",
        Req::InitChain(_) => "init_chain",
        Req::Query(_) => "query",
        Req::CheckTx(_) => "check_tx",
        Req::Commit(_) => "commit",
        Req::PrepareProposal(_) => "prepare_proposal",
        Req::ProcessProposal(_) => "process_proposal",
        Req::FinalizeBlock(_) => "finalize_block",
        Req::ExtendVote(_) => "extend_vote",
        Req::VerifyVoteExtension(_) => "verify_vote_extension",
        _ => "snapshot",
    }
}
