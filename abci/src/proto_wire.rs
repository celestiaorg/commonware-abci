//! Minimal protobuf wire helpers for fields that `tendermint-proto` does not model (fields added
//! by CometBFT forks such as celestia-core, and celestia's `BlobTx` wrapper).

use bytes::Bytes;
use prost::{
    Message,
    encoding::{decode_varint, encode_varint},
};

const VARINT: u64 = 0;
const I64: u64 = 1;
const LEN: u64 = 2;
const I32: u64 = 5;

/// Iterator over the top-level fields of a protobuf message: `(field number, value)`. Stops at
/// the first malformed field.
pub struct Fields<'a> {
    buf: &'a [u8],
}

pub enum Value<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
    Fixed,
}

impl<'a> Iterator for Fields<'a> {
    type Item = (u32, Value<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let mut b = self.buf;
        let key = decode_varint(&mut b).ok()?;
        let field = (key >> 3) as u32;
        let value = match key & 7 {
            VARINT => Value::Varint(decode_varint(&mut b).ok()?),
            LEN => {
                let len = decode_varint(&mut b).ok()? as usize;
                if len > b.len() {
                    return None;
                }
                let (v, rest) = b.split_at(len);
                b = rest;
                Value::Bytes(v)
            }
            I64 if b.len() >= 8 => {
                b = &b[8..];
                Value::Fixed
            }
            I32 if b.len() >= 4 => {
                b = &b[4..];
                Value::Fixed
            }
            _ => return None,
        };
        self.buf = b;
        Some((field, value))
    }
}

pub fn fields(buf: &[u8]) -> Fields<'_> {
    Fields { buf }
}

/// The last occurrence of varint field `field`.
pub fn varint_field(buf: &[u8], field: u32) -> Option<u64> {
    fields(buf)
        .filter_map(|(f, v)| match v {
            Value::Varint(n) if f == field => Some(n),
            _ => None,
        })
        .last()
}

/// The last occurrence of length-delimited field `field`.
pub fn bytes_field(buf: &[u8], field: u32) -> Option<&[u8]> {
    fields(buf)
        .filter_map(|(f, v)| match v {
            Value::Bytes(b) if f == field => Some(b),
            _ => None,
        })
        .last()
}

/// A message consisting of exactly one length-delimited field (a `oneof` wrapper such as ABCI's
/// `Request`/`Response`): its field number and contents.
pub fn split_single_field(buf: &[u8]) -> Option<(u32, &[u8])> {
    let mut it = fields(buf);
    match (it.next(), it.next()) {
        (Some((f, Value::Bytes(b))), None) => Some((f, b)),
        _ => None,
    }
}

pub fn put_varint_field(out: &mut Vec<u8>, field: u32, v: u64) {
    encode_varint(((field as u64) << 3) | VARINT, out);
    encode_varint(v, out);
}

pub fn put_bytes_field(out: &mut Vec<u8>, field: u32, v: &[u8]) {
    encode_varint(((field as u64) << 3) | LEN, out);
    encode_varint(v.len() as u64, out);
    out.extend_from_slice(v);
}

/// celestia's `BlobTx` (`tendermint.types.BlobTx`): an SDK transaction plus the blobs it pays for.
#[derive(Clone, PartialEq, Message)]
struct BlobTx {
    #[prost(bytes = "bytes", tag = "1")]
    tx: Bytes,
    #[prost(message, repeated, tag = "2")]
    blobs: Vec<Blob>,
    #[prost(string, tag = "3")]
    type_id: String,
}

#[derive(Clone, PartialEq, Message)]
struct Blob {
    #[prost(bytes = "bytes", tag = "1")]
    namespace_id: Bytes,
}

/// `type_id` of a `BlobTx` (go-square `ProtoBlobTxTypeID`).
const BLOB_TX_TYPE_ID: &str = "BLOB";
/// go-square `share.NamespaceIDSize`.
const NAMESPACE_ID_SIZE: usize = 28;

/// The inner SDK transaction if `tx` is a celestia `BlobTx`, with celestia-core's exact rules
/// (`types.UnmarshalBlobTx`: type id, at least one blob, namespace id sizes).
pub fn unwrap_blob_tx(tx: &[u8]) -> Option<Bytes> {
    let b = BlobTx::decode(tx).ok()?;
    if b.type_id != BLOB_TX_TYPE_ID
        || b.blobs.is_empty()
        || b.blobs
            .iter()
            .any(|x| x.namespace_id.len() != NAMESPACE_ID_SIZE)
    {
        return None;
    }
    Some(b.tx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extension_roundtrip() {
        let mut m = Vec::new();
        put_varint_field(&mut m, 9, 4);
        put_bytes_field(&mut m, 10, &[7; 32]);
        assert_eq!(varint_field(&m, 9), Some(4));
        assert_eq!(bytes_field(&m, 10), Some(&[7u8; 32][..]));
        let mut w = Vec::new();
        put_bytes_field(&mut w, 17, &m);
        assert_eq!(split_single_field(&w), Some((17, &m[..])));
    }

    #[test]
    fn blob_tx() {
        let inner = Bytes::from_static(b"sdk tx");
        let ok = BlobTx {
            tx: inner.clone(),
            blobs: vec![Blob {
                namespace_id: Bytes::from(vec![0; NAMESPACE_ID_SIZE]),
            }],
            type_id: BLOB_TX_TYPE_ID.into(),
        };
        assert_eq!(unwrap_blob_tx(&ok.encode_to_vec()), Some(inner.clone()));
        let mut bad = ok.clone();
        bad.type_id = "X".into();
        assert_eq!(unwrap_blob_tx(&bad.encode_to_vec()), None);
        let mut bad = ok;
        bad.blobs.clear();
        assert_eq!(unwrap_blob_tx(&bad.encode_to_vec()), None);
        assert_eq!(unwrap_blob_tx(b"\x0a\x02hi"), None);
    }
}
