//! Minimal mempool gossip: transactions accepted from local RPC clients are pushed to every peer,
//! which admit them through their own `CheckTx`. Relayed transactions are not re-gossiped (all
//! validators are directly connected), so there is no flooding.

use bytes::Bytes;
use commonware_abci::Driver;
use commonware_cryptography::ed25519;
use commonware_p2p::{Receiver, Recipients, Sender};
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, warn};

pub fn start<S, R>(driver: Driver, (mut sender, mut receiver): (S, R))
where
    S: Sender<PublicKey = ed25519::PublicKey>,
    R: Receiver<PublicKey = ed25519::PublicKey>,
{
    // Outbound
    let mut local = driver.subscribe_gossip();
    tokio::spawn(async move {
        loop {
            match local.recv().await {
                Ok(tx) => {
                    let sent = sender.send(Recipients::All, tx, false);
                    debug!(peers = sent.len(), "gossiped tx");
                }
                Err(RecvError::Lagged(n)) => warn!(n, "mempool gossip lagged"),
                Err(RecvError::Closed) => return,
            }
        }
    });

    // Inbound
    tokio::spawn(async move {
        loop {
            let (peer, msg) = match receiver.recv().await {
                Ok(m) => m,
                Err(err) => {
                    warn!(?err, "mempool receiver closed");
                    return;
                }
            };
            let tx = Bytes::copy_from_slice(msg.as_ref());
            match driver.receive_tx(tx).await {
                Ok(res) if res.code != 0 => {
                    debug!(?peer, log = res.log, "peer tx rejected by CheckTx")
                }
                Ok(_) => {}
                Err(err) => debug!(?peer, %err, "peer tx not admitted"),
            }
        }
    });
}
