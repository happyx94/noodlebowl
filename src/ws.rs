use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use reqwest::header::{
    CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_VERSION, UPGRADE,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role};
use tokio_util::sync::CancellationToken;

use crate::client::Client;
use crate::error::{Error, Result};
use crate::events::Event;

pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const CLOSE_WAIT: Duration = Duration::from_secs(1);

/// An open websocket from [`Client::events`]. Call [`EventStream::next`] in a loop. Dropping it closes the
/// socket.
#[derive(Debug)]
pub struct EventStream {
    rx: mpsc::Receiver<Result<Event>>,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl Client {
    /// Opens the websocket for this client's id. Returns [`Error::WebSocketUnsupported`] when the server or a
    /// proxy refuses the upgrade.
    ///
    /// The server keeps one socket per client id: a second socket with the same id silently replaces the first,
    /// which then gets no more events. Open it once per client id. [`Client::run`] uses its own id, so it
    /// doesn't interfere. The server sends prompt events to the socket whose client id queued the prompt, so
    /// prompts queued with [`Client::queue_prompt`] on this client show up here.
    pub async fn events(&self) -> Result<EventStream> {
        self.events_as(&self.inner.client_id).await
    }

    pub(crate) async fn events_as(&self, socket_id: &str) -> Result<EventStream> {
        let url = self.url(&["ws"], &[("clientId", socket_id.to_string())])?;
        let key = generate_key();
        let req = self
            .request(Method::GET, url)
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_VERSION, "13")
            .header(SEC_WEBSOCKET_KEY, &key);
        let handshake = async {
            let resp = req.send().await?;
            if resp.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
                return Err(Error::WebSocketUnsupported {
                    status: resp.status().as_u16(),
                });
            }
            let accept = resp.headers().get(SEC_WEBSOCKET_ACCEPT).cloned();
            if accept.as_ref().map(|v| v.as_bytes())
                != Some(derive_accept_key(key.as_bytes()).as_bytes())
            {
                return Err(Error::UnexpectedResponse(
                    "websocket upgrade has a wrong Sec-WebSocket-Accept".into(),
                ));
            }
            let io = resp.upgrade().await?;
            Ok(WebSocketStream::from_raw_socket(io, Role::Client, None).await)
        };
        let ws = tokio::time::timeout(CONNECT_TIMEOUT, handshake)
            .await
            .map_err(|_| Error::Timeout("websocket handshake"))??;
        let (tx, rx) = mpsc::channel(64);
        let stop = CancellationToken::new();
        let task = tokio::spawn(pump(ws, tx, stop.clone()));
        Ok(EventStream {
            rx,
            stop,
            task: Some(task),
        })
    }
}

async fn pump<S>(
    mut ws: WebSocketStream<S>,
    tx: mpsc::Sender<Result<Event>>,
    stop: CancellationToken,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut ping =
        tokio::time::interval_at(tokio::time::Instant::now() + PING_INTERVAL, PING_INTERVAL);
    loop {
        let ev = tokio::select! {
            _ = stop.cancelled() => {
                let _ = tokio::time::timeout(CLOSE_WAIT, ws.close(None)).await;
                return;
            }
            _ = ping.tick() => {
                if let Err(e) = ws.send(Message::Ping(Default::default())).await {
                    let _ = tx.send(Err(Error::WebSocket(e))).await;
                    return;
                }
                continue;
            }
            msg = ws.next() => match msg {
                None => return,
                Some(Ok(Message::Text(t))) => match Event::from_text(t.as_str()) {
                    Some(ev) => Ok(ev),
                    None => continue,
                },
                Some(Ok(Message::Binary(b))) => Ok(Event::from_binary(&b)),
                Some(Ok(_)) => continue,
                Some(Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed)) => return,
                Some(Err(e)) => Err(Error::WebSocket(e)),
            },
        };
        let broken = ev.is_err();
        tokio::select! {
            _ = stop.cancelled() => {
                let _ = tokio::time::timeout(CLOSE_WAIT, ws.close(None)).await;
                return;
            }
            r = tx.send(ev) => if r.is_err() { return },
        }
        if broken {
            return;
        }
    }
}

impl EventStream {
    /// Waits for the next event. Returns `Ok(None)` when the server closed the socket, an error when the
    /// connection broke, and [`Error::StreamClosed`] after [`EventStream::close`].
    pub async fn next(&mut self) -> Result<Option<Event>> {
        if self.stop.is_cancelled() {
            return Err(Error::StreamClosed);
        }
        match self.rx.recv().await {
            Some(r) => r.map(Some),
            None if self.stop.is_cancelled() => Err(Error::StreamClosed),
            None => Ok(None),
        }
    }

    /// Closes the socket, waiting up to about a second for the close frame to go out. Safe to call more than
    /// once.
    pub async fn close(&mut self) {
        self.stop.cancel();
        if let Some(t) = self.task.take() {
            let _ = t.await;
        }
    }
}

impl Drop for EventStream {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
