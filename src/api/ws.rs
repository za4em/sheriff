use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::IntoResponse,
    routing::get,
};
use serde::Serialize;

use super::tenant::Tenant;
use crate::{
    app::App,
    core::{
        Engine,
        engine::{SocketNotice, SocketSender},
        messages::IncomingMessage,
    },
    error::AppError,
    metrics::Metrics,
};

pub(crate) fn routes() -> Router<App> {
    Router::new().route("/v1/stream", get(stream))
}

async fn stream(
    Tenant { id }: Tenant,
    State(app): State<App>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let engine = app.engine.clone();
    let metrics = app.metrics.clone();
    ws.on_upgrade(move |socket| session(socket, engine, metrics, id))
}

async fn session(mut socket: WebSocket, engine: Engine, metrics: Metrics, tenant_id: String) {
    tracing::info!(tenant = %tenant_id, "websocket connected");
    let _connection = OpenConnection::open(metrics);
    let (reply, mut decisions) = SocketSender::channel();
    loop {
        tokio::select! {
            // A full buffer closes the socket before another notice is forwarded.
            biased;
            _ = reply.close_requested() => break,
            frame = socket.recv() => {
                if !read_frame(&mut socket, &engine, &tenant_id, &reply, frame).await {
                    break;
                }
            }
            decision = decisions.recv() => {
                if !forward_decision(&mut socket, decision).await {
                    break;
                }
            }
        }
    }
}

async fn read_frame(
    socket: &mut WebSocket,
    engine: &Engine,
    tenant_id: &str,
    reply: &SocketSender,
    frame: Option<Result<Message, axum::Error>>,
) -> bool {
    let Some(frame) = frame else {
        return false;
    };
    let frame = match frame {
        Ok(frame) => frame,
        Err(err) => {
            tracing::debug!(error = %err, "websocket closed");
            return false;
        }
    };
    handle_frame(socket, engine, tenant_id, reply, frame).await
}

async fn forward_decision(socket: &mut WebSocket, notice: Option<SocketNotice>) -> bool {
    match notice {
        None => false,
        Some(SocketNotice::Decision(decision)) => send_json(socket, &decision).await,
        Some(SocketNotice::Unreadable) => send_text(socket, &unreadable_body()).await,
    }
}

async fn handle_frame(
    socket: &mut WebSocket,
    engine: &Engine,
    tenant_id: &str,
    reply: &SocketSender,
    frame: Message,
) -> bool {
    match frame {
        Message::Text(text) => match serde_json::from_str::<Vec<IncomingMessage>>(text.as_str()) {
            Ok(messages) => match engine
                .submit(tenant_id, messages, Some(reply.clone()))
                .await
            {
                Ok(()) => true,
                Err(err) => send_error(socket, &err).await,
            },
            Err(_) => send_error(socket, &AppError::InvalidMessage).await,
        },
        Message::Binary(_) => send_error(socket, &AppError::InvalidMessage).await,
        Message::Close(_) => false,
        Message::Ping(_) | Message::Pong(_) => true,
    }
}

struct OpenConnection(Metrics);

impl OpenConnection {
    fn open(metrics: Metrics) -> Self {
        metrics.open_websocket();
        Self(metrics)
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        self.0.close_websocket();
    }
}

#[derive(Serialize)]
struct SocketError<'a> {
    error: &'a str,
}

fn unreadable_body() -> String {
    let message = AppError::Database {
        action: "reading a decision",
    }
    .to_string();
    encode(&SocketError { error: &message })
}

async fn send_error(socket: &mut WebSocket, err: &AppError) -> bool {
    let message = err.to_string();
    send_json(socket, &SocketError { error: &message }).await
}

async fn send_json(socket: &mut WebSocket, body: &impl Serialize) -> bool {
    send_text(socket, &encode(body)).await
}

async fn send_text(socket: &mut WebSocket, body: &str) -> bool {
    socket
        .send(Message::Text(body.to_owned().into()))
        .await
        .is_ok()
}

fn encode(body: &impl Serialize) -> String {
    serde_json::to_string(body)
        .unwrap_or_else(|_| r#"{"error":"The decision could not be encoded."}"#.to_owned())
}

#[cfg(test)]
mod tests {
    use super::unreadable_body;

    #[test]
    fn an_unreadable_decision_is_an_error_frame() {
        assert_eq!(
            unreadable_body(),
            r#"{"error":"The database failed while reading a decision."}"#
        );
    }
}
