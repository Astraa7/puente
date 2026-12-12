use std::{env, net::SocketAddr, sync::Arc};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::StatusCode,
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use dashmap::{mapref::entry::Entry, DashMap};
use futures_util::{stream::SplitStream, SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tower_http::services::ServeDir;

/// Cola acotada por conexión: si el receptor va lento, el servidor deja de leer
/// del emisor y la contrapresión llega por TCP hasta `ws.bufferedAmount`.
const QUEUE_CAP: usize = 32;

struct Room {
    sender: mpsc::Sender<Message>,
    receiver: Option<mpsc::Sender<Message>>,
    meta: Option<String>,
}

type Rooms = Arc<DashMap<String, Room>>;

#[derive(Deserialize)]
struct WsQuery {
    role: String,
}

fn ctl(t: &str) -> Message {
    Message::Text(format!("{{\"type\":\"{t}\"}}"))
}

fn err(reason: &str) -> Message {
    Message::Text(format!("{{\"type\":\"ERROR\",\"reason\":\"{reason}\"}}"))
}

fn valid_id(id: &str) -> bool {
    (8..=64).contains(&id.len()) && id.chars().all(|c| c.is_ascii_alphanumeric())
}

async fn page() -> Response {
    match tokio::fs::read_to_string("static/index.html").await {
        Ok(html) => Html(html).into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "index.html no encontrado").into_response(),
    }
}

async fn share_page(Path(id): Path<String>, State(rooms): State<Rooms>) -> Response {
    if valid_id(&id) && rooms.contains_key(&id) {
        page().await
    } else {
        (
            StatusCode::NOT_FOUND,
            Html("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>\
                  <title>Enlace expirado</title>\
                  <body style='font-family:system-ui;max-width:32rem;margin:20vh auto;padding:0 1rem'>\
                  <h1>Este enlace ya no existe</h1>\
                  <p>El emisor cerró su pestaña o el enlace nunca existió. Pídele que envíe el archivo de nuevo.</p>\
                  <p><a href='/'>Enviar un archivo</a></p>"),
        )
            .into_response()
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(id): Path<String>,
    Query(q): Query<WsQuery>,
    State(rooms): State<Rooms>,
) -> Response {
    if !valid_id(&id) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let is_sender = match q.role.as_str() {
        "sender" => true,
        "receiver" => false,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    ws.on_upgrade(move |socket| handle_socket(socket, id, is_sender, rooms))
}

async fn handle_socket(socket: WebSocket, id: String, is_sender: bool, rooms: Rooms) {
    let (mut sink, stream) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Message>(QUEUE_CAP);

    // Tarea de escritura: termina (y cierra el socket) cuando se sueltan todos los `tx`.
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
        let _ = sink.close().await;
    });

    if is_sender {
        run_sender(stream, tx, &id, &rooms).await;
    } else {
        run_receiver(stream, tx, &id, &rooms).await;
    }
    let _ = writer.await;
}

async fn run_sender(mut stream: SplitStream<WebSocket>, tx: mpsc::Sender<Message>, id: &str, rooms: &Rooms) {
    match rooms.entry(id.to_string()) {
        Entry::Occupied(_) => {
            let _ = tx.try_send(err("occupied"));
            return;
        }
        Entry::Vacant(v) => {
            v.insert(Room { sender: tx, receiver: None, meta: None });
        }
    }

    while let Some(Ok(msg)) = stream.next().await {
        match msg {
            Message::Text(t) => {
                let is_meta = serde_json::from_str::<serde_json::Value>(&t)
                    .map(|v| v["type"] == "META")
                    .unwrap_or(false);
                if is_meta {
                    if let Some(mut room) = rooms.get_mut(id) {
                        room.meta = Some(t.clone());
                    }
                }
                forward_to_receiver(rooms, id, Message::Text(t)).await;
            }
            Message::Binary(b) => forward_to_receiver(rooms, id, Message::Binary(b)).await,
            Message::Close(_) => break,
            _ => {}
        }
    }

    // El emisor se fue: la sala desaparece al instante.
    if let Some((_, room)) = rooms.remove(id) {
        if let Some(r) = room.receiver {
            tokio::spawn(async move {
                let _ = r.send(ctl("ABORT")).await;
            });
        }
    }
}

async fn forward_to_receiver(rooms: &Rooms, id: &str, msg: Message) {
    let target = rooms.get(id).and_then(|r| r.receiver.clone());
    if let Some(r) = target {
        let _ = r.send(msg).await; // espera si la cola está llena (contrapresión)
    }
}

async fn run_receiver(mut stream: SplitStream<WebSocket>, tx: mpsc::Sender<Message>, id: &str, rooms: &Rooms) {
    let (sender_tx, meta) = match rooms.get_mut(id) {
        None => {
            let _ = tx.try_send(err("expired"));
            return;
        }
        Some(mut room) => {
            if room.receiver.is_some() {
                let _ = tx.try_send(err("occupied"));
                return;
            }
            room.receiver = Some(tx.clone());
            (room.sender.clone(), room.meta.clone())
        }
    };

    if let Some(m) = meta {
        let _ = tx.send(Message::Text(m)).await;
    }
    drop(tx); // solo la sala conserva el canal: así el socket se cierra si la sala muere
    let _ = sender_tx.send(ctl("PEER")).await;
    drop(sender_tx);

    while let Some(Ok(msg)) = stream.next().await {
        match msg {
            Message::Text(t) => {
                let target = rooms.get(id).map(|r| r.sender.clone());
                match target {
                    Some(s) => {
                        let _ = s.send(Message::Text(t)).await;
                    }
                    None => break,
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    if let Some(mut room) = rooms.get_mut(id) {
        room.receiver = None;
        let _ = room.sender.try_send(ctl("PEER_LEFT"));
    }
}

#[tokio::main]
async fn main() {
    let rooms: Rooms = Arc::new(DashMap::new());

    let app = Router::new()
        .route("/", get(|| page()))
        .route("/s/:id", get(share_page))
        .route("/ws/:id", get(ws_handler))
        .nest_service("/static", ServeDir::new("static"))
        .with_state(rooms);

    let port: u16 = env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(3000);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("Puente escuchando en http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await.expect("no se pudo abrir el puerto");
    axum::serve(listener, app).await.expect("error del servidor");
}
