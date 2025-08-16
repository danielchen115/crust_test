mod db; // uses src/db.rs you already have

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use db::{Condition, Db, NewCondition};
use dotenvy::dotenv;
use futures_util::{sink::SinkExt, stream::StreamExt};
use serde::Deserialize;
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::broadcast};


#[derive(Clone)]
struct AppState {
    db: Arc<Db>,
    tx: broadcast::Sender<Condition>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();

    // Connect DB
    let db_url = std::env::var("DATABASE_URL")?;
    let db = Arc::new(Db::connect(&db_url, 10).await?);

    // Create a broadcast channel for sending conditions to websockets
    let (tx, _) = broadcast::channel(100);

    // Optional: run migrations
    if let Err(e) = db.migrate().await {
        eprintln!("migrate() failed: {e}");
    }

    // Routes
    let app = Router::new()
        .route("/healthz", get(health))
        .route("/ws", get(ws_handler))
        .route("/conditions", post(insert_conditions).get(get_conditions))
        .route("/conditions/latest", get(get_latest))
        .with_state(AppState { db, tx });

    // Bind
    let addr: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let listener = TcpListener::bind(addr).await?;
    println!("listening on http://{addr}");
    axum::serve(listener, app.into_make_service()).await?;
    Ok(())
}

async fn health() -> &'static str {
    "ok"
}

// ---------- Websocket ----------

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let mut rx = state.tx.subscribe();
    let (mut sender, mut receiver) = socket.split();

    // Forward messages from broadcast to client
    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if sender
                .send(Message::Text(serde_json::to_string(&msg).unwrap()))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    // Handle messages from client
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            if let Message::Close(_) = msg {
                break;
            }
        }
    });

    tokio::select! {
        _ = (&mut send_task) => recv_task.abort(),
        _ = (&mut recv_task) => send_task.abort(),
    };
}

// ---------- POST /conditions ----------

/// Body: JSON array of NewCondition
/// Returns: { inserted: <u64> }
async fn insert_conditions(
    State(state): State<AppState>,
    Json(rows): Json<Vec<NewCondition>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let n = match state.db.insert_conditions(&rows).await {
        Ok(n) => n,
        Err(e) => return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    };

    // broadcast each new condition
    for row in rows {
        let _ = state.tx.send(row.into());
    }

    Ok(Json(serde_json::json!({ "inserted": n })))
}

// ---------- GET /conditions ----------

#[derive(Deserialize)]
struct RangeParams {
    /// ISO-8601, e.g. 2025-08-16T12:00:00Z
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    /// comma-separated (e.g. "nyc,sf")
    locations: String,
}

async fn get_conditions(
    State(state): State<AppState>,
    Query(p): Query<RangeParams>,
) -> Result<Json<Vec<Condition>>, (StatusCode, String)> {
    let locs: Vec<&str> = split_csv(&p.locations);
    state
        .db
        .select_range(p.start, p.end, &locs)
        .await
        .map(Json)
        .map_err(internal)
}

// ---------- GET /conditions/rollup ----------

// ---------- GET /conditions/latest ----------

#[derive(Deserialize)]
struct LatestParams {
    locations: String, // "nyc,sf"
}

async fn get_latest(
    State(state): State<AppState>,
    Query(p): Query<LatestParams>,
) -> Result<Json<Vec<Condition>>, (StatusCode, String)> {
    let locs: Vec<&str> = split_csv(&p.locations);
    state
        .db
        .latest_by_location(&locs)
        .await
        .map(Json)
        .map_err(internal)
}

// ---------- helpers ----------

fn split_csv(s: &str) -> Vec<&str> {
    s.split(',')
        .map(|x| x.trim())
        .filter(|x| !x.is_empty())
        .collect()
}

fn internal<E: std::fmt::Display>(e: E) -> (StatusCode, String) {
    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

impl From<NewCondition> for Condition {
    fn from(nc: NewCondition) -> Self {
        Self {
            time: nc.time,
            location: nc.location,
            temperature: nc.temperature,
            humidity: nc.humidity,
        }
    }
}
