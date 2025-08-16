mod db; // uses src/db.rs you already have

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use db::{Db, NewCondition, Condition, RollupRow};
use dotenvy::dotenv;
use serde::Deserialize;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;

#[derive(Clone)]
struct AppState {
    db: Arc<Db>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();

    // Connect DB
    let db_url = std::env::var("DATABASE_URL")?;
    let db = Arc::new(Db::connect(&db_url, 10).await?);

    // Optional: run migrations
    if let Err(e) = db.migrate().await {
        eprintln!("migrate() failed: {e}");
    }

    // Routes
    let app = Router::new()
        .route("/healthz", get(health))
        .route("/conditions", post(insert_conditions).get(get_conditions))
        .route("/conditions/latest", get(get_latest))
        .with_state(AppState { db });

    // Bind
    let addr: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let listener = TcpListener::bind(addr).await?;
    println!("listening on http://{addr}");
    axum::serve(listener, app.into_make_service()).await?;
    Ok(())
}

async fn health() -> &'static str { "ok" }

// ---------- POST /conditions ----------

/// Body: JSON array of NewCondition
/// Returns: { inserted: <u64> }
async fn insert_conditions(
    State(state): State<AppState>,
    Json(rows): Json<Vec<NewCondition>>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    match state.db.insert_conditions(&rows).await {
        Ok(n) => Ok(Json(serde_json::json!({ "inserted": n }))),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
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

#[derive(Deserialize)]
struct RollupParams {
    bucket: String, // e.g. "1 minute" | "5 minutes" | "1 hour"
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    locations: String, // "nyc,sf"
}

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
    state.db.latest_by_location(&locs).await.map(Json).map_err(internal)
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