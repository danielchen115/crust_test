use chrono::{DateTime, Utc};
use sqlx::{postgres::{PgPoolOptions, PgPool}};

pub type DbResult<T> = Result<T, sqlx::Error>;

#[derive(Debug, Clone)]
pub struct Db { pool: PgPool }

impl Db {
    /// Connect to Postgres/Timescale.
    pub async fn connect(dsn: &str, max_connections: u32) -> DbResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(dsn)
            .await?;
        Ok(Self { pool })
    }

    /// Run SQLx migrations in ./migrations
    pub async fn migrate(&self) -> Result<(), sqlx::migrate::MigrateError> {
        sqlx::migrate!("./migrations").run(&self.pool).await
    }

    pub fn pool(&self) -> &PgPool { &self.pool }
}

// -----------------------------
// Types
// -----------------------------

#[derive(sqlx::FromRow, Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Condition {
    pub time: DateTime<Utc>,
    pub location: String,
    pub temperature: Option<f64>,
    pub humidity: Option<f64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct NewCondition {
    pub time: DateTime<Utc>,
    pub location: String,
    pub temperature: Option<f64>,
    pub humidity: Option<f64>,
}

#[derive(sqlx::FromRow, Debug, Clone, serde::Serialize)]
pub struct RollupRow {
    pub ts: DateTime<Utc>,
    pub location: String,
    pub avg_temperature: Option<f64>,
    pub avg_humidity: Option<f64>,
}

// -----------------------------
// Public API
// -----------------------------

impl Db {
    /// Bulk insert via UNNEST.
    pub async fn insert_conditions(&self, rows: &[NewCondition]) -> DbResult<u64> {
        if rows.is_empty() { return Ok(0); }
        let mut times = Vec::with_capacity(rows.len());
        let mut locations = Vec::with_capacity(rows.len());
        let mut temps: Vec<Option<f64>> = Vec::with_capacity(rows.len());
        let mut hums: Vec<Option<f64>> = Vec::with_capacity(rows.len());
        for r in rows {
            times.push(r.time);
            locations.push(r.location.as_str());
            temps.push(r.temperature);
            hums.push(r.humidity);
        }
        let res = sqlx::query_file!(
            "queries/conditions/insert.sql",
            &times as _,
            &locations as _,
            &temps as _,
            &hums as _
        )
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Fetch rows by time range and locations.
    pub async fn select_range(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        locations: &[&str],
    ) -> DbResult<Vec<Condition>> {
        let rows = sqlx::query_file_as!(
            Condition,
            "queries/conditions/select_range.sql",
            start,
            end,
            locations as _
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Latest reading per location.
    pub async fn latest_by_location(&self, locations: &[&str]) -> DbResult<Vec<Condition>> {
        let rows = sqlx::query_file_as!(
            Condition,
            "queries/conditions/latest_by_location.sql",
            locations as _
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

}