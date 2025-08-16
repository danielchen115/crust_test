mod db;

use chrono::{Utc, Duration};
use crate::db::{Db, NewCondition}; // assuming your module is `db.rs`

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Load env vars (if using dotenvy)
    dotenvy::dotenv().ok();

    // Connect to your TimescaleDB/Postgres
    let db_url = std::env::var("DATABASE_URL")?;
    let db = Db::connect(&db_url, 5).await?;

    // Run migrations (optional if your table already exists)
    db.migrate().await?;

    // Create some rows to insert
    let now = Utc::now();
    let rows = vec![
        NewCondition {
            time: now - Duration::minutes(5),
            location: "nyc".to_string(),
            temperature: Some(21.4),
            humidity: Some(0.40),
        },
        NewCondition {
            time: now - Duration::minutes(4),
            location: "nyc".to_string(),
            temperature: Some(21.6),
            humidity: Some(0.41),
        },
        NewCondition {
            time: now - Duration::minutes(5),
            location: "sf".to_string(),
            temperature: Some(18.2),
            humidity: None,
        },
    ];

    // Insert them
    let n = db.insert_conditions(&rows).await?;
    println!("Inserted {} rows", n);

    Ok(())
}