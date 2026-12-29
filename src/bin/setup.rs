//! First-run setup script -- idempotent tenant seeding.
//!
//! If no tenants exist, creates a "Default" tenant with a generated
//! API key and prints it. If tenants already exist, prints a message
//! and exits cleanly.
//!
//! Usage:
//!   cargo run --bin setup

use std::time::Duration;

use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::SaltString;
use argon2::{Argon2, PasswordHasher};
use rand::RngExt;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

/// Generate a random API key with the `iot_sk_` prefix.
///
/// Produces 32 random hex characters after the prefix.
pub fn generate_api_key() -> String {
    let mut rng = rand::rng();
    let mut hex = String::with_capacity(32);
    for _ in 0..16 {
        let byte: u8 = rng.random();
        hex.push_str(&format!("{byte:02x}"));
    }
    format!("iot_sk_{hex}")
}

/// Hash an API key using argon2 (same algorithm as TenantResolver).
pub fn hash_api_key(api_key: &str) -> Result<String, String> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    let hash = argon2
        .hash_password(api_key.as_bytes(), &salt)
        .map_err(|e| format!("Failed to hash API key: {e}"))?;
    Ok(hash.to_string())
}

/// Check how many tenants exist in the database.
async fn tenant_count(pool: &PgPool) -> Result<i64, sqlx::Error> {
    let row: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM tenants")
            .fetch_one(pool)
            .await?;
    Ok(row.0)
}

/// Extract the prefix from an API key for fast DB lookup.
fn extract_api_key_prefix(api_key: &str) -> String {
    if let Some(rest) = api_key.strip_prefix("iot_sk_") {
        rest.chars().take(8).collect()
    } else {
        api_key.chars().take(8).collect()
    }
}

/// Create a tenant with the given name and API key hash.
async fn create_tenant(
    pool: &PgPool,
    name: &str,
    api_key_hash: &str,
    api_key_prefix: &str,
) -> Result<Uuid, sqlx::Error> {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, true)",
    )
    .bind(id)
    .bind(name)
    .bind(api_key_hash)
    .bind(api_key_prefix)
    .execute(pool)
    .await?;
    Ok(id)
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    let database_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
        eprintln!("ERROR: DATABASE_URL environment variable is required");
        std::process::exit(1);
    });

    let pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&database_url)
        .await
        .unwrap_or_else(|e| {
            eprintln!("ERROR: Failed to connect to database: {e}");
            std::process::exit(1);
        });

    // Run migrations first
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .unwrap_or_else(|e| {
            eprintln!("ERROR: Failed to run migrations: {e}");
            std::process::exit(1);
        });

    let count = tenant_count(&pool).await.unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to query tenants: {e}");
        std::process::exit(1);
    });

    if count > 0 {
        println!(
            "Tenants already exist ({count} found). No action needed."
        );
        println!("Use the API to manage tenants.");
        return;
    }

    // Generate API key, hash it, and extract prefix
    let api_key = generate_api_key();
    let api_key_hash = hash_api_key(&api_key).unwrap_or_else(|e| {
        eprintln!("ERROR: {e}");
        std::process::exit(1);
    });
    let api_key_prefix = extract_api_key_prefix(&api_key);

    // Create the default tenant
    let tenant_id =
        create_tenant(&pool, "Default", &api_key_hash, &api_key_prefix)
            .await
            .unwrap_or_else(|e| {
                eprintln!("ERROR: Failed to create tenant: {e}");
                std::process::exit(1);
            });

    println!("Default tenant created successfully!");
    println!("  Tenant ID:  {tenant_id}");
    println!("  API Key:    {api_key}");
    println!();
    println!("Save this API key -- it cannot be retrieved later.");
}
