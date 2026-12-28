//! Numbered SQLite schema migrations and schema version tracking.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use rusqlite::{Connection, params};

/// Highest schema version supported by this build.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

struct Migration {
    version: u32,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "0001_initial",
    sql: include_str!("../migrations/0001_initial.sql"),
}];

pub(crate) fn schema_version(conn: &Connection) -> Result<u32, StorageError> {
    let raw: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    u32::try_from(raw).map_err(|_| StorageError::InvalidSchemaVersion(raw))
}

pub(crate) fn migrate(conn: &mut Connection) -> Result<(), StorageError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL
        );",
    )?;

    let current = schema_version(conn)?;
    if current > CURRENT_SCHEMA_VERSION {
        return Err(StorageError::UnsupportedSchemaVersion {
            found: current,
            supported: CURRENT_SCHEMA_VERSION,
        });
    }

    for migration in MIGRATIONS.iter().filter(|m| m.version > current) {
        let tx = conn.transaction()?;
        tx.execute_batch(migration.sql)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, name) VALUES (?1, ?2)",
            params![i64::from(migration.version), migration.name],
        )?;
        tx.pragma_update(None, "user_version", i64::from(migration.version))?;
        tx.commit()?;
    }

    Ok(())
}
