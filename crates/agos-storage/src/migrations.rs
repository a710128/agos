//! Numbered SQLite schema migrations and schema version tracking.
//!
//! Spec: docs/architecture/persistence.md

use crate::error::StorageError;
use rusqlite::{Connection, TransactionBehavior, params};

/// Highest schema version supported by this build.
pub const CURRENT_SCHEMA_VERSION: u32 = 3;

struct Migration {
    version: u32,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "0001_initial",
        sql: include_str!("../migrations/0001_initial.sql"),
    },
    Migration {
        version: 2,
        name: "0002_harden_event_log_triggers",
        sql: include_str!("../migrations/0002_harden_event_log_triggers.sql"),
    },
    Migration {
        version: 3,
        name: "0003_model_request_turn_ids",
        sql: include_str!("../migrations/0003_model_request_turn_ids.sql"),
    },
];

pub(crate) fn schema_version(conn: &Connection) -> Result<u32, StorageError> {
    let raw: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    u32::try_from(raw).map_err(|_| StorageError::InvalidSchemaVersion(raw))
}

fn schema_migrations_table_exists(conn: &Connection) -> Result<bool, StorageError> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master
         WHERE type = 'table' AND name = 'schema_migrations'",
        [],
        |row| row.get(0),
    )?;
    Ok(count != 0)
}

fn validate_existing_schema(conn: &Connection, current: u32) -> Result<bool, StorageError> {
    let has_table = schema_migrations_table_exists(conn)?;
    if has_table {
        let mut stmt =
            conn.prepare("SELECT version, name FROM schema_migrations ORDER BY version ASC")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        let applied = rows.collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        let expected: Vec<(i64, &str)> = MIGRATIONS
            .iter()
            .filter(|migration| migration.version <= current)
            .map(|migration| (i64::from(migration.version), migration.name))
            .collect();
        let matches = applied.len() == expected.len()
            && applied.iter().zip(expected.iter()).all(
                |((version, name), (expected_version, expected_name))| {
                    version == expected_version && name == expected_name
                },
            );
        if !matches {
            return Err(StorageError::InconsistentSchema(format!(
                "schema_migrations metadata does not match user_version {current}"
            )));
        }
    } else if current != 0 {
        return Err(StorageError::InconsistentSchema(format!(
            "user_version is {current} but schema_migrations table is missing"
        )));
    } else {
        let user_tables: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            [],
            |row| row.get(0),
        )?;
        if user_tables != 0 {
            return Err(StorageError::InconsistentSchema(
                "user_version is 0 but database contains tables".to_owned(),
            ));
        }
    }
    Ok(has_table)
}

pub(crate) fn migrate(conn: &mut Connection) -> Result<(), StorageError> {
    let current = schema_version(conn)?;
    if current > CURRENT_SCHEMA_VERSION {
        return Err(StorageError::UnsupportedSchemaVersion {
            found: current,
            supported: CURRENT_SCHEMA_VERSION,
        });
    }

    let has_table = validate_existing_schema(conn, current)?;
    if current == CURRENT_SCHEMA_VERSION {
        return Ok(());
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !has_table {
        tx.execute_batch(
            "CREATE TABLE schema_migrations (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL
            );",
        )?;
    }
    for migration in MIGRATIONS
        .iter()
        .filter(|migration| migration.version > current)
    {
        tx.execute_batch(migration.sql)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, name) VALUES (?1, ?2)",
            params![i64::from(migration.version), migration.name],
        )?;
        tx.pragma_update(None, "user_version", i64::from(migration.version))?;
    }
    tx.commit()?;
    Ok(())
}
