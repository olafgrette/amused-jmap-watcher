use std::{
    fs::{File, OpenOptions},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};

use crate::config::Config;

pub struct Store {
    db: Connection,
    _lock: File,
}

pub struct Pending {
    pub row: i64,
    pub id: String,
    pub destination: String,
    pub text: String,
}

pub struct Checkpoint {
    pub state: String,
    pub deltas: bool,
}

pub fn validate_ids(ids: &[String]) -> Result<()> {
    for (index, id) in ids.iter().enumerate() {
        ensure!(
            (1..=255).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
            "invalid JMAP email ID at index {index} ({} bytes, expected 1–255 ASCII letters, digits, hyphens or underscores)",
            id.len()
        );
    }
    Ok(())
}

impl Store {
    pub fn open(dir: &Path) -> Result<Self> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("watcher.lock"))
            .context("open watcher.lock")?;
        fs2::FileExt::try_lock_exclusive(&lock).context("lock watcher state directory")?;
        let db = Connection::open(dir.join("state.sqlite3")).context("open state.sqlite3")?;
        db.execute_batch("
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA foreign_keys = ON;
            CREATE TABLE IF NOT EXISTS watches (
                id INTEGER PRIMARY KEY,
                server TEXT NOT NULL, account TEXT NOT NULL, mailbox TEXT NOT NULL,
                cursor TEXT, deltas INTEGER NOT NULL DEFAULT 0,
                UNIQUE(server, account, mailbox)
            );
            CREATE TABLE IF NOT EXISTS emails (
                watch INTEGER NOT NULL REFERENCES watches, email TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('baseline','pending','sending','uncertain','sent')),
                destination TEXT, message TEXT, receipt TEXT,
                PRIMARY KEY(watch, email)
            );
            CREATE INDEX IF NOT EXISTS pending_emails ON emails(watch) WHERE status='pending';
        ").context("configure state.sqlite3 journal and schema")?;
        // The exclusive lock establishes that the old sender is no longer running.
        let mut recover = db.prepare(
            "UPDATE emails SET status='uncertain' WHERE status='sending' RETURNING email, destination"
        )?;
        let mut rows = recover.query([])?;
        while let Some(row) = rows.next()? {
            eprintln!(
                "delivery uncertain after restart: email={} side_chat={}",
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?
            );
        }
        drop(rows);
        drop(recover);
        Ok(Self { db, _lock: lock })
    }

    pub fn watch(&self, server: &str, account: &str, mailbox: &str) -> Result<i64> {
        let keys = params![server, account, mailbox];
        self.db.execute(
            "INSERT INTO watches(server,account,mailbox) VALUES(?1,?2,?3)
                         ON CONFLICT(server,account,mailbox) DO NOTHING",
            keys,
        )?;
        Ok(self.db.query_row(
            "SELECT id FROM watches WHERE server=?1 AND account=?2 AND mailbox=?3",
            keys,
            |row| row.get(0),
        )?)
    }

    pub fn log_inactive(&self, watch: i64) -> Result<()> {
        let mut stmt = self.db.prepare(
            "SELECT watch, SUM(status='pending'), SUM(status='uncertain') FROM emails
             WHERE watch != ?1 AND status IN ('pending','uncertain') GROUP BY watch",
        )?;
        let mut rows = stmt.query([watch])?;
        while let Some(row) = rows.next()? {
            eprintln!(
                "inactive watch={} pending={} uncertain={}",
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?
            );
        }
        Ok(())
    }

    pub fn checkpoint(&self, watch: i64) -> Result<Option<Checkpoint>> {
        Ok(self
            .db
            .query_row(
                "SELECT cursor,deltas FROM watches WHERE id=?1 AND cursor IS NOT NULL",
                [watch],
                |r| {
                    Ok(Checkpoint {
                        state: r.get(0)?,
                        deltas: r.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn save(
        &self,
        watch: i64,
        config: &Config,
        ids: &[String],
        checkpoint: Checkpoint,
        baseline: bool,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        {
            let mut insert = tx.prepare(
                "INSERT INTO emails(watch,email,status,destination,message)
                VALUES(?1,?2,?3,?4,?5) ON CONFLICT(watch,email) DO NOTHING",
            )?;
            for id in ids {
                if baseline {
                    insert.execute(params![
                        watch,
                        id,
                        "baseline",
                        None::<String>,
                        None::<String>
                    ])?;
                } else {
                    insert.execute(params![
                        watch,
                        id,
                        "pending",
                        config.side_chat,
                        config.message(id)
                    ])?;
                }
            }
        }
        tx.execute(
            "UPDATE watches SET cursor=?1, deltas=?2 WHERE id=?3",
            params![checkpoint.state, checkpoint.deltas, watch],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn pending(
        &self,
        watch: i64,
        mut eligible: impl FnMut(i64) -> bool,
    ) -> Result<Option<Pending>> {
        let mut stmt = self.db.prepare_cached(
            "SELECT rowid,email,destination,message FROM emails
             WHERE watch=?1 AND status='pending' ORDER BY rowid",
        )?;
        let mut rows = stmt.query([watch])?;
        while let Some(row) = rows.next()? {
            let key = row.get(0)?;
            if eligible(key) {
                return Ok(Some(Pending {
                    row: key,
                    id: row.get(1)?,
                    destination: row.get(2)?,
                    text: row.get(3)?,
                }));
            }
        }
        Ok(None)
    }

    pub fn mark_sending(&self, row: i64) -> Result<()> {
        ensure!(
            self.db.execute(
                "UPDATE emails SET status='sending' WHERE rowid=?1 AND status='pending'",
                [row]
            )? == 1,
            "pending message disappeared"
        );
        Ok(())
    }

    pub fn finish(&self, row: i64, status: &str, receipt: Option<&str>) -> Result<()> {
        ensure!(
            self.db.execute(
                "UPDATE emails SET status=?1, receipt=?2 WHERE rowid=?3 AND status='sending'",
                params![status, receipt, row]
            )? == 1,
            "in-flight message disappeared"
        );
        Ok(())
    }
}
