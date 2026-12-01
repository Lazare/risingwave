// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Diagnostics of a scratch branch: which task of the meta node waits for which lock or for a
//! connection of the meta store, and which call sites hold the locks meanwhile. Every line it
//! logs starts with `HBDIAG`.

use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::panic::Location;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

static POOL: OnceLock<DatabaseConnection> = OnceLock::new();

/// Remembers the connection pool of the meta store, to report its state.
pub fn set_pool(conn: &DatabaseConnection) {
    let _ = POOL.set(conn.clone());
}

/// Size of the connection pool of the meta store and number of idle connections.
pub fn pool_state() -> String {
    let Some(conn) = POOL.get() else {
        return "unknown".to_owned();
    };
    match conn.get_database_backend() {
        DbBackend::Sqlite => {
            let pool = conn.get_sqlite_connection_pool();
            format!("sqlite size={} idle={}", pool.size(), pool.num_idle())
        }
        DbBackend::Postgres => {
            let pool = conn.get_postgres_connection_pool();
            format!("postgres size={} idle={}", pool.size(), pool.num_idle())
        }
        DbBackend::MySql => {
            let pool = conn.get_mysql_connection_pool();
            format!("mysql size={} idle={}", pool.size(), pool.num_idle())
        }
    }
}

struct Holder {
    lock: &'static str,
    kind: &'static str,
    at: &'static Location<'static>,
    since: Instant,
}

static HOLDERS: LazyLock<Mutex<HashMap<u64, Holder>>> = LazyLock::new(Default::default);
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// Registration of a lock holder, removed when dropped.
pub struct Held {
    id: u64,
}

impl Drop for Held {
    fn drop(&mut self) {
        HOLDERS.lock().remove(&self.id);
    }
}

fn hold(lock: &'static str, kind: &'static str, at: &'static Location<'static>) -> Held {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    HOLDERS.lock().insert(
        id,
        Holder {
            lock,
            kind,
            at,
            since: Instant::now(),
        },
    );
    Held { id }
}

/// The registered lock holders: lock, kind, call site, for how long.
pub fn holders() -> String {
    let holders = HOLDERS.lock();
    let mut all: Vec<String> = holders
        .values()
        .map(|h| {
            format!(
                "{}/{}@{}:{} held {}ms",
                h.lock,
                h.kind,
                h.at.file(),
                h.at.line(),
                h.since.elapsed().as_millis()
            )
        })
        .collect();
    all.sort();
    format!("[{}]", all.join("; "))
}

/// The frames of this workspace in the current backtrace: taken inside the poll of a future, they
/// are the chain of futures that awaits it.
fn workspace_frames() -> String {
    let backtrace = Backtrace::force_capture().to_string();
    backtrace
        .lines()
        .map(str::trim)
        .filter(|line| line.contains("risingwave") && !line.contains("hbdiag"))
        .collect::<Vec<_>>()
        .join(" <- ")
}

async fn slow_at<F: Future>(
    what: &'static str,
    at: &'static Location<'static>,
    fut: F,
) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let start = Instant::now();
    let mut wait = Duration::from_secs(2);
    let mut warned = false;
    loop {
        match tokio::time::timeout(wait, fut.as_mut()).await {
            Ok(output) => {
                if warned {
                    tracing::warn!(
                        what,
                        at = %at,
                        elapsed_ms = start.elapsed().as_millis() as u64,
                        "HBDIAG done after a long wait"
                    );
                }
                return output;
            }
            Err(_) => {
                let frames = if warned {
                    String::new()
                } else {
                    workspace_frames()
                };
                tracing::warn!(
                    what,
                    at = %at,
                    elapsed_ms = start.elapsed().as_millis() as u64,
                    pool = pool_state(),
                    lock_holders = holders(),
                    frames,
                    "HBDIAG still waiting"
                );
                warned = true;
                wait = Duration::from_secs(10);
            }
        }
    }
}

/// Awaits `fut`, and logs when it takes more than 2 seconds, then every 10 seconds, with the
/// state of the connection pool, the lock holders and the chain of futures that awaits it.
#[track_caller]
pub fn slow<F: Future>(what: &'static str, fut: F) -> impl Future<Output = F::Output> {
    slow_at(what, Location::caller(), fut)
}

/// A lock guard registered among the lock holders.
pub struct DiagGuard<G> {
    guard: G,
    _held: Held,
}

impl<G: Deref> Deref for DiagGuard<G> {
    type Target = G::Target;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<G: DerefMut> DerefMut for DiagGuard<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

/// `lock.read()`, with the wait logged when it is long and the holder registered.
#[track_caller]
pub fn read<'a, T>(
    name: &'static str,
    lock: &'a RwLock<T>,
) -> impl Future<Output = DiagGuard<RwLockReadGuard<'a, T>>> {
    let at = Location::caller();
    async move {
        let guard = slow_at(name, at, lock.read()).await;
        DiagGuard {
            guard,
            _held: hold(name, "read", at),
        }
    }
}

/// `lock.write()`, with the wait logged when it is long and the holder registered.
#[track_caller]
pub fn write<'a, T>(
    name: &'static str,
    lock: &'a RwLock<T>,
) -> impl Future<Output = DiagGuard<RwLockWriteGuard<'a, T>>> {
    let at = Location::caller();
    async move {
        let guard = slow_at(name, at, lock.write()).await;
        DiagGuard {
            guard,
            _held: hold(name, "write", at),
        }
    }
}
