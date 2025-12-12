use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use dashmap::DashMap;
use libsql::{params, Builder, Connection};
use lru::LruCache;
use napi::Result;
use napi_derive::napi;
use tokio::runtime::Runtime;
use tokio::sync::Mutex as TokioMutex;
use tokio::task;

struct Config {
    tenant_cache_limit: usize,
    global_cache_limit: u64,
    shard_count: usize,
    default_ttl_secs: u64,
    checkpoint_interval_secs: u64,
    checkpoint_retry_attempts: usize,
    checkpoint_retry_delay_ms: u64,
}

lazy_static::lazy_static! {
    static ref CONFIG: Config = Config {
        tenant_cache_limit: 500,
        global_cache_limit: 500_000,
        shard_count: 8,
        default_ttl_secs: 300,
        checkpoint_interval_secs: 60,
        checkpoint_retry_attempts: 3,
        checkpoint_retry_delay_ms: 500,
    };
    static ref RUNTIME: Runtime = Runtime::new().expect("Failed to start Tokio Runtime");
    static ref TENANTS: DashMap<String, Arc<TenantCache>> = DashMap::new();
    static ref BASE_PATH: Mutex<PathBuf> = Mutex::new({
        let mut default_path = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        default_path.push(".scriba");
        default_path
    });
}

static GLOBAL_CACHE_COUNT: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct CacheEntry {
    value: Arc<Bytes>,
    expires_at: Option<Instant>,
    dirty: bool,
}

struct Shard {
    lru: TokioMutex<LruCache<String, CacheEntry>>,
}

pub struct TenantCache {
    shards: Vec<Shard>,
    db_conn: Arc<Connection>,
    last_access_ms: AtomicU64,
}

fn now_as_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn instant_to_unix(inst: Instant) -> u64 {
    let now = Instant::now();
    if inst > now {
        let dur = inst - now;
        let sys = SystemTime::now()
            .checked_add(dur)
            .unwrap_or(SystemTime::now());
        sys.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
    } else {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }
}

impl TenantCache {
    pub async fn new(db_path: &str) -> Result<Self> {
        let db = Builder::new_local(db_path)
            .build()
            .await
            .map_err(|e| napi::Error::from_reason(format!("Failed to build DB: {}", e)))?;
        let conn = db
            .connect()
            .map_err(|e| napi::Error::from_reason(format!("Failed to connect DB: {}", e)))?;

        let mut rows = conn
            .query("PRAGMA journal_mode=WAL;", ())
            .await
            .map_err(|e| napi::Error::from_reason(format!("PRAGMA failed: {}", e)))?;
        if let Some(row) = rows
            .next()
            .await
            .map_err(|e| napi::Error::from_reason(format!("Row next failed: {}", e)))?
        {
            let mode: String = row
                .get(0)
                .map_err(|e| napi::Error::from_reason(format!("PRAGMA get failed: {}", e)))?;
            println!("Journal mode set to {}", mode);
        }

        conn.execute(
            "CREATE TABLE IF NOT EXISTS cache (
                key TEXT PRIMARY KEY,
                value BLOB,
                expires_at_unix INTEGER
            )",
            (),
        )
        .await
        .map_err(|e| napi::Error::from_reason(format!("Create table failed: {}", e)))?;

        let mut shards = Vec::with_capacity(CONFIG.shard_count);
        for _ in 0..CONFIG.shard_count {
            shards.push(Shard {
                lru: TokioMutex::new(LruCache::new(
                    std::num::NonZeroUsize::new(CONFIG.tenant_cache_limit).unwrap(),
                )),
            });
        }

        let mut cache = Self {
            shards,
            db_conn: Arc::new(conn),
            last_access_ms: AtomicU64::new(now_as_millis()),
        };

        cache.load_from_db().await?;
        Ok(cache)
    }

    async fn load_from_db(&mut self) -> Result<()> {
        let mut rows = self
            .db_conn
            .query("SELECT key, value, expires_at_unix FROM cache", ())
            .await
            .map_err(|e| napi::Error::from_reason(format!("Query failed: {}", e)))?;

        while let Some(row) = rows
            .next()
            .await
            .map_err(|e| napi::Error::from_reason(format!("Row next failed: {}", e)))?
        {
            let key: String = row
                .get(0)
                .map_err(|e| napi::Error::from_reason(format!("Get key failed: {}", e)))?;
            let value: Vec<u8> = row
                .get(1)
                .map_err(|e| napi::Error::from_reason(format!("Get value failed: {}", e)))?;
            let exp_unix: u64 = row
                .get(2)
                .map_err(|e| napi::Error::from_reason(format!("Get expires_at failed: {}", e)))?;

            let expires_at = if exp_unix > 0 {
                let now_unix = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                if exp_unix <= now_unix {
                    continue;
                }
                Some(Instant::now() + Duration::from_secs(exp_unix - now_unix))
            } else {
                None
            };

            let shard_idx = self.shard_for(&key);
            let shard = &self.shards[shard_idx];
            let mut lru = shard.lru.lock().await;
            lru.put(
                key,
                CacheEntry {
                    value: Arc::new(Bytes::from(value)),
                    expires_at,
                    dirty: false,
                },
            );
            GLOBAL_CACHE_COUNT.fetch_add(1, Ordering::Relaxed);
        }

        Ok(())
    }

    fn shard_for(&self, key: &str) -> usize {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % CONFIG.shard_count
    }

    pub async fn get(&self, key: &str) -> Option<Arc<Bytes>> {
        let shard_idx = self.shard_for(key);
        let shard = &self.shards[shard_idx];
        let mut lru = shard.lru.lock().await;
        if let Some(entry) = lru.get_mut(key) {
            if let Some(exp) = entry.expires_at {
                if Instant::now() > exp {
                    lru.pop(key);
                    GLOBAL_CACHE_COUNT.fetch_sub(1, Ordering::Relaxed);
                    return None;
                }
            }
            return Some(entry.value.clone());
        }
        None
    }

    pub async fn set(&self, key: String, value: Bytes, ttl: Option<Duration>) {
        let shard_idx = self.shard_for(&key);
        let shard = &self.shards[shard_idx];
        let mut lru = shard.lru.lock().await;

        if GLOBAL_CACHE_COUNT.load(Ordering::Relaxed) >= CONFIG.global_cache_limit
            && (lru.len() as u64) > 0
        {
            lru.pop_lru();
            GLOBAL_CACHE_COUNT.fetch_sub(1, Ordering::Relaxed);
        }

        if lru.len() == CONFIG.tenant_cache_limit {
            lru.pop_lru();
            GLOBAL_CACHE_COUNT.fetch_sub(1, Ordering::Relaxed);
        }

        let expires_at = ttl.map(|d| Instant::now() + d);
        lru.put(
            key,
            CacheEntry {
                value: Arc::new(value),
                expires_at,
                dirty: true,
            },
        );
        GLOBAL_CACHE_COUNT.fetch_add(1, Ordering::Relaxed);
    }

    pub async fn checkpoint(&self) -> Result<()> {
        let mut dirty_items = Vec::new();
        for shard in &self.shards {
            let mut lru = shard.lru.lock().await;
            for (key, entry) in lru.iter_mut() {
                if entry.dirty {
                    let unix_exp = entry.expires_at.map(instant_to_unix).unwrap_or(0);
                    dirty_items.push((key.clone(), entry.value.clone(), unix_exp));
                    entry.dirty = false;
                }
            }
        }

        if dirty_items.is_empty() {
            return Ok(());
        }

        let db = self.db_conn.clone();
        let mut attempts = 0usize;

        loop {
            let tx_result = db.transaction().await;
            match tx_result {
                Ok(tx) => {
                    let mut tx = tx;
                    let mut ok = true;
                    for (key, val, exp) in &dirty_items {
                        if let Err(e) = tx.execute(
                            "INSERT OR REPLACE INTO cache (key, value, expires_at_unix) VALUES (?1, ?2, ?3)",
                            params![key.clone(), val.as_ref(), exp],
                        ).await {
                            ok = false;
                            eprintln!("checkpoint insert failed: {}", e);
                            break;
                        }
                    }
                    if ok {
                        if let Err(e) = tx.commit().await {
                            eprintln!("checkpoint commit failed: {}", e);
                            ok = false;
                        } else {
                            return Ok(());
                        }
                    }
                }
                Err(e) => {
                    eprintln!("checkpoint tx failed: {}", e);
                }
            }

            attempts += 1;
            if attempts >= CONFIG.checkpoint_retry_attempts {
                return Err(napi::Error::from_reason(
                    "Checkpoint failed after retries".to_string(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(CONFIG.checkpoint_retry_delay_ms)).await;
        }
    }
}

async fn fetch_from_real_db(_tenant: &str, _sql: &str) -> Result<Bytes> {
    tokio::time::sleep(Duration::from_millis(10)).await;
    let json = format!("{{\"result\":\"data from db\",\"ts\":{}}}", now_as_millis());
    Ok(Bytes::from(json))
}

#[napi]
fn init_cache_system() -> Result<()> {
    let _ = &RUNTIME;
    RUNTIME.spawn(async {
        loop {
            tokio::time::sleep(Duration::from_secs(CONFIG.checkpoint_interval_secs)).await;
            for r in TENANTS.iter() {
                let _ = r.value().checkpoint().await;
            }
        }
    });
    Ok(())
}

#[napi]
fn scribaPath(path: String) -> Result<()> {
    let mut base = BASE_PATH.lock().unwrap();
    let mut new_path = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    new_path.push(path);
    *base = new_path;
    Ok(())
}

#[napi]
async fn query(tenant: String, sql: String, ttl: Option<f64>) -> Result<String> {
    let ttl = ttl.map(|v| Duration::from_millis(v as u64));

    let cache = if let Some(c) = TENANTS.get(&tenant) {
        c.clone()
    } else {
        if let Some(c) = TENANTS.get(&tenant) {
            c.clone()
        } else {
            let db_name = {
                let base = BASE_PATH.lock().unwrap();
                std::fs::create_dir_all(&*base).ok();
                let mut path = base.clone();
                path.push(format!("{}", tenant));
                path.to_string_lossy().to_string()
            };
            let new_cache = Arc::new(TenantCache::new(&db_name).await?);
            TENANTS.insert(tenant.clone(), new_cache.clone());
            new_cache
        }
    };

    let cache_key = sql.clone();
    if let Some(cached_val) = cache.get(&cache_key).await {
        return Ok(String::from_utf8_lossy(cached_val.as_ref()).to_string());
    }

    let db_result = fetch_from_real_db(&tenant, &sql).await?;
    cache.set(cache_key, db_result.clone(), ttl).await;

    Ok(String::from_utf8_lossy(db_result.as_ref()).to_string())
}
