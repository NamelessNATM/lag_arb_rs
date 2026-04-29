use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder, UInt64Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct OrderbookCaptureEvent {
    pub received_at_ms: u64,
    pub event_ts_ms: Option<i64>,
    pub event_type: String,
    pub market_id: Option<String>,
    pub asset_id: Option<String>,
    pub side: Option<String>,
    pub price: Option<f64>,
    pub size: Option<f64>,
    pub raw_json: String,
}

#[derive(Clone)]
pub struct OrderbookCaptureTx {
    tx: mpsc::Sender<OrderbookCaptureEvent>,
    dropped_60s: Arc<AtomicU64>,
}

impl OrderbookCaptureTx {
    pub fn try_send(&self, ev: OrderbookCaptureEvent) {
        if self.tx.try_send(ev).is_err() {
            self.dropped_60s.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn try_capture_value(&self, value: &Value, received_at_ms: u64) {
        let event_type = value
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let has_book_shape = value.get("bids").is_some() && value.get("asks").is_some();
        let normalized_type = if event_type.is_empty() && has_book_shape {
            "book".to_string()
        } else if event_type.is_empty() {
            "unknown".to_string()
        } else {
            event_type
        };

        let market_id = value
            .get("market")
            .and_then(Value::as_str)
            .map(|s| s.to_string());

        let asset_id = value
            .get("asset_id")
            .and_then(Value::as_str)
            .map(|s| s.to_string());

        // Best-effort event timestamp extraction (varies by message type).
        let event_ts_ms = value
            .get("timestamp")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .or_else(|| value.get("timestamp").and_then(Value::as_i64));

        // If it's a price_change, capture each entry as a separate row (it has side/price/size).
        if normalized_type == "price_change" {
            if let Some(changes) = value.get("price_changes").and_then(Value::as_array) {
                for c in changes {
                    let asset_id = c
                        .get("asset_id")
                        .and_then(Value::as_str)
                        .map(|s| s.to_string())
                        .or_else(|| asset_id.clone());
                    let side = c
                        .get("side")
                        .and_then(Value::as_str)
                        .map(|s| s.to_string());
                    let price = c
                        .get("price")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<f64>().ok())
                        .or_else(|| c.get("price").and_then(Value::as_f64));
                    let size = c
                        .get("size")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<f64>().ok())
                        .or_else(|| c.get("size").and_then(Value::as_f64));

                    let raw_json = serde_json::to_string(c).unwrap_or_else(|_| "{}".to_string());
                    self.try_send(OrderbookCaptureEvent {
                        received_at_ms,
                        event_ts_ms,
                        event_type: normalized_type.clone(),
                        market_id: market_id.clone(),
                        asset_id,
                        side,
                        price,
                        size,
                        raw_json,
                    });
                }
                return;
            }
        }

        // Otherwise, record one row per message; price/size/side may be null.
        let raw_json = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
        self.try_send(OrderbookCaptureEvent {
            received_at_ms,
            event_ts_ms,
            event_type: normalized_type,
            market_id,
            asset_id,
            side: None,
            price: None,
            size: None,
            raw_json,
        });
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn parquet_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("received_at_ms", DataType::UInt64, false),
        Field::new("event_ts_ms", DataType::Int64, true),
        Field::new("event_type", DataType::Utf8, false),
        Field::new("market_id", DataType::Utf8, true),
        Field::new("asset_id", DataType::Utf8, true),
        Field::new("side", DataType::Utf8, true),
        Field::new("price", DataType::Float64, true),
        Field::new("size", DataType::Float64, true),
        Field::new("raw_json", DataType::Utf8, false),
    ]))
}

struct BatchBuilders {
    received_at_ms: UInt64Builder,
    event_ts_ms: Int64Builder,
    event_type: StringBuilder,
    market_id: StringBuilder,
    asset_id: StringBuilder,
    side: StringBuilder,
    price: Float64Builder,
    size: Float64Builder,
    raw_json: StringBuilder,
    rows: usize,
    approx_bytes: usize,
}

impl BatchBuilders {
    fn new() -> Self {
        Self {
            received_at_ms: UInt64Builder::new(),
            event_ts_ms: Int64Builder::new(),
            event_type: StringBuilder::new(),
            market_id: StringBuilder::new(),
            asset_id: StringBuilder::new(),
            side: StringBuilder::new(),
            price: Float64Builder::new(),
            size: Float64Builder::new(),
            raw_json: StringBuilder::new(),
            rows: 0,
            approx_bytes: 0,
        }
    }

    fn push(&mut self, ev: OrderbookCaptureEvent) {
        self.received_at_ms.append_value(ev.received_at_ms);
        match ev.event_ts_ms {
            Some(v) => self.event_ts_ms.append_value(v),
            None => self.event_ts_ms.append_null(),
        }
        self.event_type.append_value(ev.event_type);
        match ev.market_id {
            Some(v) => self.market_id.append_value(v),
            None => self.market_id.append_null(),
        }
        match ev.asset_id {
            Some(v) => self.asset_id.append_value(v),
            None => self.asset_id.append_null(),
        }
        match ev.side {
            Some(v) => self.side.append_value(v),
            None => self.side.append_null(),
        }
        match ev.price {
            Some(v) => self.price.append_value(v),
            None => self.price.append_null(),
        }
        match ev.size {
            Some(v) => self.size.append_value(v),
            None => self.size.append_null(),
        }
        self.approx_bytes += ev.raw_json.len();
        self.raw_json.append_value(ev.raw_json);
        self.rows += 1;
    }

    fn is_empty(&self) -> bool {
        self.rows == 0
    }

    fn finish(mut self, schema: Arc<Schema>) -> io::Result<RecordBatch> {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(self.received_at_ms.finish()),
            Arc::new(self.event_ts_ms.finish()),
            Arc::new(self.event_type.finish()),
            Arc::new(self.market_id.finish()),
            Arc::new(self.asset_id.finish()),
            Arc::new(self.side.finish()),
            Arc::new(self.price.finish()),
            Arc::new(self.size.finish()),
            Arc::new(self.raw_json.finish()),
        ];
        RecordBatch::try_new(schema, cols)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))
    }
}

fn batch_dir(base: &Path, received_at_ms: u64) -> PathBuf {
    let dt = chrono::DateTime::<chrono::Utc>::from(UNIX_EPOCH + Duration::from_millis(received_at_ms));
    base.join("orderbook_capture")
        .join(dt.format("%Y-%m-%d").to_string())
        .join(dt.format("%H").to_string())
}

fn new_batch_path(dir: &Path, received_at_ms: u64) -> (PathBuf, PathBuf) {
    // Unique per process: epoch_ms + a monotonic counter.
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let stem = format!("capture_{}_{}", received_at_ms, n);
    let tmp = dir.join(format!("{stem}.parquet.tmp"));
    let final_p = dir.join(format!("{stem}.parquet"));
    (tmp, final_p)
}

fn open_parquet_tmp(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
}

fn fsync_path_and_parent(path: &Path) -> io::Result<()> {
    // Re-open to ensure OS buffers are flushed for the written file.
    if let Ok(f) = OpenOptions::new().read(true).write(true).open(path) {
        let _ = f.sync_all();
    }
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(())
}

pub struct OrderbookCaptureConfig {
    pub base_dir: PathBuf,
    pub channel_capacity: usize,
    pub flush_every: Duration,
    pub max_batch_bytes: usize,
}

impl Default for OrderbookCaptureConfig {
    fn default() -> Self {
        Self {
            base_dir: PathBuf::from("state"),
            channel_capacity: 50_000,
            flush_every: Duration::from_secs(60),
            max_batch_bytes: 32 * 1024 * 1024,
        }
    }
}

/// Spawn the best-effort Parquet writer task and return a lossy sender.
///
/// This must never block the strategy / WebSocket hot path. Under backpressure,
/// events are dropped and a WARN summary is emitted once per minute.
pub fn spawn_orderbook_capture(cfg: OrderbookCaptureConfig) -> OrderbookCaptureTx {
    let (tx, mut rx) = mpsc::channel::<OrderbookCaptureEvent>(cfg.channel_capacity);
    let dropped_60s = Arc::new(AtomicU64::new(0));
    let dropped_for_task = Arc::clone(&dropped_60s);

    tokio::spawn(async move {
        let schema = parquet_schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();

        let mut last_warn = Instant::now();
        let mut flush_tick = tokio::time::interval(cfg.flush_every);
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        flush_tick.tick().await;

        let mut builders = BatchBuilders::new();
        let mut batch_started_at = Instant::now();
        let mut batch_received_at_ms = now_ms();

        loop {
            tokio::select! {
                _ = flush_tick.tick() => {
                    // Periodic flush.
                    if let Err(e) = flush_batch(&cfg.base_dir, &schema, &props, &mut builders, batch_received_at_ms).await {
                        eprintln!("WARN orderbook capture flush failed: {e}");
                    }
                    builders = BatchBuilders::new();
                    batch_started_at = Instant::now();
                    batch_received_at_ms = now_ms();
                }

                maybe = rx.recv() => {
                    let Some(ev) = maybe else {
                        // Channel closed: flush last batch and exit.
                        let _ = flush_batch(&cfg.base_dir, &schema, &props, &mut builders, batch_received_at_ms).await;
                        break;
                    };

                    builders.push(ev);

                    if builders.approx_bytes >= cfg.max_batch_bytes {
                        if let Err(e) = flush_batch(&cfg.base_dir, &schema, &props, &mut builders, batch_received_at_ms).await {
                            eprintln!("WARN orderbook capture flush failed: {e}");
                        }
                        builders = BatchBuilders::new();
                        batch_started_at = Instant::now();
                        batch_received_at_ms = now_ms();
                    } else if batch_started_at.elapsed() >= cfg.flush_every {
                        if let Err(e) = flush_batch(&cfg.base_dir, &schema, &props, &mut builders, batch_received_at_ms).await {
                            eprintln!("WARN orderbook capture flush failed: {e}");
                        }
                        builders = BatchBuilders::new();
                        batch_started_at = Instant::now();
                        batch_received_at_ms = now_ms();
                    }
                }
            }

            if last_warn.elapsed() >= Duration::from_secs(60) {
                let dropped = dropped_for_task.swap(0, Ordering::Relaxed);
                if dropped > 0 {
                    eprintln!("WARN orderbook capture dropped {} events in last 60s", dropped);
                }
                last_warn = Instant::now();
            }
        }
    });

    OrderbookCaptureTx { tx, dropped_60s }
}

async fn flush_batch(
    base_dir: &Path,
    schema: &Arc<Schema>,
    props: &WriterProperties,
    builders: &mut BatchBuilders,
    received_at_ms: u64,
) -> io::Result<()> {
    if builders.is_empty() {
        return Ok(());
    }

    let dir = batch_dir(base_dir, received_at_ms);
    std::fs::create_dir_all(&dir)?;
    let (tmp_path, final_path) = new_batch_path(&dir, received_at_ms);

    let file = open_parquet_tmp(&tmp_path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(props.clone()))
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    let batch = std::mem::replace(builders, BatchBuilders::new()).finish(Arc::clone(schema))?;
    writer
        .write(&batch)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    writer
        .close()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    // Safe-to-sync protocol: fsync then atomic rename *.tmp -> *.parquet
    fsync_path_and_parent(&tmp_path)?;
    std::fs::rename(&tmp_path, &final_path)?;
    Ok(())
}

