use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use chrono::Utc;
use serde::Serialize;

/// A simple best-effort rotating CSV writer (rotates by UTC day).
///
/// Logging must be behaviorally side-effect free: any I/O error is returned to
/// the caller so the strategy can ignore it and continue.
pub struct DailyRotatingCsv<T> {
    base_dir: PathBuf,
    file_prefix: &'static str,
    current_day: Option<String>,
    writer: Option<csv::Writer<File>>,
    _phantom: std::marker::PhantomData<T>,
}

impl<T> DailyRotatingCsv<T>
where
    T: Serialize,
{
    pub fn new(base_dir: impl AsRef<Path>, file_prefix: &'static str) -> Self {
        Self {
            base_dir: base_dir.as_ref().to_path_buf(),
            file_prefix,
            current_day: None,
            writer: None,
            _phantom: std::marker::PhantomData,
        }
    }

    fn ensure_open_for_today(&mut self) -> io::Result<()> {
        let day = Utc::now().format("%Y-%m-%d").to_string();
        if self.current_day.as_deref() == Some(day.as_str()) && self.writer.is_some() {
            return Ok(());
        }

        std::fs::create_dir_all(&self.base_dir)?;
        let path = self
            .base_dir
            .join(format!("{}_{}.csv", self.file_prefix, day));

        let meta_len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let write_headers = meta_len == 0;
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        let w = csv::WriterBuilder::new()
            .has_headers(write_headers)
            .from_writer(file);

        self.current_day = Some(day);
        self.writer = Some(w);
        Ok(())
    }

    pub fn write_row(&mut self, row: &T) -> io::Result<()> {
        self.ensure_open_for_today()?;
        if let Some(w) = self.writer.as_mut() {
            w.serialize(row)?;
            // Conservative flush; these are small rows and we want them on disk for post-mortem.
            w.flush()?;
        }
        Ok(())
    }
}

