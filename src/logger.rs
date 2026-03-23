use chrono::Utc;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::Mutex;

static LOG_FILE: Mutex<Option<File>> = Mutex::new(None);

pub fn init() {
    // Each run gets its own timestamped file, e.g. logs/gcs_2026-03-22_10-30-45.txt
    std::fs::create_dir_all("logs").expect("Cannot create logs/ directory");
    let filename = format!(
        "logs/gcs_{}.txt",
        Utc::now().format("%Y-%m-%d_%H-%M-%S")
    );
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&filename)
        .unwrap_or_else(|e| panic!("Cannot open {filename}: {e}"));
    *LOG_FILE.lock().unwrap() = Some(file);
    log("SYSTEM", "INFO", "═══════════════════════════════════════════════════");
    log("SYSTEM", "INFO", "  GCS Real-Time Simulation — Satellite Ground Control");
    log("SYSTEM", "INFO", &format!("  Log file: {filename}"));
    log("SYSTEM", "INFO", "═══════════════════════════════════════════════════");
}

/// Core logging function — writes to stdout and to the run's log file
pub fn log(component: &str, level: &str, message: &str) {
    let timestamp = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ");
    let line = format!("[{timestamp}] [{level:<5}] [{component:<15}] {message}\n");
    print!("{line}");
    if let Ok(mut guard) = LOG_FILE.lock() {
        if let Some(f) = guard.as_mut() {
            let _ = f.write_all(line.as_bytes());
            let _ = f.flush();
        }
    }
}

// ── Convenience macros ────────────────────────────────────────────────────────

#[macro_export]
macro_rules! log_info {
    ($comp:expr, $($arg:tt)*) => {
        $crate::logger::log($comp, "INFO", &format!($($arg)*))
    };
}

#[macro_export]
macro_rules! log_warn {
    ($comp:expr, $($arg:tt)*) => {
        $crate::logger::log($comp, "WARN", &format!($($arg)*))
    };
}

#[macro_export]
macro_rules! log_error {
    ($comp:expr, $($arg:tt)*) => {
        $crate::logger::log($comp, "ERROR", &format!($($arg)*))
    };
}

#[macro_export]
macro_rules! log_alert {
    ($comp:expr, $($arg:tt)*) => {
        $crate::logger::log($comp, "ALERT", &format!($($arg)*))
    };
}
