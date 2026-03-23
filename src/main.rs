//! GCS Real-Time Simulation — entry point
//!
//! Spawns all GCS components as independent async tasks:
//!   - MockOCS          (standalone telemetry source)
//!   - TelemetryReceiver
//!   - FaultManager
//!   - CommandGenerator
//!   - CommandDispatcher
//!   - PerformanceMonitor
//!
//! Press Ctrl-C to stop and print the final report.

mod command;
mod fault;
mod logger;
mod mock_ocs;
mod monitor;
mod telemetry;
mod types;

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use types::{FaultMessage, Command, Metrics};

#[tokio::main]
async fn main() {
    logger::init();
    log_info!("MAIN", "Starting GCS Real-Time Simulation");

    // ── Shared state ─────────────────────────────────────────────────────────
    let metrics   = Arc::new(Mutex::new(Metrics::default()));
    let interlock = Arc::new(Mutex::new(false));

    // ── Channels ─────────────────────────────────────────────────────────────
    let (fault_tx, fault_rx) = mpsc::channel::<FaultMessage>(64);
    let (cmd_tx,   cmd_rx)   = mpsc::channel::<Command>(128);

    // ── Mock OCS (standalone testing) ────────────────────────────────────────
    tokio::spawn(mock_ocs::run());

    // Brief pause so the mock OCS can start before the receiver binds
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // ── Telemetry receiver ───────────────────────────────────────────────────
    {
        let ft = fault_tx.clone();
        let m  = metrics.clone();
        tokio::spawn(async move { telemetry::run_receiver(ft, m).await });
    }

    // ── Fault manager ────────────────────────────────────────────────────────
    {
        let il = interlock.clone();
        let m  = metrics.clone();
        tokio::spawn(async move { fault::run_fault_manager(fault_rx, il, m).await });
    }

    // ── Command generator ────────────────────────────────────────────────────
    {
        let ct = cmd_tx.clone();
        tokio::spawn(async move { command::run_generator(ct).await });
    }

    // ── Command dispatcher ───────────────────────────────────────────────────
    {
        let il = interlock.clone();
        let m  = metrics.clone();
        tokio::spawn(async move { command::run_dispatcher(cmd_rx, il, m).await });
    }

    // ── Performance monitor ──────────────────────────────────────────────────
    {
        let m = metrics.clone();
        tokio::spawn(async move { monitor::run_monitor(m).await });
    }

    log_info!("MAIN", "All components running — press Ctrl-C to stop");

    // ── Wait for shutdown ────────────────────────────────────────────────────
    tokio::signal::ctrl_c().await.expect("Failed to listen for Ctrl-C");

    log_info!("MAIN", "Shutdown signal received");
    let m = metrics.lock().unwrap().clone();
    monitor::print_final_report(&m);
    log_info!("MAIN", "Simulation ended");
}
