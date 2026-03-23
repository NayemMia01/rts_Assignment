//! System Performance Monitor (Student B – GCS)
//!
//! Periodically prints a summary of all real-time metrics:
//! uplink jitter, telemetry backlog, scheduling drift, missed deadlines,
//! fault recovery, and CPU-proxy (idle vs active time).

use crate::types::Metrics;
use crate::log_info;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::time::{interval, Duration};

const REPORT_INTERVAL_SECS: u64 = 10;

pub async fn run_monitor(metrics: Arc<Mutex<Metrics>>) {
    let mut ticker = interval(Duration::from_secs(REPORT_INTERVAL_SECS));
    let start = Instant::now();

    loop {
        ticker.tick().await;
        let elapsed_secs = start.elapsed().as_secs_f64();
        let m = metrics.lock().unwrap().clone();
        print_report(&m, elapsed_secs);
    }
}

pub fn print_report(m: &Metrics, elapsed_secs: f64) {
    log_info!("MONITOR", "══════════════ PERFORMANCE REPORT ══════════════");
    log_info!("MONITOR", "Elapsed: {:.1}s", elapsed_secs);

    // Telemetry
    log_info!("MONITOR", "── Telemetry ─────────────────────────────────");
    log_info!("MONITOR", "  Packets received:        {}", m.packets_received);
    log_info!("MONITOR", "  Packets missed/corrupt:  {}", m.packets_missed);
    log_info!(
        "MONITOR",
        "  Loss-of-contact events:  {}",
        m.loss_of_contact_events
    );
    log_info!(
        "MONITOR",
        "  Avg decode latency:      {:.3} ms  (max {:.3} ms)",
        m.avg_decode_latency_ms(),
        m.max_decode_latency_ms
    );
    log_info!(
        "MONITOR",
        "  Reception jitter (σ):    {:.3} ms",
        m.reception_jitter_ms()
    );

    // Commands
    log_info!("MONITOR", "── Commands ──────────────────────────────────");
    log_info!("MONITOR", "  Dispatched:              {}", m.commands_dispatched);
    log_info!("MONITOR", "  Rejected (interlock):    {}", m.commands_rejected);
    log_info!("MONITOR", "  Missed deadlines:        {}", m.commands_missed_deadline);
    log_info!(
        "MONITOR",
        "  Avg dispatch latency:    {:.3} ms",
        m.avg_dispatch_latency_ms()
    );
    log_info!(
        "MONITOR",
        "  Uplink jitter (σ):       {:.3} ms",
        m.command_jitter_ms()
    );

    // Faults
    log_info!("MONITOR", "── Faults ────────────────────────────────────");
    log_info!("MONITOR", "  Faults received:         {}", m.faults_received);
    log_info!("MONITOR", "  Faults resolved:         {}", m.faults_resolved);
    log_info!("MONITOR", "  Interlock activations:   {}", m.interlock_activations);
    log_info!("MONITOR", "  Critical ground alerts:  {}", m.critical_alerts);
    log_info!(
        "MONITOR",
        "  Avg fault recovery:      {:.3} ms  (max {:.3} ms)",
        m.avg_fault_recovery_ms(),
        m.max_fault_recovery_ms
    );

    log_info!("MONITOR", "═════════════════════════════════════════════");
}

/// Called once on shutdown for a final summary
pub fn print_final_report(m: &Metrics) {
    log_info!("MONITOR", "");
    log_info!("MONITOR", "╔═══════════════════════════════════════════╗");
    log_info!("MONITOR", "║         FINAL SIMULATION REPORT           ║");
    log_info!("MONITOR", "╚═══════════════════════════════════════════╝");
    print_report(m, 0.0);
}
