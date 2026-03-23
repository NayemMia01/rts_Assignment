//! Fault Management and Safety Interlocks (Student B – GCS)
//!
//! - Receives FaultMessages from the telemetry receiver
//! - Activates/deactivates safety interlocks
//! - Tracks interlock latency (fault detection → command block)
//! - Auto-resolves faults after a timeout (simulates ground team response)
//! - If fault response time > 100 ms → critical ground alert
//! - Logs all rejected operations with reasons

use crate::types::{FaultMessage, FaultType, Metrics};
use crate::{log_alert, log_info, log_warn};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::mpsc;

/// Faults resolve automatically after this many seconds (simulates operator response)
const AUTO_RESOLVE_SECS: u64 = 15;
/// If GCS takes longer than this to react, raise a critical ground alert
const CRITICAL_RESPONSE_MS: f64 = 100.0;

pub async fn run_fault_manager(
    mut fault_rx: mpsc::Receiver<FaultMessage>,
    interlock:    Arc<Mutex<bool>>,
    metrics:      Arc<Mutex<Metrics>>,
) {
    log_info!("FAULT_MGR", "Fault manager running");

    // Track active faults: (fault_type_str, detected_instant, auto_resolve_at)
    let mut active_faults: Vec<(String, Instant, tokio::time::Instant)> = Vec::new();

    loop {
        // ── Poll for new faults (non-blocking) ──────────────────────────────
        while let Ok(fault) = fault_rx.try_recv() {
            let detected_at = Instant::now();
            process_fault(&fault, detected_at, &interlock, &metrics, &mut active_faults).await;
        }

        // ── Auto-resolve expired faults ──────────────────────────────────────
        let now = tokio::time::Instant::now();
        let before = active_faults.len();
        active_faults.retain(|(_, _, resolve_at)| now < *resolve_at);
        let resolved = before - active_faults.len();

        if resolved > 0 {
            log_info!("FAULT_MGR", "{} fault(s) auto-resolved", resolved);
            let mut m = metrics.lock().unwrap();
            m.faults_resolved += resolved as u64;

            // Clear interlock only when no active faults remain
            if active_faults.is_empty() {
                *interlock.lock().unwrap() = false;
                log_info!("FAULT_MGR", "All faults resolved — interlock CLEARED");
            }
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
}

async fn process_fault(
    fault:         &FaultMessage,
    detected_at:   Instant,
    interlock:     &Arc<Mutex<bool>>,
    metrics:       &Arc<Mutex<Metrics>>,
    active_faults: &mut Vec<(String, Instant, tokio::time::Instant)>,
) {
    let fault_str = format!("{}", fault.fault_type);

    log_warn!(
        "FAULT_MGR",
        "FAULT received: type={} severity={} desc=\"{}\"",
        fault.fault_type, fault.severity, fault.description
    );

    metrics.lock().unwrap().faults_received += 1;

    // ── Interlock latency measurement ────────────────────────────────────────
    let interlock_start = Instant::now();

    if fault.requires_interlock {
        let was_active = *interlock.lock().unwrap();
        *interlock.lock().unwrap() = true;

        let interlock_lat_ms = interlock_start.elapsed().as_secs_f64() * 1_000.0;

        if !was_active {
            metrics.lock().unwrap().interlock_activations += 1;
            log_alert!(
                "FAULT_MGR",
                "INTERLOCK ACTIVATED for fault={} latency={:.3}ms",
                fault.fault_type, interlock_lat_ms
            );
        }
    }

    // ── Response-time check ──────────────────────────────────────────────────
    let response_ms = detected_at.elapsed().as_secs_f64() * 1_000.0;
    if response_ms > CRITICAL_RESPONSE_MS {
        log_alert!(
            "FAULT_MGR",
            "CRITICAL GROUND ALERT: fault response took {:.2}ms > {}ms threshold",
            response_ms, CRITICAL_RESPONSE_MS
        );
        metrics.lock().unwrap().critical_alerts += 1;
    }

    // ── Mission abort for severity 10 ────────────────────────────────────────
    if fault.severity >= 10 && fault.fault_type == FaultType::CommunicationLoss {
        log_alert!(
            "FAULT_MGR",
            "MISSION ABORT CONDITION — loss of contact, severity={}",
            fault.severity
        );
    }

    // ── Track recovery time ──────────────────────────────────────────────────
    let recovery_ms = detected_at.elapsed().as_secs_f64() * 1_000.0;
    {
        let mut m = metrics.lock().unwrap();
        m.total_fault_recovery_ms += recovery_ms;
        if recovery_ms > m.max_fault_recovery_ms {
            m.max_fault_recovery_ms = recovery_ms;
        }
    }

    // Register active fault for auto-resolve
    let resolve_at = tokio::time::Instant::now()
        + tokio::time::Duration::from_secs(AUTO_RESOLVE_SECS);
    active_faults.push((fault_str, detected_at, resolve_at));
}
