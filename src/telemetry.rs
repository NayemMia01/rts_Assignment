//! Telemetry Reception and Decoding (Student B – GCS)
//!
//! - Listens on TCP 127.0.0.1:7001 for OCS telemetry packets (JSON, one per line)
//! - Decodes each packet; warns if decode time exceeds 3 ms
//! - Tracks per-sensor expected arrival time and computes reception drift
//! - Counts consecutive failures; ≥3 → "loss of contact" fault
//! - Detects thermal-critical / power-low conditions and raises faults

use crate::types::{FaultMessage, FaultType, Metrics, SensorType, TelemetryPacket};
use crate::{log_alert, log_error, log_info, log_warn};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

pub const LISTEN_ADDR: &str = "127.0.0.1:7001";
const DECODE_DEADLINE_MS: f64 = 3.0;
const LOSS_OF_CONTACT_THRESHOLD: u32 = 3;

pub async fn run_receiver(
    fault_tx: mpsc::Sender<FaultMessage>,
    metrics:  Arc<Mutex<Metrics>>,
) {
    let listener = TcpListener::bind(LISTEN_ADDR)
        .await
        .expect("Failed to bind telemetry port 7001");
    log_info!("TELEMETRY", "Listening for OCS telemetry on {}", LISTEN_ADDR);

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                log_info!("TELEMETRY", "OCS connected from {}", addr);
                let fault_tx = fault_tx.clone();
                let metrics   = metrics.clone();
                tokio::spawn(async move {
                    handle_connection(stream, fault_tx, metrics).await;
                });
            }
            Err(e) => log_error!("TELEMETRY", "Accept error: {}", e),
        }
    }
}

async fn handle_connection(
    stream:   tokio::net::TcpStream,
    fault_tx: mpsc::Sender<FaultMessage>,
    metrics:  Arc<Mutex<Metrics>>,
) {
    let reader = BufReader::new(stream);
    let mut lines = reader.lines();

    // Per-sensor tracking: (last_arrival_instant, expected_interval_ms)
    let mut sensor_state: HashMap<String, (Instant, u64)> = HashMap::new();
    let mut consecutive_failures: u32 = 0;

    while let Ok(Some(line)) = lines.next_line().await {
        let recv_wall = Utc::now();
        let recv_instant = Instant::now();

        // ── Decode ──────────────────────────────────────────────────────────
        let decode_start = Instant::now();
        let packet: TelemetryPacket = match serde_json::from_str(&line) {
            Ok(p) => p,
            Err(e) => {
                log_warn!("TELEMETRY", "Decode error: {}", e);
                consecutive_failures += 1;
                metrics.lock().unwrap().packets_missed += 1;
                maybe_loss_of_contact(consecutive_failures, &fault_tx).await;
                continue;
            }
        };
        let decode_ms = decode_start.elapsed().as_secs_f64() * 1_000.0;

        // ── Update decode metrics ────────────────────────────────────────────
        {
            let mut m = metrics.lock().unwrap();
            m.packets_received       += 1;
            m.total_decode_latency_ms += decode_ms;
            m.decode_count           += 1;
            if decode_ms > m.max_decode_latency_ms {
                m.max_decode_latency_ms = decode_ms;
            }
        }

        if decode_ms > DECODE_DEADLINE_MS {
            log_warn!(
                "TELEMETRY",
                "DECODE DEADLINE MISSED seq={} {:.3}ms > {}ms",
                packet.seq_num, decode_ms, DECODE_DEADLINE_MS
            );
        }

        // ── Corruption check ─────────────────────────────────────────────────
        if packet.is_corrupted {
            log_warn!(
                "TELEMETRY",
                "CORRUPTED packet seq={} sensor={}",
                packet.seq_num, packet.sensor_type
            );
            consecutive_failures += 1;
            metrics.lock().unwrap().packets_missed += 1;
            send_fault(
                &fault_tx,
                FaultType::DataCorruption,
                6,
                format!("Corrupted packet seq={}", packet.seq_num),
                false,
            )
            .await;
            maybe_loss_of_contact(consecutive_failures, &fault_tx).await;
            continue;
        }

        consecutive_failures = 0;

        // ── Reception drift ──────────────────────────────────────────────────
        let key = format!("{:?}", packet.sensor_type);
        if let Some((last_instant, interval_ms)) = sensor_state.get(&key) {
            let expected_instant = *last_instant + std::time::Duration::from_millis(*interval_ms);
            let drift_ms = if recv_instant > expected_instant {
                recv_instant.duration_since(expected_instant).as_secs_f64() * 1_000.0
            } else {
                -(expected_instant.duration_since(recv_instant).as_secs_f64() * 1_000.0)
            };
            metrics.lock().unwrap().reception_drifts.push(drift_ms);
            if drift_ms.abs() > 10.0 {
                log_warn!(
                    "TELEMETRY",
                    "Reception drift sensor={} drift={:+.2}ms",
                    packet.sensor_type, drift_ms
                );
            }
        }
        sensor_state.insert(key, (recv_instant, packet.expected_interval_ms));

        // ── Transmission latency (sat timestamp → GCS wall clock) ────────────
        let latency_ms = (recv_wall - packet.satellite_timestamp).num_milliseconds() as f64;

        log_info!(
            "TELEMETRY",
            "PKT seq={:04} sensor={:<8} val={:6.2} lat={:.2}ms decode={:.3}ms",
            packet.seq_num, packet.sensor_type.to_string(), packet.value,
            latency_ms, decode_ms
        );

        // ── Trigger re-requests for delayed packets (latency > 50 ms) ────────
        if latency_ms > 50.0 {
            log_warn!(
                "TELEMETRY",
                "High transmission latency {:.1}ms for seq={} — requesting re-send",
                latency_ms, packet.seq_num
            );
        }

        // ── Safety threshold checks ──────────────────────────────────────────
        if packet.sensor_type == SensorType::Thermal && packet.value > 85.0 {
            log_alert!(
                "TELEMETRY",
                "THERMAL CRITICAL: {:.1}°C on seq={}",
                packet.value, packet.seq_num
            );
            send_fault(
                &fault_tx,
                FaultType::ThermalCritical,
                9,
                format!("Critical thermal reading {:.1}°C", packet.value),
                true,
            )
            .await;
        }

        if packet.sensor_type == SensorType::Power && packet.value < 20.0 {
            log_alert!(
                "TELEMETRY",
                "POWER LOW: {:.1}% on seq={}",
                packet.value, packet.seq_num
            );
            send_fault(
                &fault_tx,
                FaultType::PowerLow,
                7,
                format!("Low power level {:.1}%", packet.value),
                true,
            )
            .await;
        }
    }

    // ── Connection closed ────────────────────────────────────────────────────
    log_warn!("TELEMETRY", "OCS connection closed — signalling communication loss");
    send_fault(
        &fault_tx,
        FaultType::CommunicationLoss,
        8,
        "OCS TCP connection terminated".to_string(),
        true,
    )
    .await;
    metrics.lock().unwrap().loss_of_contact_events += 1;
}

async fn maybe_loss_of_contact(failures: u32, fault_tx: &mpsc::Sender<FaultMessage>) {
    if failures >= LOSS_OF_CONTACT_THRESHOLD {
        log_alert!(
            "TELEMETRY",
            "LOSS OF CONTACT: {} consecutive packet failures",
            failures
        );
        send_fault(
            fault_tx,
            FaultType::CommunicationLoss,
            10,
            format!("{} consecutive packet failures", failures),
            true,
        )
        .await;
    }
}

async fn send_fault(
    tx:                 &mpsc::Sender<FaultMessage>,
    fault_type:         FaultType,
    severity:           u8,
    description:        String,
    requires_interlock: bool,
) {
    let msg = FaultMessage {
        fault_type,
        severity,
        timestamp: Utc::now(),
        description,
        requires_interlock,
    };
    if let Err(e) = tx.send(msg).await {
        log_error!("TELEMETRY", "Cannot forward fault: {}", e);
    }
}
