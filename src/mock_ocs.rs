//! Mock OCS (Satellite Onboard Control System) — standalone test harness
//!
//! Simulates Student A's OCS for standalone GCS testing:
//!   • Sends three sensor streams (Thermal 200 ms, Attitude 100 ms, Power 500 ms)
//!   • Every 60 s injects fault scenarios:
//!       – Corrupted packet
//!       – 3 dropped packets (triggers loss-of-contact)
//!       – Thermal spike (> 85 °C)
//!       – Power drop (< 20 %)

use crate::telemetry::LISTEN_ADDR;
use crate::types::{SensorType, TelemetryPacket};
use crate::{log_error, log_info, log_warn};
use chrono::Utc;
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

pub async fn run() {
    // Give the GCS listener a moment to bind
    tokio::time::sleep(Duration::from_millis(200)).await;

    log_info!("MOCK_OCS", "Connecting to GCS telemetry at {}", LISTEN_ADDR);
    let stream = loop {
        match TcpStream::connect(LISTEN_ADDR).await {
            Ok(s)  => break s,
            Err(e) => {
                log_warn!("MOCK_OCS", "Connect failed ({}); retrying…", e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    log_info!("MOCK_OCS", "Connected to GCS");

    let mut writer = tokio::io::BufWriter::new(stream);

    // Per-sensor state
    struct SensorState {
        sensor_type:  SensorType,
        seq:          u64,
        interval_ms:  u64,
        next_send:    Instant,
        base_value:   f64,
        value_range:  f64,
    }

    let mut sensors = vec![
        SensorState {
            sensor_type: SensorType::Thermal,
            seq:         0,
            interval_ms: 200,
            next_send:   Instant::now(),
            base_value:  65.0,   // °C
            value_range: 15.0,
        },
        SensorState {
            sensor_type: SensorType::Attitude,
            seq:         0,
            interval_ms: 100,
            next_send:   Instant::now(),
            base_value:  45.0,   // degrees
            value_range: 20.0,
        },
        SensorState {
            sensor_type: SensorType::Power,
            seq:         0,
            interval_ms: 500,
            next_send:   Instant::now(),
            base_value:  75.0,   // %
            value_range: 25.0,
        },
    ];

    let sim_start   = Instant::now();
    let mut fault_injected_at: Option<Instant> = None;
    let mut rng = StdRng::from_entropy();

    loop {
        let now = Instant::now();

        // ── Fault injection every 60 s ───────────────────────────────────────
        let elapsed = sim_start.elapsed().as_secs();
        let should_inject = match fault_injected_at {
            None                => elapsed >= 60,
            Some(last)          => last.elapsed().as_secs() >= 60,
        };

        if should_inject {
            log_warn!("MOCK_OCS", "=== FAULT INJECTION CYCLE ===");
            fault_injected_at = Some(Instant::now());

            // Scenario 1: Corrupted thermal packet
            let corrupt_pkt = TelemetryPacket {
                seq_num:              999_999,
                sensor_type:          SensorType::Thermal,
                value:                65.0,
                satellite_timestamp:  Utc::now(),
                expected_interval_ms: 200,
                is_corrupted:         true,
            };
            send_packet(&mut writer, &corrupt_pkt).await;

            // Scenario 2: Thermal spike (triggers safety alert)
            let spike = TelemetryPacket {
                seq_num:              999_998,
                sensor_type:          SensorType::Thermal,
                value:                92.5,
                satellite_timestamp:  Utc::now(),
                expected_interval_ms: 200,
                is_corrupted:         false,
            };
            send_packet(&mut writer, &spike).await;

            // Scenario 3: Power drop
            let power_drop = TelemetryPacket {
                seq_num:              999_997,
                sensor_type:          SensorType::Power,
                value:                12.0,
                satellite_timestamp:  Utc::now(),
                expected_interval_ms: 500,
                is_corrupted:         false,
            };
            send_packet(&mut writer, &power_drop).await;

            // Scenario 4: Drop 3 consecutive packets (loss of contact) via 600 ms silence
            log_warn!("MOCK_OCS", "Simulating packet drop (600 ms silence)…");
            tokio::time::sleep(Duration::from_millis(600)).await;
        }

        // ── Normal sensor transmission ────────────────────────────────────────
        for s in &mut sensors {
            if now >= s.next_send {
                let noise: f64 = rng.gen_range(-1.0..1.0);
                let value = s.base_value + noise * s.value_range * 0.1;

                let pkt = TelemetryPacket {
                    seq_num:              s.seq,
                    sensor_type:          s.sensor_type.clone(),
                    value,
                    satellite_timestamp:  Utc::now(),
                    expected_interval_ms: s.interval_ms,
                    is_corrupted:         false,
                };

                send_packet(&mut writer, &pkt).await;
                s.seq      += 1;
                s.next_send += Duration::from_millis(s.interval_ms);
            }
        }

        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn send_packet(
    writer: &mut tokio::io::BufWriter<TcpStream>,
    pkt:    &TelemetryPacket,
) {
    match serde_json::to_string(pkt) {
        Ok(json) => {
            let line = format!("{json}\n");
            if let Err(e) = writer.write_all(line.as_bytes()).await {
                log_error!("MOCK_OCS", "Write error: {}", e);
                return;
            }
            if let Err(e) = writer.flush().await {
                log_error!("MOCK_OCS", "Flush error: {}", e);
            }
        }
        Err(e) => log_error!("MOCK_OCS", "Serialization error: {}", e),
    }
}
