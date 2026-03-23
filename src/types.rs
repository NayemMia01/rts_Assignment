use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::time::Instant;

// ── Sensor / Telemetry ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SensorType {
    Thermal,
    Attitude,
    Power,
}

impl std::fmt::Display for SensorType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SensorType::Thermal  => write!(f, "Thermal"),
            SensorType::Attitude => write!(f, "Attitude"),
            SensorType::Power    => write!(f, "Power"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryPacket {
    pub seq_num:             u64,
    pub sensor_type:         SensorType,
    pub value:               f64,
    pub satellite_timestamp: DateTime<Utc>,
    /// Nominal send interval in ms (so GCS can compute drift)
    pub expected_interval_ms: u64,
    /// Set by OCS fault injector
    pub is_corrupted:        bool,
}

// ── Commands ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CommandType {
    AdjustAntenna,
    ThermalControl,
    PowerManagement,
    DataDownlink,
    EmergencyShutdown,
}

impl std::fmt::Display for CommandType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommandType::AdjustAntenna    => write!(f, "AdjustAntenna"),
            CommandType::ThermalControl   => write!(f, "ThermalControl"),
            CommandType::PowerManagement  => write!(f, "PowerManagement"),
            CommandType::DataDownlink     => write!(f, "DataDownlink"),
            CommandType::EmergencyShutdown => write!(f, "EmergencyShutdown"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Command {
    pub id:          u64,
    pub cmd_type:    CommandType,
    /// 1 = highest priority
    pub priority:    u8,
    /// Max allowed time from creation to dispatch (ms)
    pub deadline_ms: u64,
    pub is_urgent:   bool,
    pub created_at:  Instant,
}

// ── Faults ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum FaultType {
    SensorFailure,
    ThermalCritical,
    PowerLow,
    CommunicationLoss,
    DataCorruption,
    MissionAbort,
}

impl std::fmt::Display for FaultType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FaultType::SensorFailure    => write!(f, "SensorFailure"),
            FaultType::ThermalCritical  => write!(f, "ThermalCritical"),
            FaultType::PowerLow         => write!(f, "PowerLow"),
            FaultType::CommunicationLoss => write!(f, "CommunicationLoss"),
            FaultType::DataCorruption   => write!(f, "DataCorruption"),
            FaultType::MissionAbort     => write!(f, "MissionAbort"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultMessage {
    pub fault_type:         FaultType,
    /// 1–10, 10 = most severe
    pub severity:           u8,
    pub timestamp:          DateTime<Utc>,
    pub description:        String,
    /// When true the fault manager activates an interlock
    pub requires_interlock: bool,
}

// ── Performance metrics (shared state) ───────────────────────────────────────

#[derive(Debug, Default, Clone)]
pub struct Metrics {
    // Telemetry
    pub packets_received:        u64,
    pub packets_missed:          u64,
    pub total_decode_latency_ms: f64,
    pub max_decode_latency_ms:   f64,
    pub decode_count:            u64,
    /// Each element is drift (ms) for one packet (actual – expected arrival)
    pub reception_drifts:        Vec<f64>,

    // Commands
    pub commands_dispatched:        u64,
    pub commands_rejected:          u64,
    pub commands_missed_deadline:   u64,
    pub total_dispatch_latency_ms:  f64,
    pub dispatch_count:             u64,
    /// Interval between successive dispatches (ms) – used for jitter
    pub command_intervals:          Vec<f64>,

    // Faults
    pub faults_received:        u64,
    pub faults_resolved:        u64,
    pub total_fault_recovery_ms: f64,
    pub max_fault_recovery_ms:  f64,
    pub critical_alerts:        u64,

    // System
    pub loss_of_contact_events: u64,
    pub interlock_activations:  u64,
}

impl Metrics {
    pub fn avg_decode_latency_ms(&self) -> f64 {
        if self.decode_count == 0 { 0.0 }
        else { self.total_decode_latency_ms / self.decode_count as f64 }
    }

    pub fn avg_dispatch_latency_ms(&self) -> f64 {
        if self.dispatch_count == 0 { 0.0 }
        else { self.total_dispatch_latency_ms / self.dispatch_count as f64 }
    }

    pub fn avg_fault_recovery_ms(&self) -> f64 {
        if self.faults_resolved == 0 { 0.0 }
        else { self.total_fault_recovery_ms / self.faults_resolved as f64 }
    }

    /// Standard deviation of reception drifts = reception jitter
    pub fn reception_jitter_ms(&self) -> f64 {
        std_dev(&self.reception_drifts)
    }

    /// Standard deviation of command dispatch intervals = uplink jitter
    pub fn command_jitter_ms(&self) -> f64 {
        std_dev(&self.command_intervals)
    }
}

fn std_dev(data: &[f64]) -> f64 {
    if data.len() < 2 {
        return 0.0;
    }
    let mean = data.iter().sum::<f64>() / data.len() as f64;
    let variance = data.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / data.len() as f64;
    variance.sqrt()
}
