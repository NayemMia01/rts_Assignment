//! Command Uplink Scheduler (Student B – GCS)
//!
//! - Generates a real-time command schedule (periodic tasks)
//! - Priority queue: lower `priority` number = dispatched first (Rate-Monotonic style)
//! - Urgent commands must be dispatched within ≤ 2 ms
//! - Checks safety interlock before every dispatch; blocked commands are logged
//! - Logs deadline adherence and rejection reasons

use crate::types::{Command, CommandType, Metrics};
use crate::{log_alert, log_info, log_warn};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const URGENT_DEADLINE_MS: f64 = 2.0;

// ── Priority-queue wrapper ────────────────────────────────────────────────────

struct PrioritizedCommand(Command);

impl PartialEq for PrioritizedCommand {
    fn eq(&self, other: &Self) -> bool {
        self.0.priority == other.0.priority
            && self.0.created_at == other.0.created_at
    }
}
impl Eq for PrioritizedCommand {}

impl PartialOrd for PrioritizedCommand {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PrioritizedCommand {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap is a max-heap; lower priority number → pop first
        other
            .0
            .priority
            .cmp(&self.0.priority)
            // Tie-break: earlier creation time → pop first
            .then_with(|| other.0.created_at.cmp(&self.0.created_at))
    }
}

// ── Generator: periodic command schedule ─────────────────────────────────────

/// Generates commands on a fixed schedule and sends them to the dispatcher.
pub async fn run_generator(tx: mpsc::Sender<Command>) {
    // (type, priority, deadline_ms, is_urgent, interval_ms)
    let schedule: &[(CommandType, u8, u64, bool, u64)] = &[
        (CommandType::ThermalControl,   1, 10,  true,  1_000),
        (CommandType::PowerManagement,  2, 30,  false, 2_000),
        (CommandType::AdjustAntenna,    3, 50,  false, 3_000),
        (CommandType::DataDownlink,     4, 100, false, 5_000),
    ];

    // Track when each command type is next due
    let mut next_due: Vec<Instant> = schedule
        .iter()
        .map(|s| Instant::now() + Duration::from_millis(s.4))
        .collect();

    let mut cmd_id: u64 = 1;

    loop {
        let now = Instant::now();
        for (i, &(ref cmd_type, priority, deadline_ms, is_urgent, interval_ms)) in
            schedule.iter().enumerate()
        {
            if now >= next_due[i] {
                let cmd = Command {
                    id:          cmd_id,
                    cmd_type:    cmd_type.clone(),
                    priority,
                    deadline_ms,
                    is_urgent,
                    created_at:  Instant::now(),
                };
                log_info!(
                    "CMD_GEN",
                    "Scheduled cmd id={} type={} priority={} urgent={}",
                    cmd.id, cmd.cmd_type, cmd.priority, cmd.is_urgent
                );
                if tx.send(cmd).await.is_err() {
                    return; // dispatcher shut down
                }
                cmd_id += 1;
                next_due[i] += Duration::from_millis(interval_ms);
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

// ── Dispatcher ────────────────────────────────────────────────────────────────

/// Receives commands, prioritises them, checks safety interlocks, dispatches.
pub async fn run_dispatcher(
    mut rx:   mpsc::Receiver<Command>,
    interlock: Arc<Mutex<bool>>,
    metrics:   Arc<Mutex<Metrics>>,
) {
    let mut queue: BinaryHeap<PrioritizedCommand> = BinaryHeap::new();
    let mut last_dispatch: Option<Instant> = None;

    loop {
        // ── Drain channel into local priority queue ──────────────────────────
        loop {
            match rx.try_recv() {
                Ok(cmd)  => queue.push(PrioritizedCommand(cmd)),
                Err(_)   => break,
            }
        }

        if let Some(PrioritizedCommand(cmd)) = queue.pop() {
            let wait_ms = cmd.created_at.elapsed().as_secs_f64() * 1_000.0;

            // ── Interlock check ──────────────────────────────────────────────
            let interlock_active = *interlock.lock().unwrap();
            if interlock_active && cmd.cmd_type != CommandType::EmergencyShutdown {
                log_warn!(
                    "CMD_DISP",
                    "REJECTED (interlock) id={} type={} reason=SafetyInterlockActive",
                    cmd.id, cmd.cmd_type
                );
                metrics.lock().unwrap().commands_rejected += 1;
                // Still consume; re-enqueue logic would go here in a real system
                continue;
            }

            // ── Deadline check ───────────────────────────────────────────────
            let deadline = if cmd.is_urgent {
                URGENT_DEADLINE_MS
            } else {
                cmd.deadline_ms as f64
            };

            if wait_ms > deadline {
                log_warn!(
                    "CMD_DISP",
                    "DEADLINE MISSED id={} type={} waited={:.2}ms deadline={:.0}ms",
                    cmd.id, cmd.cmd_type, wait_ms, deadline
                );
                metrics.lock().unwrap().commands_missed_deadline += 1;
            }

            // ── Dispatch ─────────────────────────────────────────────────────
            let dispatch_start = Instant::now();

            // (In a real system: write JSON command to satellite TCP socket)
            log_info!(
                "CMD_DISP",
                "DISPATCHED id={} type={} priority={} wait={:.3}ms",
                cmd.id, cmd.cmd_type, cmd.priority, wait_ms
            );

            let dispatch_lat_ms = dispatch_start.elapsed().as_secs_f64() * 1_000.0;

            if cmd.is_urgent && wait_ms > URGENT_DEADLINE_MS {
                log_alert!(
                    "CMD_DISP",
                    "URGENT deadline breach id={} type={} wait={:.3}ms",
                    cmd.id, cmd.cmd_type, wait_ms
                );
            }

            // ── Update metrics ────────────────────────────────────────────────
            {
                let mut m = metrics.lock().unwrap();
                m.commands_dispatched      += 1;
                m.total_dispatch_latency_ms += dispatch_lat_ms;
                m.dispatch_count           += 1;
                if let Some(prev) = last_dispatch {
                    let interval_ms = prev.elapsed().as_secs_f64() * 1_000.0;
                    m.command_intervals.push(interval_ms);
                }
            }
            last_dispatch = Some(Instant::now());
        } else {
            // No commands ready — yield to scheduler
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
