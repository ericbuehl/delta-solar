use std::collections::BTreeMap;
use tracing::info;

// Timings for a single successful attempt, including connection setup when needed.
#[derive(Default)]
pub struct Timing {
    pub uptime_seconds: u64,
    pub scan_ms: u128,
    pub connect_attempt_ms: u128,
    pub service_discovery_ms: u128,
    pub subscription_ms: u128,
    pub command_ms: u128,
    pub sleep_ms: u128,
    pub response_wait_ms: u128,
    pub disconnect_ms: u128,
    pub total_ms: u128,
    pub slow_commands: Vec<(u8, u8, u128)>,
}

#[derive(Default)]
pub struct Samples {
    sum: f64,
    pub count: u32,
}

impl Samples {
    pub fn mean(&self) -> f64 {
        self.sum / f64::from(self.count)
    }
}

#[derive(Default)]
pub struct Reading {
    pub samples: BTreeMap<&'static str, Samples>,
    pub commands_requested: u32,
    pub commands_timed_out: u32,
    pub timing: Timing,
}

impl Reading {
    pub fn record(&mut self, name: &'static str, value: f64) {
        let samples = self.samples.entry(name).or_default();
        samples.sum += value;
        samples.count += 1;
    }

    pub fn log(&self) {
        let timing = &self.timing;
        let samples = self
            .samples
            .iter()
            .map(|(name, samples)| format!("{name}:{}", samples.count))
            .collect::<Vec<_>>()
            .join(",");
        let fields = self
            .samples
            .iter()
            .map(|(name, samples)| format!("{name}={:.3}", samples.mean()))
            .collect::<Vec<_>>()
            .join(" ");
        let slow: Vec<_> = timing
            .slow_commands
            .iter()
            .map(|(a, b, ms)| format!("{a},{b}:{ms}ms"))
            .collect();
        info!(
            %fields,
            %samples,
            commands_requested = self.commands_requested,
            commands_timed_out = self.commands_timed_out,
            complete = self.commands_timed_out == 0,
            total_ms = timing.total_ms,
            connection_ms = timing.connect_attempt_ms,
            scan_ms = timing.scan_ms,
            service_discovery_ms = timing.service_discovery_ms,
            subscription_ms = timing.subscription_ms,
            command_ms = timing.command_ms,
            sleep_ms = timing.sleep_ms,
            response_wait_ms = timing.response_wait_ms,
            disconnect_ms = timing.disconnect_ms,
            slow_commands = ?slow,
            "Queued measurements",
        );
    }
}
