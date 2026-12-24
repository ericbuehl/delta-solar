use crate::{
    config::{Config, ConnectionMode, Inverter},
    protocol::{self, Command, Decoder},
    radio::{discard_ready_events, Channel, Transport, NOTIFY},
    reading::{Reading, Timing},
};
use anyhow::{bail, Context, Result};
use futures::StreamExt;
use std::time::Duration;
use tokio::time::{sleep, timeout, timeout_at, Instant};
use tracing::{debug, info, warn};

struct Session<D> {
    device: D,
    channel: Option<Channel>,
    started: Instant,
    reads: u64,
}

// Owned by one inverter task across polling cycles and retry attempts.
pub struct Connection<D> {
    session: Option<Session<D>>,
    connections: u64,
}

impl<D> Connection<D> {
    pub const fn new() -> Self {
        Self {
            session: None,
            connections: 0,
        }
    }

    pub const fn reconnects(&self) -> u64 {
        self.connections.saturating_sub(1)
    }

    pub async fn close(&mut self, transport: &impl Transport<Device = D>, config: &Config) {
        if let Some(session) = &self.session {
            transport.close(&session.device, config).await;
            self.session = None;
        }
    }

    pub async fn read(
        &mut self,
        transport: &impl Transport<Device = D>,
        config: &Config,
        inverter: &Inverter,
        deadline: Instant,
    ) -> Result<Reading> {
        let start = Instant::now();
        let mut reading = Reading::default();
        let session = match &mut self.session {
            Some(session) => session,
            slot @ None => {
                let device = transport
                    .connect(config, inverter, deadline, &mut reading.timing)
                    .await?;
                self.connections += 1;
                info!(
                    connection_ms = reading.timing.connect_attempt_ms,
                    scan_ms = reading.timing.scan_ms,
                    "Bluetooth connected"
                );
                slot.insert(Session {
                    device,
                    channel: None,
                    started: Instant::now(),
                    reads: 0,
                })
            }
        };
        let reused = session.channel.is_some();
        let result = timeout_at(deadline, session.collect(transport, config, &mut reading))
            .await
            .context("Measurement read timed out")
            .and_then(|result| result.context("Collect measurements"));

        if result.is_ok() {
            session.reads += 1;
        }
        reading.timing.uptime_seconds = session.started.elapsed().as_secs();
        let session_reads = session.reads;
        info!(
            reused,
            uptime_seconds = reading.timing.uptime_seconds,
            session_reads,
            reconnects = self.reconnects(),
            "Bluetooth session status"
        );
        if let Err(error) = &result {
            warn!(reason = %format_args!("{error:#}"), "Discarding Bluetooth session");
        }
        if config.connection_mode == ConnectionMode::PerPoll || result.is_err() {
            let disconnect_start = Instant::now();
            self.close(transport, config).await;
            reading.timing.disconnect_ms = disconnect_start.elapsed().as_millis();
        }
        result?;
        reading.timing.total_ms = start.elapsed().as_millis();
        Ok(reading)
    }
}

impl<D> Session<D> {
    async fn collect(
        &mut self,
        transport: &impl Transport<Device = D>,
        config: &Config,
        reading: &mut Reading,
    ) -> Result<()> {
        let reused = self.channel.is_some();
        let channel = match &mut self.channel {
            Some(channel) => {
                let connected =
                    timeout(Duration::from_secs(2), transport.is_connected(&self.device))
                        .await
                        .context("Connection check timed out")?
                        .context("Check idle connection")?;
                if !connected {
                    bail!("Inverter disconnected while idle");
                }
                // An idle link may have buffered a late reply from the previous poll.
                discard_ready_events(&mut channel.notifications)
                    .context("Drain idle notifications")?;
                channel
            }
            slot @ None => slot.insert(
                transport
                    .subscribe(&self.device, &mut reading.timing)
                    .await?,
            ),
        };

        debug!(stage = "read", "Reading measurements");
        let mut decoder = Decoder::default();
        let command_loop_start = Instant::now();
        let mut consecutive_timeouts = 0;
        for command in protocol::commands(reused) {
            reading.commands_requested += 1;
            let payload = command.payload;
            let write_start = Instant::now();
            let frame = command.frame();
            let write = transport.write(&self.device, &channel.write, &frame);
            if reused {
                timeout(Duration::from_secs(3), write)
                    .await
                    .context("Write on reused connection timed out")?
            } else {
                write.await
            }
            .context("Write Delta command")?;

            let response_start = Instant::now();
            let response = timeout(
                Duration::from_secs(2),
                channel.receive(&mut decoder, &command, reading),
            )
            .await;
            let elapsed = response_start.elapsed().as_millis();
            reading.timing.response_wait_ms += elapsed;
            if let Ok(result) = response {
                result?;
                consecutive_timeouts = 0;
            } else {
                reading.commands_timed_out += 1;
                consecutive_timeouts += 1;
                warn!(command = ?payload, response_ms = elapsed, "No response to command");
                // Leave time for a fresh connection when a stale link still reports connected.
                if reused && consecutive_timeouts >= 2 && reading.samples.is_empty() {
                    bail!("No replies on reused connection");
                }
            }

            reading.timing.pause(config.inter_command_sleep).await;
            if payload == [0, 9] {
                // The access packet after SerialNumber has no normal framed response.
                transport
                    .write(&self.device, &channel.write, protocol::ACCESS_PACKET)
                    .await?;
                reading.timing.pause(config.inter_command_sleep).await;
            }
            let elapsed = write_start.elapsed().as_millis();
            if elapsed > 1000 {
                reading
                    .timing
                    .slow_commands
                    .push((payload[0], payload[1], elapsed));
            }
        }
        reading.timing.command_ms = command_loop_start.elapsed().as_millis();
        if reading.samples.is_empty() {
            bail!("No usable measurements received");
        }
        Ok(())
    }
}

impl Timing {
    async fn pause(&mut self, duration: Duration) {
        let start = Instant::now();
        sleep(duration).await;
        self.sleep_ms += start.elapsed().as_millis();
    }
}

impl Channel {
    async fn receive(
        &mut self,
        decoder: &mut Decoder,
        command: &Command,
        reading: &mut Reading,
    ) -> Result<()> {
        let start = Instant::now();
        while let Some(notification) = self.notifications.next().await {
            if notification.uuid != NOTIFY {
                continue;
            }
            let mut matched = false;
            for reply in decoder.push(&notification.value) {
                if reply.id != command.payload[..2] {
                    continue;
                }
                // Unsupported or negative replies still acknowledge the command.
                matched = true;
                if let (Some((name, scale)), Some(raw)) =
                    (command.field, reply.value.filter(|v| *v >= 0))
                {
                    debug!(
                        command = ?command.payload,
                        response_ms = start.elapsed().as_millis(),
                        field = name,
                        raw,
                        "Command response"
                    );
                    #[expect(
                        clippy::cast_precision_loss,
                        reason = "Scaling and averaging use f64. Raw integers above 2^53 may round."
                    )]
                    let scaled = raw as f64 / scale;
                    reading.record(name, scaled);
                }
            }
            if matched {
                return Ok(());
            }
        }
        bail!("Bluetooth notification stream ended")
    }
}

#[cfg(test)]
mod tests;
