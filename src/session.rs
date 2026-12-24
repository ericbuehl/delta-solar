use super::{discard_ready_events, protocol, Config, Inverter, ReadQuality, Timing, NOTIFY};
use anyhow::{bail, Context, Result};
use btleplug::api::{Characteristic, ValueNotification};
use futures::{stream::BoxStream, StreamExt};
use std::{collections::BTreeMap, time::Duration};
use tokio::time::{sleep, timeout, timeout_at, Instant};
use tracing::{debug, info, warn};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionMode {
    Persistent,
    PerPoll,
}

impl std::str::FromStr for ConnectionMode {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "persistent" => Ok(Self::Persistent),
            "per_poll" => Ok(Self::PerPoll),
            _ => bail!("CONNECTION_MODE must be persistent or per_poll"),
        }
    }
}

pub struct Channel {
    pub write: Characteristic,
    pub notifications: BoxStream<'static, ValueNotification>,
}

pub trait Transport {
    type Device;
    async fn connect(
        &self,
        config: &Config,
        inverter: &Inverter,
        deadline: Instant,
        timing: &mut Timing,
    ) -> Result<Self::Device>;
    async fn is_connected(&self, device: &Self::Device) -> Result<bool>;
    async fn subscribe(&self, device: &Self::Device, timing: &mut Timing) -> Result<Channel>;
    async fn write(
        &self,
        device: &Self::Device,
        characteristic: &Characteristic,
        data: &[u8],
    ) -> Result<()>;
    async fn close(&self, device: &Self::Device, config: &Config);
}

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
    pub fn new() -> Self {
        Self {
            session: None,
            connections: 0,
        }
    }

    pub fn reconnects(&self) -> u64 {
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
    ) -> Result<(BTreeMap<String, f64>, ReadQuality, Timing)> {
        let start = Instant::now();
        let mut timing = Timing::default();
        if self.session.is_none() {
            let device = transport
                .connect(config, inverter, deadline, &mut timing)
                .await?;
            self.connections += 1;
            self.session = Some(Session {
                device,
                channel: None,
                started: Instant::now(),
                reads: 0,
            });
            info!(
                connection_ms = timing.connect_attempt_ms,
                scan_ms = timing.scan_ms,
                "Bluetooth connected"
            );
        }
        let reconnects = self.reconnects();
        let session = self.session.as_mut().unwrap();
        let reused = session.channel.is_some();
        let result = timeout_at(deadline, async {
            let channel = match &mut session.channel {
                Some(channel) => {
                    if !timeout(
                        Duration::from_secs(2),
                        transport.is_connected(&session.device),
                    )
                    .await
                    .context("Connection check timed out")?
                    .context("Check idle connection")?
                    {
                        bail!("Inverter disconnected while idle");
                    }
                    channel
                }
                slot @ None => {
                    slot.insert(transport.subscribe(&session.device, &mut timing).await?)
                }
            };
            collect(
                transport,
                &session.device,
                channel,
                config,
                &mut timing,
                reused,
            )
            .await
        })
        .await
        .context("Measurement read timed out")
        .and_then(|result| result.context("Collect measurements"));

        if result.is_ok() {
            session.reads += 1;
        }
        timing.uptime_seconds = session.started.elapsed().as_secs();
        info!(
            reused,
            uptime_seconds = timing.uptime_seconds,
            session_reads = session.reads,
            reconnects,
            "Bluetooth session status"
        );
        if let Err(error) = &result {
            warn!(reason = %format!("{error:#}"), "Discarding Bluetooth session");
        }
        if config.connection_mode == ConnectionMode::PerPoll || result.is_err() {
            let disconnect_start = Instant::now();
            self.close(transport, config).await;
            timing.disconnect_ms = disconnect_start.elapsed().as_millis() as u64;
        }
        let (fields, quality) = result?;
        timing.total_ms = start.elapsed().as_millis() as u64;
        Ok((fields, quality, timing))
    }
}

async fn collect<T: Transport>(
    transport: &T,
    device: &T::Device,
    channel: &mut Channel,
    config: &Config,
    timing: &mut Timing,
    reused: bool,
) -> Result<(BTreeMap<String, f64>, ReadQuality)> {
    debug!(stage = "read", "Reading measurements");
    let mut decoder = protocol::Decoder::default();
    let mut samples: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut quality = ReadQuality::default();
    // Upstream's access command, without replaying its captured clock-setting writes.
    let mut commands = Vec::new();
    if !reused {
        commands.extend([vec![0, 9], vec![120, 5], vec![100, 253, 25, 132]]);
    } else {
        // An idle link may have buffered a late reply from the previous poll.
        discard_ready_events(&mut channel.notifications).context("Drain idle notifications")?;
    }
    for _ in 0..2 {
        commands.extend(protocol::FIELDS.iter().map(|(_, a, b, _)| vec![*a, *b]));
    }
    let command_loop_start = Instant::now();
    let mut consecutive_timeouts = 0;
    for payload in commands {
        quality.commands_requested += 1;
        let write_start = Instant::now();
        let command = protocol::command(&payload);
        let write = transport.write(device, &channel.write, &command);
        if reused {
            timeout(Duration::from_secs(3), write)
                .await
                .context("Write on reused connection timed out")?
        } else {
            write.await
        }
        .context("Write Delta command")?;

        let response_start = Instant::now();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut matched = false;
        loop {
            let notification = match timeout(
                deadline.saturating_duration_since(Instant::now()),
                channel.notifications.next(),
            )
            .await
            {
                Ok(Some(n)) => n,
                Ok(None) => bail!("Bluetooth notification stream ended"),
                Err(_) => {
                    quality.commands_timed_out += 1;
                    consecutive_timeouts += 1;
                    let elapsed = response_start.elapsed().as_millis() as u64;
                    timing.response_wait_ms += elapsed;
                    warn!(
                        command = ?payload,
                        response_ms = elapsed,
                        "No response to command"
                    );
                    break;
                }
            };
            if notification.uuid != NOTIFY {
                continue;
            }
            for frame in decoder.push(&notification.value) {
                if frame[4..6] != payload[..2] {
                    continue;
                }
                matched = true;
                if let Some(raw) = protocol::value(&frame) {
                    if raw < 0 {
                        continue;
                    }
                    if let Some((name, _, _, scale)) = protocol::FIELDS
                        .iter()
                        .find(|(_, a, b, _)| *a == frame[4] && *b == frame[5])
                    {
                        let elapsed = response_start.elapsed().as_millis() as u64;
                        timing.response_wait_ms += elapsed;
                        debug!(
                            command = ?payload,
                            response_ms = elapsed,
                            field = %name,
                            raw = raw,
                            "Command response"
                        );
                        *quality.samples_by_field.entry((*name).into()).or_insert(0) += 1;
                        samples
                            .entry((*name).into())
                            .or_default()
                            .push(raw as f64 / scale);
                    }
                }
            }
            if matched {
                consecutive_timeouts = 0;
                break;
            }
        }

        // A stale link can still report connected. Leave time for a fresh attempt.
        if reused && consecutive_timeouts >= 2 && samples.is_empty() {
            bail!("No replies on reused connection");
        }

        let sleep_start = Instant::now();
        sleep(Duration::from_millis(config.inter_command_sleep_ms)).await;
        timing.sleep_ms += sleep_start.elapsed().as_millis() as u64;

        if payload == [0, 9] {
            // Nonstandard access packet captured by upstream immediately after
            // SerialNumber. Its response is not a normal Delta framed reading.
            transport
                .write(device, &channel.write, &[1, 101, 180, 52, 0, 1, 234, 60])
                .await?;
            let access_sleep_start = Instant::now();
            sleep(Duration::from_millis(config.inter_command_sleep_ms)).await;
            timing.sleep_ms += access_sleep_start.elapsed().as_millis() as u64;
        }

        // Track slow commands (>1 s end-to-end) for tuning.
        let command_elapsed = write_start.elapsed().as_millis() as u64;
        if command_elapsed > 1000 {
            timing
                .slow_commands
                .push((payload[0] as u16, payload[1] as u16, command_elapsed));
        }
    }
    timing.command_ms += command_loop_start.elapsed().as_millis() as u64;

    if samples.is_empty() {
        bail!("No usable measurements received");
    }
    let fields = samples
        .into_iter()
        .map(|(name, values)| (name, values.iter().sum::<f64>() / values.len() as f64))
        .collect();
    Ok((fields, quality))
}

#[cfg(test)]
mod tests;
