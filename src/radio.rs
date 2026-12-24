use crate::{
    config::{Config, DeviceId, Inverter},
    reading::Timing,
};
use anyhow::{bail, Context, Result};
use btleplug::{
    api::{
        Central, CentralEvent, Characteristic, Peripheral as _, ScanFilter, ValueNotification,
        WriteType,
    },
    platform::{Adapter, Peripheral},
};
use futures::{stream::BoxStream, FutureExt, Stream, StreamExt};
use std::time::Duration;
use tokio::{
    sync::Mutex,
    time::{sleep_until, timeout, timeout_at, Instant},
};
use tracing::{debug, info, warn};
use uuid::Uuid;

pub const WRITE: Uuid = uuid::uuid!("ee6d7171-88c6-11e8-b444-060400ef5315");
pub const NOTIFY: Uuid = uuid::uuid!("ee6d7172-88c6-11e8-b444-060400ef5315");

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

// BlueZ's events() starts with synthetic events for already-known peripherals.
// Drain those before starting discovery; they are not evidence of a fresh sighting.
pub fn discard_ready_events<S: Stream + Unpin>(events: &mut S) -> Result<()> {
    loop {
        match events.next().now_or_never() {
            Some(Some(_)) => {}
            Some(None) => bail!("Bluetooth event stream ended"),
            None => return Ok(()),
        }
    }
}

async fn wait_for_target<S, T, Id: PartialEq>(events: &mut S, target: Id) -> Result<T>
where
    S: Stream<Item = Option<(Id, T)>> + Unpin,
{
    while let Some(event) = events.next().await {
        let Some((address, device)) = event else {
            continue;
        };
        if address == target {
            return Ok(device);
        }
    }
    bail!("Bluetooth discovery event stream ended before target was observed")
}

// One coordinator owns adapter-wide discovery and connection establishment.
// The guard is released during GATT reads, allowing readings to overlap.
pub struct Radio {
    adapter: Adapter,
    ready_at: Mutex<Instant>,
}

impl Radio {
    pub fn new(adapter: Adapter) -> Self {
        Self {
            adapter,
            ready_at: Mutex::new(Instant::now()),
        }
    }

    async fn discover(&self, target: DeviceId) -> Result<Peripheral> {
        #[cfg(target_os = "macos")]
        let target = btleplug::platform::PeripheralId::from(target);

        // BlueZ starts the stream with known devices. Require a fresh sighting.
        let mut events = self
            .adapter
            .events()
            .await
            .context("Subscribe to discovery events")?;
        discard_ready_events(&mut events).context("Drain discovery events")?;
        self.adapter
            .start_scan(ScanFilter::default())
            .await
            .context("Start discovery")?;
        let sightings = events.then(|event| async {
            let (CentralEvent::DeviceDiscovered(id)
            | CentralEvent::DeviceUpdated(id)
            | CentralEvent::ManufacturerDataAdvertisement { id, .. }
            | CentralEvent::ServiceDataAdvertisement { id, .. }
            | CentralEvent::ServicesAdvertisement { id, .. }) = event
            else {
                return None;
            };
            match self.adapter.peripheral(&id).await {
                Ok(device) => {
                    #[cfg(target_os = "macos")]
                    let device_id = id;
                    #[cfg(not(target_os = "macos"))]
                    let device_id = device.address();
                    Some((device_id, device))
                }
                Err(error) => {
                    debug!(%error, "Discovery peripheral disappeared before lookup");
                    None
                }
            }
        });
        futures::pin_mut!(sightings);
        wait_for_target(&mut sightings, target).await
    }
}

async fn target_rssi(device: &Peripheral, deadline: Instant) -> Option<i16> {
    match timeout_at(
        deadline.min(Instant::now() + Duration::from_millis(250)),
        device.properties(),
    )
    .await
    {
        Ok(Ok(properties)) => properties.and_then(|properties| properties.rssi),
        Ok(Err(error)) => {
            debug!(%error, "Target RSSI unavailable");
            None
        }
        Err(_) => {
            debug!("Target RSSI lookup timed out");
            None
        }
    }
}

impl Transport for Radio {
    type Device = Peripheral;

    async fn connect(
        &self,
        config: &Config,
        inverter: &Inverter,
        deadline: Instant,
        timing: &mut Timing,
    ) -> Result<Peripheral> {
        let mut ready_at = timeout_at(deadline, self.ready_at.lock())
            .await
            .context("Timed out waiting for radio coordinator")?;
        timeout_at(deadline, sleep_until(*ready_at))
            .await
            .context("Radio cooldown exceeded polling budget")?;

        debug!(stage = "discovery", "Refreshing Bluetooth discovery");
        let scan_start = Instant::now();
        let discovered = timeout_at(
            deadline.min(scan_start + config.scan_duration),
            self.discover(inverter.device_id),
        )
        .await
        .context("Discovery timed out waiting for a fresh target sighting")
        .and_then(|result| result.context("Discover target inverter"));
        // Always stop discovery, including when subscription/start/sighting timed out.
        // Keep the coordinator locked until cleanup completes.
        timeout(Duration::from_secs(3), self.adapter.stop_scan())
            .await
            .context("Stop discovery timed out")?
            .context("Stop discovery failed")?;
        timing.scan_ms = scan_start.elapsed().as_millis();

        let rssi_dbm = match &discovered {
            Ok(device) => target_rssi(device, deadline).await,
            Err(_) => None,
        };
        info!(
            stage = "discovery",
            target_observed = discovered.is_ok(),
            scan_ms = timing.scan_ms,
            rssi_dbm = ?rssi_dbm,
            "Bluetooth discovery finished"
        );

        let device = discovered?;
        if Instant::now() >= deadline {
            bail!("Polling budget expired after discovery cleanup");
        }
        debug!(stage = "connect", "Establishing Bluetooth connection");
        let connect_start = Instant::now();
        let connected = timeout_at(
            deadline.min(Instant::now() + Duration::from_secs(10)),
            device.connect(),
        )
        .await
        .context("Bluetooth connection timed out")
        .and_then(|result| result.context("Bluetooth connection failed"));
        timing.connect_attempt_ms = connect_start.elapsed().as_millis();
        if let Err(error) = connected {
            warn!(stage = "connect", connection_ms = timing.connect_attempt_ms, rssi_dbm = ?rssi_dbm,
                error = %format_args!("{error:#}"), "Bluetooth connection attempt failed");
            disconnect(&device, config.disconnect_timeout, &mut ready_at).await;
            return Err(error);
        }
        Ok(device)
    }

    async fn is_connected(&self, device: &Peripheral) -> Result<bool> {
        Ok(device.is_connected().await?)
    }

    async fn subscribe(&self, device: &Peripheral, timing: &mut Timing) -> Result<Channel> {
        debug!(stage = "services", "Discovering GATT services");
        let discovery_start = Instant::now();
        device
            .discover_services()
            .await
            .context("Discover GATT services")?;
        timing.service_discovery_ms = discovery_start.elapsed().as_millis();

        let chars = device.characteristics();
        let write = chars
            .iter()
            .find(|c| c.uuid == WRITE)
            .context("Delta write characteristic missing")?;
        let notify = chars
            .iter()
            .find(|c| c.uuid == NOTIFY)
            .context("Delta notify characteristic missing")?;
        let sub_start = Instant::now();
        let notifications = device.notifications().await?;
        device
            .subscribe(notify)
            .await
            .context("Subscribe to measurements")?;
        timing.subscription_ms = sub_start.elapsed().as_millis();

        Ok(Channel {
            write: write.clone(),
            notifications,
        })
    }

    async fn write(
        &self,
        device: &Peripheral,
        characteristic: &Characteristic,
        data: &[u8],
    ) -> Result<()> {
        device
            .write(characteristic, data, WriteType::WithResponse)
            .await?;
        Ok(())
    }

    async fn close(&self, device: &Peripheral, config: &Config) {
        let mut ready_at = self.ready_at.lock().await;
        disconnect(device, config.disconnect_timeout, &mut ready_at).await;
    }
}

async fn disconnect(device: &Peripheral, limit: Duration, ready_at: &mut Instant) {
    info!(stage = "disconnect", "Disconnecting Bluetooth");
    match timeout(limit, device.disconnect()).await {
        Ok(Ok(())) => debug!("Bluetooth disconnected"),
        Ok(Err(error)) => {
            warn!(%error, "Bluetooth disconnect failed");
        }
        Err(_) => {
            warn!("Bluetooth disconnect timed out");
        }
    }

    *ready_at = Instant::now() + Duration::from_secs(2);
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::sleep;

    #[tokio::test(start_paused = true)]
    async fn discovery_ignores_initial_devices_and_waits_for_fresh_target() -> Result<()> {
        let target = "target";
        let other = "other";
        let (sender, mut sightings) = futures::channel::mpsc::unbounded();
        // BlueZ reports known peripherals immediately when events() is opened.
        sender.unbounded_send(Some((target, "stale handle")))?;
        discard_ready_events(&mut sightings)?;
        let advertising = async {
            sleep(Duration::from_secs(1)).await;
            sender.unbounded_send(None).unwrap();
            sender
                .unbounded_send(Some((other, "wrong device")))
                .unwrap();
            sleep(Duration::from_secs(1)).await;
            sender
                .unbounded_send(Some((target, "fresh handle")))
                .unwrap();
        };
        let (device, ()) = tokio::join!(wait_for_target(&mut sightings, target), advertising);
        assert_eq!(device?, "fresh handle");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_times_out_without_target_and_reports_closed_stream() -> Result<()> {
        let target = "target";
        let other = "other";
        let (sender, mut sightings) = futures::channel::mpsc::unbounded();
        sender.unbounded_send(Some((other, "wrong device")))?;
        let started = Instant::now();
        let result = timeout(
            Duration::from_secs(5),
            wait_for_target(&mut sightings, target),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        drop(sender);
        assert!(wait_for_target(&mut sightings, target).await.is_err());
        assert!(discard_ready_events(&mut sightings).is_err());
        Ok(())
    }
}
