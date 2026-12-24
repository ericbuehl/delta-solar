use super::*;
use crate::{
    config::test_config,
    radio::WRITE,
    retry::{retry_read, RetryStats},
};
use btleplug::api::{Characteristic, ValueNotification};
use futures::channel::mpsc;
use std::{
    cell::{Cell, RefCell},
    future::{ready, Future},
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    None,
    Disconnected,
    Silent,
    Partial,
    StuckWrite,
    ClosedStream,
}

#[derive(Default)]
struct Device {
    sender: RefCell<Option<mpsc::UnboundedSender<ValueNotification>>>,
    fault: Cell<Fault>,
}

impl Device {
    fn reply(&self, id: &[u8], raw: u16) {
        let mut frame = vec![2, 6, 1, 4, id[0], id[1]];
        frame.extend(raw.to_be_bytes());
        frame.extend(protocol::crc(&frame).to_le_bytes());
        frame.push(3);
        self.sender
            .borrow()
            .as_ref()
            .unwrap()
            .unbounded_send(ValueNotification {
                uuid: NOTIFY,
                value: frame,
            })
            .unwrap();
    }
}

#[derive(Default)]
struct FakeRadio {
    connections: Cell<u32>,
    subscriptions: Cell<u32>,
    handshakes: Cell<u32>,
    closes: Cell<u32>,
    fail_subscription: Cell<bool>,
}

impl Transport for FakeRadio {
    type Device = Device;

    fn connect(
        &self,
        _: &Config,
        _: &Inverter,
        _: Instant,
        _: &mut Timing,
    ) -> impl Future<Output = Result<Device>> {
        self.connections.set(self.connections.get() + 1);
        ready(Ok(Device::default()))
    }

    fn is_connected(&self, device: &Device) -> impl Future<Output = Result<bool>> {
        ready(Ok(!matches!(device.fault.get(), Fault::Disconnected)))
    }

    fn subscribe(&self, device: &Device, _: &mut Timing) -> impl Future<Output = Result<Channel>> {
        self.subscriptions.set(self.subscriptions.get() + 1);
        if self.fail_subscription.get() {
            return ready(Err(anyhow::anyhow!("Subscription failed")));
        }
        let (tx, rx) = mpsc::unbounded();
        device.sender.replace(Some(tx));
        ready(Ok(Channel {
            write: Characteristic {
                uuid: WRITE,
                service_uuid: uuid::Uuid::nil(),
                properties: btleplug::api::CharPropFlags::WRITE,
                descriptors: std::collections::BTreeSet::new(),
            },
            notifications: rx.boxed(),
        }))
    }

    async fn write(
        &self,
        device: &Device,
        characteristic: &Characteristic,
        data: &[u8],
    ) -> Result<()> {
        assert_eq!(characteristic.uuid, WRITE);
        match device.fault.get() {
            Fault::Disconnected => panic!("write on disconnected device"),
            Fault::StuckWrite => return futures::future::pending().await,
            Fault::Silent => return Ok(()),
            Fault::ClosedStream => {
                device.sender.take();
                return Ok(());
            }
            Fault::Partial => match &data[4..6] {
                [51, 1] => return Ok(()), // Missing
                [51, 2] => {
                    device.reply(&[51, 2], u16::MAX); // Signed -1
                    return Ok(());
                }
                [51, 3] => {
                    device.reply(&[51, 3], 0);
                    return Ok(());
                }
                _ => {}
            },
            Fault::None => {}
        }
        if data == [1, 101, 180, 52, 0, 1, 234, 60] {
            self.handshakes.set(self.handshakes.get() + 1);
        } else {
            device.reply(&data[4..6], 1500);
        }
        Ok(())
    }

    fn close(&self, _: &Device, _: &Config) -> impl Future<Output = ()> {
        self.closes.set(self.closes.get() + 1);
        ready(())
    }
}

fn inverter(serial: &str) -> Inverter {
    Inverter {
        serial: serial.to_string(),
        device_id: crate::config::DeviceId::default(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(45)
}

#[tokio::test(start_paused = true)]
async fn reuses_subscription_and_discards_idle_replies() -> Result<()> {
    let radio = FakeRadio::default();
    let config = test_config();
    let mut link = Connection::new();
    let a = inverter("a");
    assert_eq!(link.reconnects(), 0);
    let first = link.read(&radio, &config, &a, deadline()).await?;
    assert_eq!(link.reconnects(), 0);
    assert_eq!(first.commands_requested, 29);
    sleep(config.interval).await;
    link.session.as_ref().unwrap().device.reply(&[21, 45], 9900);
    let second = link.read(&radio, &config, &a, deadline()).await?;
    assert!(
        second.timing.uptime_seconds >= first.timing.uptime_seconds + config.interval.as_secs()
    );
    assert_eq!(link.reconnects(), 0);
    assert!((second.samples["DailyEnergy"].mean() - 1.5).abs() < f64::EPSILON);
    assert_eq!(second.samples["Power"].count, 2);
    assert_eq!(second.commands_requested, 26);
    assert_eq!(radio.connections.get(), 1);
    assert_eq!(radio.subscriptions.get(), 1);
    assert_eq!(radio.handshakes.get(), 1);
    assert_eq!(radio.closes.get(), 0);
    assert_eq!(link.session.as_ref().unwrap().reads, 2);
    link.close(&radio, &config).await;
    assert_eq!(radio.closes.get(), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stale_link_reconnects_within_cycle_without_disturbing_peer() -> Result<()> {
    for fault in [
        Fault::Disconnected,
        Fault::Silent,
        Fault::StuckWrite,
        Fault::ClosedStream,
    ] {
        let radio = FakeRadio::default();
        let config = test_config();
        let (a, b) = (inverter("a"), inverter("b"));
        let (mut one, mut two) = (Connection::new(), Connection::new());
        one.read(&radio, &config, &a, deadline()).await?;
        two.read(&radio, &config, &b, deadline()).await?;
        sleep(config.interval).await;
        one.session.as_ref().unwrap().device.fault.set(fault);
        let mut stats = RetryStats::default();
        let reading = retry_read(deadline(), &Semaphore::new(1), &mut stats, async |end| {
            one.read(&radio, &config, &a, end).await
        })
        .await?;
        assert_eq!(stats.attempts_used, 2);
        assert!((reading.samples["Power"].mean() - 1.5).abs() < f64::EPSILON);
        let peer = two.read(&radio, &config, &b, deadline()).await?;
        assert!(reading.timing.uptime_seconds < config.interval.as_secs());
        assert!(peer.timing.uptime_seconds >= config.interval.as_secs());
        assert_eq!(one.reconnects(), 1);
        assert_eq!(two.reconnects(), 0);
        assert_eq!(one.session.as_ref().unwrap().reads, 1);
        assert_eq!(two.session.as_ref().unwrap().reads, 2);
        assert_eq!(radio.connections.get(), 3);
        assert_eq!(radio.subscriptions.get(), 3);
        assert_eq!(radio.handshakes.get(), 3);
        assert_eq!(radio.closes.get(), 1);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_setup_and_expired_read_release_connection() {
    let radio = FakeRadio::default();
    let config = test_config();
    let mut link = Connection::new();
    radio.fail_subscription.set(true);
    assert!(link
        .read(&radio, &config, &inverter("a"), deadline())
        .await
        .is_err());
    assert!(link.session.is_none());
    radio.fail_subscription.set(false);
    let end = Instant::now() + Duration::from_millis(300);
    assert!(link
        .read(&radio, &config, &inverter("a"), end)
        .await
        .is_err());
    assert!(link.session.is_none());
    assert_eq!(radio.closes.get(), 2);
}

#[tokio::test(start_paused = true)]
async fn per_poll_still_disconnects_after_each_read() -> Result<()> {
    let radio = FakeRadio::default();
    let config = Config {
        connection_mode: ConnectionMode::PerPoll,
        ..test_config()
    };
    let mut link = Connection::new();
    for n in 1..=2 {
        link.read(&radio, &config, &inverter("a"), deadline())
            .await?;
        assert!(link.session.is_none());
        assert_eq!(radio.handshakes.get(), n);
        assert_eq!(radio.closes.get(), n);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn partial_read_counts_only_timeouts_and_keeps_zero_samples() -> Result<()> {
    let radio = FakeRadio::default();
    let config = test_config();
    let mut link = Connection::new();
    let a = inverter("a");
    link.read(&radio, &config, &a, deadline()).await?;
    link.session
        .as_ref()
        .unwrap()
        .device
        .fault
        .set(Fault::Partial);

    let reading = link.read(&radio, &config, &a, deadline()).await?;
    assert_eq!(reading.commands_timed_out, 2);
    assert_eq!(reading.timing.response_wait_ms, 4000);
    assert!(!reading.samples.contains_key("ACVoltage"));
    assert!(!reading.samples.contains_key("ACFrequency"));
    assert_eq!(reading.samples["ACCurrent"].count, 2);
    assert!(reading.samples["ACCurrent"].mean().abs() < f64::EPSILON);
    assert_eq!(radio.closes.get(), 0);
    Ok(())
}
