use super::*;
use crate::{retry_read, test_config, RetryStats, WRITE};
use futures::channel::mpsc;
use std::cell::{Cell, RefCell};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    None,
    Disconnected,
    Silent,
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

    async fn connect(
        &self,
        _: &Config,
        _: &Inverter,
        _: Instant,
        _: &mut Timing,
    ) -> Result<Device> {
        self.connections.set(self.connections.get() + 1);
        Ok(Device::default())
    }

    async fn is_connected(&self, device: &Device) -> Result<bool> {
        Ok(!matches!(device.fault.get(), Fault::Disconnected))
    }

    async fn subscribe(&self, device: &Device, _: &mut Timing) -> Result<Channel> {
        self.subscriptions.set(self.subscriptions.get() + 1);
        if self.fail_subscription.get() {
            bail!("Subscription failed");
        }
        let (tx, rx) = mpsc::unbounded();
        device.sender.replace(Some(tx));
        Ok(Channel {
            write: Characteristic {
                uuid: WRITE,
                service_uuid: uuid::Uuid::nil(),
                properties: btleplug::api::CharPropFlags::WRITE,
                descriptors: Default::default(),
            },
            notifications: rx.boxed(),
        })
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
            Fault::None => {}
        }
        if data == [1, 101, 180, 52, 0, 1, 234, 60] {
            self.handshakes.set(self.handshakes.get() + 1);
        } else {
            device.reply(&data[4..6], 1500);
        }
        Ok(())
    }

    async fn close(&self, _: &Device, _: &Config) {
        self.closes.set(self.closes.get() + 1);
    }
}

fn inverter(serial: &str) -> Inverter {
    Inverter {
        serial: serial.to_string(),
        mac: String::new(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(45)
}

#[test]
fn connection_modes() {
    assert_eq!(
        "persistent".parse::<ConnectionMode>().unwrap(),
        ConnectionMode::Persistent
    );
    assert_eq!(
        "per_poll".parse::<ConnectionMode>().unwrap(),
        ConnectionMode::PerPoll
    );
    assert!("invalid".parse::<ConnectionMode>().is_err());
}

#[tokio::test(start_paused = true)]
async fn reuses_subscription_and_discards_idle_replies() -> Result<()> {
    let radio = FakeRadio::default();
    let config = test_config();
    let mut link = Connection::new();
    let a = inverter("a");
    assert_eq!(link.reconnects(), 0);
    let (_, first, first_timing) = link.read(&radio, &config, &a, deadline()).await?;
    assert_eq!(link.reconnects(), 0);
    assert_eq!(first.commands_requested, 29);
    sleep(config.interval).await;
    link.session.as_ref().unwrap().device.reply(&[21, 45], 9900);
    let (fields, second, second_timing) = link.read(&radio, &config, &a, deadline()).await?;
    assert!(
        second_timing.uptime_seconds >= first_timing.uptime_seconds + config.interval.as_secs()
    );
    assert_eq!(link.reconnects(), 0);
    assert_eq!(fields["DailyEnergy"], 1.5);
    assert_eq!(second.samples_by_field["Power"], 2);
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
        let (fields, _, timing) =
            retry_read(deadline(), &Semaphore::new(1), &mut stats, async |end| {
                one.read(&radio, &config, &a, end).await
            })
            .await?;
        assert_eq!(stats.attempts_used, 2);
        assert_eq!(fields["Power"], 1.5);
        let (_, _, peer) = two.read(&radio, &config, &b, deadline()).await?;
        assert!(timing.uptime_seconds < config.interval.as_secs());
        assert!(peer.uptime_seconds >= config.interval.as_secs());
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
