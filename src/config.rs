use anyhow::{bail, ensure, Context, Result};
use std::{env, num::NonZeroU64, path::PathBuf, time::Duration};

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

// CoreBluetooth exposes a Mac-local peripheral UUID instead of a hardware address.
#[cfg(target_os = "macos")]
pub type DeviceId = uuid::Uuid;
#[cfg(not(target_os = "macos"))]
pub type DeviceId = btleplug::api::BDAddr;

pub struct Inverter {
    pub serial: String,
    pub device_id: DeviceId,
}

fn parse_inverters(value: &str) -> Result<Vec<Inverter>> {
    let mut inverters = Vec::<Inverter>::new();
    for entry in value.split(',') {
        let (serial, id) = entry
            .split_once('=')
            .context("INVERTERS must contain serial=device_id pairs")?;
        ensure!(
            !serial.is_empty()
                && serial
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-'),
            "Invalid serial"
        );
        #[cfg(target_os = "macos")]
        let device_id: DeviceId = id
            .parse()
            .context("macOS requires a CoreBluetooth peripheral UUID")?;
        #[cfg(not(target_os = "macos"))]
        let device_id: DeviceId = {
            ensure!(id.is_ascii(), "Invalid Bluetooth MAC");
            id.parse().context("Invalid Bluetooth MAC")?
        };
        ensure!(
            !inverters
                .iter()
                .any(|i| i.serial == serial || i.device_id == device_id),
            "Duplicate inverter"
        );
        inverters.push(Inverter {
            serial: serial.into(),
            device_id,
        });
    }
    Ok(inverters)
}

pub struct Config {
    pub inverters: Vec<Inverter>,
    pub url: String,
    pub database: String,
    pub spool: PathBuf,
    pub interval: Duration,
    pub poll_timeout: Duration,
    pub adapter: usize,
    pub concurrent: bool,
    pub connection_mode: ConnectionMode,
    pub scan_duration: Duration,
    pub inter_command_sleep: Duration,
    pub disconnect_timeout: Duration,
}

impl Config {
    pub fn load() -> Result<Self> {
        Self::from_settings(|key| env::var(key).ok())
    }

    fn from_settings(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let inverters =
            get("INVERTERS").context("INVERTERS env var is required (serial=device_id pairs)")?;
        let setting = |key, default: &str| get(key).unwrap_or_else(|| default.into());
        let positive = |key, default| {
            setting(key, default)
                .parse::<NonZeroU64>()
                .map(NonZeroU64::get)
                .with_context(|| format!("{key} must be a positive integer"))
        };
        Ok(Self {
            inverters: parse_inverters(&inverters)?,
            url: setting("INFLUX_URL", "http://127.0.0.1:8086"),
            database: setting("INFLUX_DATABASE", "solar"),
            spool: setting("SPOOL_DIR", "/var/lib/delta-solar").into(),
            interval: Duration::from_secs(positive("POLL_INTERVAL_SECONDS", "60")?),
            poll_timeout: Duration::from_secs(positive("POLL_TIMEOUT_SECONDS", "45")?),
            adapter: setting("BLUETOOTH_ADAPTER_INDEX", "0")
                .parse()
                .context("Invalid BLUETOOTH_ADAPTER_INDEX")?,
            connection_mode: setting("CONNECTION_MODE", "persistent").parse()?,
            concurrent: match setting("POLL_MODE", "sequential").as_str() {
                "concurrent" => true,
                "sequential" => false,
                _ => bail!("POLL_MODE must be concurrent or sequential"),
            },
            scan_duration: Duration::from_secs(positive("SCAN_DURATION_SECONDS", "5")?),
            inter_command_sleep: Duration::from_millis(positive("INTER_COMMAND_SLEEP_MS", "100")?),
            disconnect_timeout: Duration::from_secs(positive("DISCONNECT_TIMEOUT_SECONDS", "5")?),
        })
    }
}

#[cfg(all(test, target_os = "macos"))]
const TEST_INVERTER: &str = "a=12345678-1234-1234-1234-123456789abc";
#[cfg(all(test, not(target_os = "macos")))]
const TEST_INVERTER: &str = "a=AA:BB:CC:DD:EE:FF";

#[cfg(test)]
pub fn test_config() -> Config {
    Config::from_settings(|key| (key == "INVERTERS").then(|| TEST_INVERTER.into())).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn corebluetooth_identifiers_are_compared_by_value() {
        let config = test_config();
        assert_eq!(
            config.inverters[0].device_id,
            uuid::uuid!("12345678-1234-1234-1234-123456789abc")
        );
        assert!(parse_inverters(&format!(
            "{TEST_INVERTER},b=12345678-1234-1234-1234-123456789ABC"
        ))
        .is_err());
        assert!(parse_inverters("a=AA:BB:CC:DD:EE:FF").is_err());
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn inverter_addresses_are_compared_by_value() -> Result<()> {
        let inverters = parse_inverters("test-a=aabbccddeeff,b=00:11:22:33:44:55")?;
        assert_eq!(inverters[0].device_id, "AA:BB:CC:DD:EE:FF".parse()?);
        assert!(parse_inverters("a=aabbccddeeff,b=AA:BB:CC:DD:EE:FF").is_err());
        assert!(parse_inverters("a=aabbccddeeff,a=00:11:22:33:44:55").is_err());
        assert!(parse_inverters("bad tag=aabbccddeeff").is_err());
        assert!(parse_inverters("a=invalid").is_err());
        Ok(())
    }

    #[test]
    fn timing_settings_have_units_and_only_accept_positive_numbers() {
        let config = test_config();
        assert_eq!(config.inter_command_sleep, Duration::from_millis(100));
        assert_eq!(config.scan_duration, Duration::from_secs(5));
        for key in [
            "POLL_INTERVAL_SECONDS",
            "POLL_TIMEOUT_SECONDS",
            "SCAN_DURATION_SECONDS",
            "INTER_COMMAND_SLEEP_MS",
            "DISCONNECT_TIMEOUT_SECONDS",
        ] {
            let result = Config::from_settings(|name| match name {
                "INVERTERS" => Some(TEST_INVERTER.into()),
                _ if name == key => Some("0".into()),
                _ => None,
            });
            assert!(result.err().unwrap().to_string().contains(key));
        }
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
}
