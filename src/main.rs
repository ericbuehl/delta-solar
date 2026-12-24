mod config;
mod protocol;
mod radio;
mod reading;
mod retry;
mod session;
mod spool;

use anyhow::{Context, Result};
use btleplug::{
    api::{Central, Manager as _},
    platform::{Manager, Peripheral},
};
use config::{Config, Inverter};
use radio::Radio;
use retry::{retry_read, RetryStats, MAX_ATTEMPTS};
use session::Connection;
use std::{
    env,
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    fs,
    sync::{Notify, Semaphore},
    time::{sleep, Instant},
};
use tracing::{info, warn, Instrument};

async fn poll_inverter(
    config: &Config,
    inverter: &Inverter,
    radio: &Radio,
    connection: &mut Connection<Peripheral>,
    slots: &Semaphore,
    uploads: &Notify,
) -> Result<()> {
    let mut last_success: Option<Instant> = None;
    let mut cycles = 0u64;
    let mut successes = 0u64;
    loop {
        let started = Instant::now();
        // Label the cycle consistently even when a retry connects in a later minute.
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let timestamp =
            i64::try_from(timestamp).context("Cycle timestamp exceeds InfluxDB range")?;
        let mut retry_stats = RetryStats::default();
        let previous_reconnects = connection.reconnects();
        let result = retry_read(
            started + config.poll_timeout,
            slots,
            &mut retry_stats,
            async |deadline| connection.read(radio, config, inverter, deadline).await,
        )
        .await;
        cycles += 1;
        let payload = spool::cycle_payload(
            &inverter.serial,
            timestamp,
            result.as_ref().ok(),
            previous_reconnects,
            connection.reconnects(),
        );
        spool::enqueue(&config.spool, &payload).await?;
        uploads.notify_one();
        match result {
            Ok(reading) => {
                last_success = Some(Instant::now());
                successes += 1;
                reading.log();
            }
            Err(error) => warn!(error = %format_args!("{error:#}"), "Polling cycle failed"),
        }
        info!(
            cycles,
            successes,
            seconds_since_success = ?last_success.map(|time| time.elapsed().as_secs()),
            cycle_ms = started.elapsed().as_millis(),
            attempts_used = retry_stats.attempts_used,
            slot_wait_ms = retry_stats.slot_wait_ms,
            stop_reason = retry_stats.stop_reason,
            "Inverter polling status"
        );
        sleep(
            config
                .interval
                .saturating_sub(started.elapsed())
                .max(Duration::from_secs(1)),
        )
        .await;
    }
}

async fn run(config: Config, shutdown: impl Future<Output = ()>) -> Result<()> {
    fs::create_dir_all(&config.spool).await?;
    let manager = Manager::new().await?;
    let adapters = manager.adapters().await?;
    let adapter = adapters
        .into_iter()
        .nth(config.adapter)
        .context("Bluetooth adapter not found; check host BlueZ and adapter index")?;
    info!(
        adapter = %adapter.adapter_info().await?,
        concurrent = config.concurrent,
        connection_mode = ?config.connection_mode,
        poll_timeout_seconds = config.poll_timeout.as_secs(),
        max_attempts = MAX_ATTEMPTS,
        scan_duration_seconds = config.scan_duration.as_secs(),
        inter_command_sleep_ms = config.inter_command_sleep.as_millis(),
        disconnect_timeout_seconds = config.disconnect_timeout.as_secs(),
        "Starting collector"
    );
    let radio = Radio::new(adapter);
    let slots = Semaphore::new(if config.concurrent {
        config.inverters.len()
    } else {
        1
    });
    let uploads = Notify::new();
    let mut connections: Vec<_> = config.inverters.iter().map(|_| Connection::new()).collect();
    let result = {
        let workers =
            futures::future::try_join_all(config.inverters.iter().zip(&mut connections).map(
                |(inverter, connection)| {
                    poll_inverter(&config, inverter, &radio, connection, &slots, &uploads)
                        .instrument(tracing::info_span!("inverter", serial = %inverter.serial))
                },
            ));
        tokio::select! {
            result = workers => result.map(|_| ()),
            result = spool::upload_worker(&config, &uploads) => result,
            () = shutdown => { info!("Shutting down"); Ok(()) }
        }
    };
    // Workers have stopped. Release live links so the inverters can advertise again.
    for (inverter, connection) in config.inverters.iter().zip(&mut connections) {
        connection
            .close(&radio, &config)
            .instrument(tracing::info_span!("inverter", serial = %inverter.serial))
            .await;
    }
    result
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "delta_solar=info".into()))
        .with_ansi(false)
        .init();
    let config = Config::load()?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    run(config, async {
        #[cfg(unix)]
        tokio::select! { _ = terminate.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
