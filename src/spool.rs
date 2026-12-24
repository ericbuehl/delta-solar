use crate::{config::Config, reading::Reading};
use anyhow::{bail, Result};
use std::{path::Path, time::Duration};
use tokio::{fs, io::AsyncWriteExt, sync::Notify, time::sleep};
use tracing::{info, warn};
use uuid::Uuid;

// Spool both points together. A failed poll still records any new connections,
// without creating a production sample or claiming the link is still up.
pub fn cycle_payload(
    serial: &str,
    timestamp: i64,
    reading: Option<&Reading>,
    previous_reconnects: u64,
    reconnects: u64,
) -> String {
    let tags = format!("model=M4-TL-US,serial={serial}");
    let delta = reconnects - previous_reconnects;
    let metrics =
        format!("inverter_bluetooth,{tags} reconnects={reconnects}i,reconnects_in_cycle={delta}i");
    let Some(reading) = reading else {
        return format!("{metrics} {timestamp}\n");
    };
    let fields = reading
        .samples
        .iter()
        .map(|(name, samples)| format!("{name}={}", samples.mean()))
        .collect::<Vec<_>>()
        .join(",");
    let uptime = reading.timing.uptime_seconds;
    format!("inverter_data,{tags} {fields} {timestamp}\n{metrics},uptime_seconds={uptime}i {timestamp}\n")
}

pub async fn enqueue(dir: &Path, line: &str) -> Result<()> {
    let id = Uuid::new_v4();
    let temporary = dir.join(format!("{id}.tmp"));
    let final_path = dir.join(format!("{id}.lp"));
    let mut file = fs::File::create(&temporary).await?;
    file.write_all(line.as_bytes()).await?;
    file.sync_all().await?;
    drop(file);
    fs::rename(temporary, final_path).await?;
    Ok(())
}

async fn flush(client: &reqwest::Client, config: &Config) -> Result<()> {
    let mut entries = fs::read_dir(&config.spool).await?;
    // Count only completed files. Orphaned .tmp files must never block the queue.
    let mut uploaded = 0;
    let url = format!("{}/write", config.url.trim_end_matches('/'));
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "lp") {
            continue;
        }
        let body = fs::read(&path).await?;
        let response = client
            .post(&url)
            .query(&[("db", config.database.as_str()), ("precision", "ns")])
            .header("Content-Type", "text/plain")
            .body(body)
            .send()
            .await?;
        if !response.status().is_success() {
            bail!("InfluxDB {}: {}", response.status(), response.text().await?);
        }
        fs::remove_file(path).await?;
        info!(file = %entry.file_name().to_string_lossy(), "Uploaded queued reading to InfluxDB");
        uploaded += 1;
        if uploaded == 100 {
            break;
        }
    }
    Ok(())
}

pub async fn upload_worker(config: &Config, uploads: &Notify) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    loop {
        if let Err(error) = flush(&client, config).await {
            warn!(%error, "Upload failed; queued readings retained");
            // New readings cannot turn a database outage into a tight retry loop.
            sleep(Duration::from_secs(10)).await;
        }
        tokio::select! {
            () = uploads.notified() => {},
            () = sleep(Duration::from_secs(10)) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;
    use std::env;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn concurrent_producers_preserve_distinct_spool_entries() -> Result<()> {
        let spool = env::temp_dir().join(format!("delta-solar-test-{}", Uuid::new_v4()));
        fs::create_dir(&spool).await?;
        let a = "inverter_data,serial=example-a Power=1 123\n";
        let b = "inverter_data,serial=example-b Power=2 123\n";
        tokio::try_join!(enqueue(&spool, a), enqueue(&spool, b))?;
        let mut entries = fs::read_dir(&spool).await?;
        let mut lines = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            assert_eq!(entry.path().extension().unwrap(), "lp");
            lines.push(fs::read_to_string(entry.path()).await?);
        }
        lines.sort();
        assert_eq!(lines, vec![a, b]);
        fs::remove_dir_all(&spool).await?;
        Ok(())
    }

    #[test]
    fn failed_cycle_records_reconnects_without_uptime_or_production() {
        assert_eq!(
            cycle_payload("example-b", 123, None, 3, 5),
            "inverter_bluetooth,model=M4-TL-US,serial=example-b reconnects=5i,reconnects_in_cycle=2i 123\n"
        );
    }

    #[tokio::test]
    async fn upload_failure_retains_both_points_then_success_removes_them() -> Result<()> {
        let spool = env::temp_dir().join(format!("delta-solar-test-{}", Uuid::new_v4()));
        fs::create_dir(&spool).await?;
        let mut reading = Reading::default();
        reading.record("Power", 0.0);
        reading.record("DailyEnergy", 1.25);
        reading.record("DailyEnergy", 2.5);
        reading.timing.uptime_seconds = 241;
        let point = cycle_payload("example-a", 123_456_789, Some(&reading), 0, 0);
        assert_eq!(
            point,
            "inverter_data,model=M4-TL-US,serial=example-a DailyEnergy=1.875,Power=0 123456789\n\
             inverter_bluetooth,model=M4-TL-US,serial=example-a reconnects=0i,reconnects_in_cycle=0i,uptime_seconds=241i 123456789\n"
        );
        // Leftover partial files must neither consume the upload limit nor be sent.
        for n in 0..100 {
            fs::write(spool.join(format!("{n}.tmp")), "incomplete").await?;
        }
        enqueue(&spool, &point).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            for status in ["503 Service Unavailable", "204 No Content"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                loop {
                    let mut buffer = [0; 1024];
                    let length = socket.read(&mut buffer).await.unwrap();
                    assert_ne!(length, 0);
                    request.extend_from_slice(&buffer[..length]);
                    if request.ends_with(point.as_bytes()) {
                        break;
                    }
                }
                let request = String::from_utf8(request).unwrap();
                assert!(request.starts_with("POST /write?db=solar&precision=ns "));
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        let config = Config {
            url,
            spool: spool.clone(),
            ..test_config()
        };
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .build()?;
        assert!(flush(&client, &config).await.is_err());
        assert_eq!(std::fs::read_dir(&spool)?.count(), 101);
        flush(&client, &config).await?;
        server.await?;
        let remaining = std::fs::read_dir(&spool)?.collect::<std::io::Result<Vec<_>>>()?;
        assert_eq!(remaining.len(), 100);
        assert!(remaining
            .iter()
            .all(|entry| entry.path().extension().unwrap() == "tmp"));
        fs::remove_dir_all(&spool).await?;
        Ok(())
    }
}
