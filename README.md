# Delta solar collector

This Rust service polls Delta M4-TL-US inverters over Bluetooth Low Energy
(BLE) and writes production readings and connection metrics to InfluxDB 1.x.
It queues readings on disk during database outages. The included
[Grafana dashboard](grafana/solar-dashboard.json) shows production and
Bluetooth reliability for each inverter.

## Configuration

The collector reads environment variables at startup. See
[`solar-inverters.env.example`](solar-inverters.env.example) for a complete
example. The InfluxDB database must already exist, and the collector needs
write access to the spool directory.

`INVERTERS` is required. It takes a comma-separated list of device mappings.

- **Linux** uses BlueZ over the system D-Bus. Each mapping is `alias=MAC`.
  Addresses are case-insensitive and can include or omit colons.
- **macOS** uses CoreBluetooth. Each mapping is `alias=UUID`. The peripheral
  UUID is specific to the Mac running the collector. The process needs
  Bluetooth access.

Each alias and device identifier must be unique. Aliases can contain ASCII
letters, digits and hyphens. Choose stable aliases such as `inverter-a`.
They appear in logs and in the InfluxDB `serial` tag. Changing an alias starts
a new series. Keep environment files, Bluetooth captures, logs and queued
readings private.

| Variable | Default | Purpose |
| --- | --- | --- |
| `INFLUX_URL` | `http://127.0.0.1:8086` | InfluxDB 1.x endpoint for unauthenticated writes |
| `INFLUX_DATABASE` | `solar` | Destination database |
| `SPOOL_DIR` | `/var/lib/delta-solar` | Persistent directory for pending writes |
| `BLUETOOTH_ADAPTER_INDEX` | `0` | Zero-based adapter index |
| `CONNECTION_MODE` | `persistent` | Keep a connection open or disconnect after each attempt with `per_poll` |
| `POLL_MODE` | `sequential` | Read one inverter at a time or allow overlapping reads with `concurrent` |
| `POLL_INTERVAL_SECONDS` | `60` | Minimum interval between cycle starts for each inverter |
| `POLL_TIMEOUT_SECONDS` | `45` | Per-inverter cycle budget including waits and retries |
| `SCAN_DURATION_SECONDS` | `5` | Maximum wait for a fresh Bluetooth sighting |
| `INTER_COMMAND_SLEEP_MS` | `100` | Delay between GATT commands |
| `DISCONNECT_TIMEOUT_SECONDS` | `5` | Maximum wait for disconnect cleanup |
| `RUST_LOG` | `delta_solar=info` | Log filter |

## Polling and retries

Each inverter has an independent polling task. By default the collector keeps
one connection open per inverter and reads them sequentially. It releases the
polling slot during retry backoff. Concurrent mode allows overlapping reads
while serializing discovery, connection attempts and disconnects.

A new connection requires a fresh discovery event. The collector then discovers
GATT services, subscribes to notifications and performs the Delta access
exchange. On subsequent polls it checks the link and drains stale notifications
before requesting new samples. It sends no keepalives between polls.

A failed read discards that inverter's session. A retry starts with a fresh
connection and a new set of samples. In `per_poll` mode the collector also
disconnects after successful reads.

Each cycle allows up to five attempts. The randomized delays before retries
are 2–5, 4–7, 6–9 and 8–11 seconds. An attempt needs at least ten seconds left
in the cycle budget, so a timeout below ten seconds prevents polling.
Cleanup can extend past the deadline. Cycles for the same inverter never
overlap.

## InfluxDB measurements

Both measurements use the tags `serial` and `model=M4-TL-US`. Each cycle gets
one UTC timestamp in nanoseconds at its start. Retries and delayed uploads
preserve that timestamp.

### Production

The collector requests two samples per field and writes the mean of the
valid samples to `inverter_data`. It keeps zeroes and omits negative or
unsupported readings. A cycle with no usable measurements produces no
production point.

| Field | Unit |
| --- | --- |
| `Power` | kW |
| `DailyEnergy` | kWh |
| `ACVoltage`, `ACCurrent`, `ACFrequency` | V, A, Hz |
| `PV1Voltage` through `PV4Voltage` | V |
| `PV1Current` through `PV4Current` | A |

`DailyEnergy` is the inverter's reported counter. Its reset behavior is
unverified. Summing the readings would overstate daily production.

### Bluetooth

Every cycle produces an `inverter_bluetooth` point, including failed cycles.

| Field | Meaning |
| --- | --- |
| `uptime_seconds` | Connection age at the end of a successful read. Omitted on failure. |
| `reconnects` | Connections established after the first for this inverter since startup. |
| `reconnects_in_cycle` | New reconnects during this cycle, including retries. Sum across cycles to count reconnects across restarts. |

A connection counts even if the subsequent read fails. Failed connection
attempts do not count. In `per_poll` mode routine connections also count.

### Upload queue

The collector queues both points in one file. A separate worker uploads up
to 100 completed `.lp` files per pass. It wakes on new readings or every ten
seconds. An upload failure leaves the file in place and delays the next
attempt by at least ten seconds. The worker ignores incomplete `.tmp` files.

The queue has no expiry or size limit. Monitor free disk space during
prolonged outages.

## Grafana dashboard

[Delta Solar](grafana/solar-dashboard.json) uses Grafana's
`dashboard.grafana.app/v2` format and an InfluxQL data source. The placeholder
`solar-influxdb` must match the data source UID in every panel and in the
inverter selector. The selector discovers `serial` tags on dashboard load.

The dashboard shows power, reported energy, AC and PV measurements, sample
counts, connection uptime and reconnects. It refreshes every minute and
defaults to the last hour in Pacific time. **Recent power** always covers the
last five minutes of wall-clock time, even when viewing historical data.

Gaps indicate missing readings. The stacked chart can understate production
when an inverter is missing. Delayed uploads can fill gaps later.

## Diagnostics

These InfluxQL queries show the latest power reading and recent Bluetooth
history for each inverter.

```sql
SELECT LAST("Power") FROM "inverter_data" GROUP BY "serial"
SELECT * FROM "inverter_bluetooth" GROUP BY "serial" ORDER BY time DESC LIMIT 5
```

- **Missing readings** — Check `target_observed`, `scan_ms` and `rssi_dbm`
  in discovery logs. Inverters may stop advertising at night. A phone app
  may also hold an exclusive connection.
- **Dropped connections** — In persistent mode, look for `reused=true` and
  increasing `session_reads` and `uptime_seconds`. Frequent reconnects warrant
  a comparison with `CONNECTION_MODE=per_poll`.
- **Partial readings** — `complete=false` indicates a command timeout. Check
  `commands_timed_out` and the per-field counts in `samples`. Valid samples
  still upload.
- **Slow polls** — `cycle_ms` includes retries, backoff, slot waits and queueing.
  `total_ms` covers the successful attempt. Check `slot_wait_ms`,
  `attempts_used` and `stop_reason` to see where the cycle budget went.

## Builds and development

The [Rust workflow](.github/workflows/rust.yml) checks pushes and pull requests.
Successful push builds publish a Linux AMD64/ARM64 image with a
`sha-<full-commit-SHA>` tag. The default branch also updates `latest`.
The native Apple Silicon build is available as a workflow artifact.

The [Dockerfile](Dockerfile) builds the Linux collector. The example
[Podman Quadlet](solar-inverters.container) uses host networking, the system
D-Bus socket and a named volume for the queue. The read-only socket mount
still permits calls to host services.

The protocol implementation is based on
[jat255/solar-inverter-datalogger](https://github.com/jat255/solar-inverter-datalogger).
The decoder validates CRCs, reassembles fragmented frames and matches replies
to command IDs. The collector omits captured clock-setting commands.

Local checks require stable Rust with rustfmt and Clippy. Linux builds also
require the D-Bus development headers and pkg-config.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
```

Live testing has confirmed per-poll reads and uploads on a Raspberry Pi 5.
Persistent connections on the Pi and live reads on macOS still need hardware
verification.
