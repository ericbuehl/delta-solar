# Delta solar collector

Rust/Tokio collector for Delta M4-TL-US inverters on a Raspberry Pi 5
running **64-bit Debian Trixie**. One rootful Podman Quadlet uses host BlueZ
over D-Bus and writes to the host's **InfluxDB 1.x**, database **solar**, without
authentication. The Dockerfile produces a standard OCI image usable by Docker
or Podman. Quadlet itself uses Podman. A [native Apple Silicon build](#apple-silicon)
is also available for macOS.

## Install on the Pi

Run these commands from this project directory on the Pi:

```sh
sudo apt-get update
sudo apt-get install -y podman bluez curl
sudo systemctl enable --now bluetooth
sudo bluetoothctl power on
sudo bluetoothctl show
```

Ensure the adapter is powered and the inverters are in range. Close any phone
app connected to them. Use `sudo bluetoothctl scan on` interactively to check
advertisements, then `scan off` and `quit`. The project does not require pairing
as part of its normal BLE flow.

Create the database (the server must already be running):

```sh
curl --fail-with-body -X POST http://127.0.0.1:8086/query \
  --data-urlencode 'q=CREATE DATABASE solar'
```

Check the JSON response for an error as InfluxDB can return query errors with
HTTP 200. The collector does not automatically create databases.

Pull the [published image](#container-images) into root's Podman image store
and tag it with the local name used by the Quadlet. Podman selects ARM64 on
the Pi.

```sh
sudo podman pull ghcr.io/ericbuehl/delta-solar:latest
sudo podman tag ghcr.io/ericbuehl/delta-solar:latest localhost/delta-solar:latest
```

Alternatively, build the same local image from this checkout:

```sh
sudo podman build -t localhost/delta-solar:latest -f Dockerfile .
```

Install the configuration:

```sh
sudo install -m 0644 solar-inverters.env.example /etc/solar-inverters.env
sudoedit /etc/solar-inverters.env
sudo install -d /etc/containers/systemd
sudo install -m 0644 solar-inverters.container /etc/containers/systemd/
sudo systemctl daemon-reload
sudo systemctl start solar-inverters.service
sudo journalctl -u solar-inverters.service -f
```

Before starting the service, replace the example `INVERTERS` entries in
`/etc/solar-inverters.env` with your installation's comma-separated `serial=MAC`
pairs. Each identifier and MAC must be unique. MAC addresses are case-insensitive
and accept both `AA:BB:CC:DD:EE:FF` and `AABBCCDDEEFF`. Identifiers may contain
ASCII letters, digits, and hyphens. The collector loads these identifiers from the
environment and writes them as InfluxDB `serial` tags; Grafana discovers them
from those tags. Keep identifiers stable to preserve continuity with existing
data. Local `*.env` files are ignored by Git.

Quadlet's `[Install]` section arranges boot startup when the generator runs;
do not `systemctl enable` the generated service. The named Podman volume
`solar-inverters-data` persists queued readings across rebuilds and restarts.
To update, repeat the pull and tag commands or rebuild locally, then run
`sudo systemctl restart solar-inverters.service`. The Quadlet uses `Pull=never`,
so publishing an image does not change the running service.

Host networking makes `127.0.0.1:8086` reach the Pi's InfluxDB. Bluetooth uses
the host's D-Bus socket, not a `/dev` device. No privileged flag or container
Bluetooth daemon is needed. Root inside this rootful container is used for
the host BlueZ D-Bus policy. The D-Bus mount grants access to host services;
its read-only flag does not make D-Bus calls read-only.

## Data and timing

Measurement: `inverter_data`. Tags: `serial`, `model=M4-TL-US`.

Fields follow upstream naming: `Power` (kW), `DailyEnergy` (kWh), `ACVoltage`
(V), `ACCurrent` (A), `ACFrequency` (Hz), and `PV1` through `PV4` voltage/current
(V/A) where supported. Unsupported responses are omitted; valid zeroes are
retained. Two samples per field are averaged. Negative values are omitted
for these nonnegative production measurements.

`DailyEnergy` is the inverter's counter as decoded upstream; its actual reset
behavior must be verified on these devices. This version does not manufacture
`TodaysEnergy` or apply upstream's hardcoded generation limits. Old dashboards
using derived fields need adjustment. Filter/group by `serial` to distinguish
inverters.

Timestamps are UTC nanoseconds, taken once when each inverter starts a polling
cycle, before waiting for a polling slot or attempting a connection. All retries in that
cycle share the timestamp, so a delayed connection does not move a successful
cycle into the next minute's graph bucket. This labels the cycle start rather
than the exact measurement acquisition time; failed or delayed cycles can still
leave gaps.
`TZ=America/Los_Angeles` configures the container's local timezone; logs and
stored timestamps remain UTC. Set dashboards to America/Los_Angeles for
Pacific-time display and use timezone-aware day boundaries for daily totals.

Each inverter has an independent Tokio polling task with a default **60-second
minimum interval**. Two settings control Bluetooth behavior independently.

- `CONNECTION_MODE=persistent` (default, including upgrades with no setting)
  keeps a separate BLE connection open for each inverter. Service discovery,
  notification subscription and the Delta access exchange run once per connection.
  Subsequent polls check the link, discard queued idle notifications and request
  two fresh samples per field. No keepalive traffic is sent between polls.
- `CONNECTION_MODE=per_poll` restores the previous behavior of disconnecting
  after every attempt. Use this if the inverters reject long-lived connections.
- `POLL_MODE=sequential` (default) runs one attempt at a time. Both links can
  stay open while one inverter is being read. The slot is released during retry
  backoff. `POLL_MODE=concurrent` allows overlapping reads while a shared radio
  coordinator serializes discovery, connection attempts and disconnects.

The next poll detects idle disconnects. A failed link check, closed notification
stream, write error, failed read or expired read deadline discards that inverter's
session. On a reused link the check is capped at two seconds and each write at
three seconds. Two consecutive unanswered commands before the first usable
measurement also end the attempt early. A retry gets a fresh connection and
repeats setup within the original cycle budget. The other inverter keeps its
session. Normal service shutdown attempts to disconnect all open sessions.
Stop the collector temporarily if the phone app needs exclusive access.

Every new connection uses discovery.
The collector subscribes to adapter events, drains initial known-device events,
then scans until it sees a target discovery/update or advertisement event, or
the scan budget expires. An entry in BlueZ's known-peripheral list alone is not
accepted as a fresh sighting. Disappearing peripherals are ignored during lookup.
Discovery is stopped on success, error, and timeout. A fresh sighting improves
connection selection but does not guarantee the inverter accepts a connection.
Disconnect cleanup is bounded and followed by a two-second radio cooldown.

Each polling cycle allows up to **five attempts**, with randomized backoff of
2–5 seconds before the second attempt, 4–7 before the third, 6–9 before the fourth,
and 8–11 before the fifth. A shared **45-second** per-inverter budget
(`POLL_TIMEOUT_SECONDS`) covers polling-slot waits, radio-coordinator waits,
discovery, connection, reads, and retry backoff. A new attempt requires at least
ten seconds remaining, checked both before and after acquiring the polling slot;
backoff is skipped if it would leave less than that headroom. This is a minimum
useful-read allowance, not a guarantee of a complete read or five attempts.
Bounded scan/disconnect cleanup can finish beyond the deadline. Failed reads and
connection attempts are retried; partial failed reads are discarded rather than
merged across attempts. The next cycle starts after the configured interval, or
at least one second after an overlong cycle finishes. Cycles for the **same**
inverter never overlap.

Bluetooth timing can be tuned with environment variables:

| Variable | Default | Effect |
|---|---|---|
| `POLL_TIMEOUT_SECONDS` | `45` | Shared cycle budget including slot waits and retries; bounded cleanup may finish afterward |
| `SCAN_DURATION_SECONDS` | `5` | Maximum seconds to wait for a fresh target sighting; discovery ends early on a match |
| `INTER_COMMAND_SLEEP_MS` | `100` | Milliseconds between each GATT command during a read |
| `DISCONNECT_TIMEOUT_SECONDS` | `5` | Maximum seconds to wait for Bluetooth disconnect cleanup |

Existing `/etc/solar-inverters.env` values override new defaults. When upgrading,
set `POLL_TIMEOUT_SECONDS=45`, `SCAN_DURATION_SECONDS=5`, and
`DISCONNECT_TIMEOUT_SECONDS=5` there; the service does not rewrite that file.
Keep `INTER_COMMAND_SLEEP_MS=100` initially. If you see `No response to command`
warnings, consider increasing command spacing, using cycle diagnostics to check
that the read still fits within the polling budget.

Logs include the inverter serial, attempt number, complete error chain, and a
per-inverter status summary (`cycles`, `successes`, `seconds_since_success`).
`seconds_since_success=None` means no reading has succeeded since this process
started. Counts describe whole polling cycles, not individual connection attempts.
Status logs also include whole-cycle `cycle_ms` (including retries, backoff,
slot waits, cleanup, and spool enqueue), `attempts_used`, cumulative
`slot_wait_ms`, and `stop_reason`: `success`, `attempt_limit`, `deadline`, or
`insufficient_budget`. The last reason means there was too little headroom to
start another useful attempt. Discovery logs include `target_observed`,
`scan_ms`, and the target's reported `rssi_dbm` (for example, `Some(-83)`).
Connection-failure logs repeat the RSSI observed at discovery, not a new reading
at the time of failure. RSSI is diagnostic only: unavailable values are `None`,
and the best-effort property lookup is capped at 250 ms within the polling
deadline. Connection, discovery, and measurement failures have distinct error
contexts. Startup logs show the effective timing settings.

Look for `Bluetooth session status` in the journal for each serial. After the
first poll, expect `reused=true` and increasing `session_reads` and
`uptime_seconds`. The `reconnects` count tracks new connections after the first
for that inverter since startup. A discarded session logs the reason. On a
reused connection, setup timings are zero and there is no new discovery RSSI.

Each queued-measurement log includes:
- **`complete=true`**: every requested command received a response.
- **`complete=false`**: at least one command timed out; remaining samples still
  upload if any measurements were received.
- **`samples=name:count,...`**: valid samples received per field. Two samples per
  field are requested; fewer means partial coverage from transient command loss.
- **`commands_timed_out=N`**: number of commands that received no response.
Debug logging adds discovery, connection, read, and disconnect stages. Field
values in logs are rounded to three decimal places; stored precision is unchanged.
`command_ms` measures the full command loop once, including writes, response
waits, and inter-command sleeps. `sleep_ms` and `response_wait_ms` are components
of that duration. Response time includes setup commands, unsupported replies
and timeouts. `connection_ms` measures the connection within the successful read
attempt. `total_ms` excludes earlier failed attempts, polling-slot waits, and
retry backoff. Use `cycle_ms` for the whole polling cycle.

Each polling cycle writes an `inverter_bluetooth` point with the same `serial`,
`model` and cycle timestamp as the production reading. Its integer fields are

- `uptime_seconds` for the age of the connection at the end of a successful
  read. Failed cycles omit uptime and produce no `inverter_data` point.
- `reconnects` for connections established after the first for this inverter
  since collector startup. A connection counts even if the read fails later.
  Failed connection attempts do not count. In `per_poll` mode, routine new
  connections count too.
- `reconnects_in_cycle` for the increase during this cycle, including retries.
  Sum this field to count reconnects across collector restarts.

Both points share one spool file. Failed HTTP writes retain the original
payload and timestamp for retry. Resending a point is idempotent for the same
series and timestamp. A **single independent upload worker**
handles all inverter producers, so uploads do not block Bluetooth polling or race over
queued files. It wakes on new readings or every ten seconds, processes up to
100 completed `.lp` files per pass, and stops the pass on an upload error. Failures
have a minimum ten-second retry delay. Successful uploads are logged individually.
The spool has no automatic
expiry or size limit: monitor the volume's disk use during prolonged outages.
Incomplete `.tmp` files left by abrupt termination are not uploaded.

## Verify collection

```sh
curl --fail-with-body -G http://127.0.0.1:8086/query \
  --data-urlencode 'db=solar' \
  --data-urlencode 'q=SELECT LAST("Power") FROM "inverter_data" GROUP BY "serial"'

curl --fail-with-body -G http://127.0.0.1:8086/query \
  --data-urlencode 'db=solar' \
  --data-urlencode 'q=SELECT * FROM "inverter_bluetooth" GROUP BY "serial" ORDER BY time DESC LIMIT 5'
```

Expect a separate series for each configured inverter. Nighttime/offline inverters
may not advertise or respond. For troubleshooting, set
`RUST_LOG=delta_solar=debug,btleplug=debug` in `/etc/solar-inverters.env` and
restart the service. Check `sudo bluetoothctl show`, `sudo systemctl status
bluetooth`, and the journal for discovery, characteristic or command timeouts.

## Grafana dashboard

Import [`grafana/solar-dashboard.json`](grafana/solar-dashboard.json) into
**Grafana 13.2.1** using **Dashboards → New → Import → Upload dashboard JSON file**.
The **Hill Solar** dashboard uses Grafana's `dashboard.grafana.app/v2` format,
the UID `delta-solar-inverters` and built-in panels.

For a new installation, first create an **InfluxDB** datasource under
**Connections → Data sources** using these settings.

| Setting | Value |
| --- | --- |
| Query language | **InfluxQL** |
| URL | `http://<pi-hostname-or-ip>:8086` |
| Database | `solar` (or your `INFLUX_DATABASE` value) |
| User/password | Leave empty for the project's default unauthenticated server |
| HTTP method | GET |
| Min time interval | `1m` |

The URL must be reachable **from the Grafana server**. Use `127.0.0.1` only if
Grafana shares the InfluxDB host's network namespace; a separate Grafana container
usually needs the Pi's hostname or IP instead. Click **Save & test**. The export
references the Hill Solar InfluxDB datasource UID `bg1fxsv3mmjuob` directly.
If yours differs, replace every occurrence of that UID in a copy of the JSON
before importing, including the inverter selector's query.

The dashboard includes:

- Recent power per inverter and reported energy counters.
- Per-inverter and stacked production charts, plus energy-counter trends.
- AC voltage, current, and frequency.
- PV1–PV4 voltage and current panels repeated for each selected inverter.
- Last Power sample timestamps and Power sample counts per one-minute bucket.
- Bluetooth connection uptime, reconnects since startup and reconnects per
  interval for each selected inverter. The bar chart legend totals reconnects
  over the selected range. Compare spikes with uptime drops and missing samples.

For an existing installation, rebuild and restart the collector and reimport
the dashboard JSON with the same UID. Bluetooth history starts with the updated
collector. Earlier journal entries are not imported. No database migration is
required.

The **Inverter** selector discovers serial tags automatically and defaults to all
inverters. Time display is `America/Los_Angeles`, the initial range is one hour,
and refresh is every minute. Series colors are assigned automatically by name.
The selector reloads its inverter list when the dashboard loads; reload after a
new inverter has written data to discover it. The **recent power** card always
queries the last five minutes of wall-clock time, even when viewing a historical
date range; other panels follow
the date picker. An inverter without recent data may disappear from that card.

`DailyEnergy` is labeled **Reported energy counter** because its reset behavior
has not been verified. It is not summed into a daily yield. Measurement gaps are
left empty, and unsupported PV channels show no data. The stacked power chart
shows only observed production and can be incomplete when an inverter is missing.
Sample counts measure stored `Power` fields, not polling success rate; zero counts
do not imply zero production. Delayed uploads retain original timestamps and can
backfill historical gaps. Collector retry/error metrics are available in logs,
not in this measurement.

With 60-second polling, expect one Power sample per complete minute. A zero-count
minute followed by a two-count minute can indicate uneven timing rather than a
lost sample. Historical readings timestamped at connection time can show this
pattern when a retry crossed a minute boundary; current cycle-start timestamps
avoid that particular shift. Edge buckets may be partial.

If panels are empty, verify the datasource database and widen the time range
(inverters may be offline at night). The query in **Verify collection** above
checks whether `Power` exists for each configured identifier. Use a panel's
**Inspect → Query** to troubleshoot datasource errors.

## Container images

After the Rust checks pass on a push, GitHub Actions builds Linux ARM64 and
AMD64 images and publishes them together at `ghcr.io/ericbuehl/delta-solar`.
Pull request runs only perform the Rust checks.

- `latest` tracks successful builds of the default branch (`main`).
- `sha-<full-commit-SHA>` selects a specific build from a branch or tag push.
  For example, pull the image for the checked-out commit with
  `docker pull "ghcr.io/ericbuehl/delta-solar:sha-$(git rev-parse HEAD)"`.

The publishing job uses GitHub's built-in `GITHUB_TOKEN`. After the first
publish, the maintainer must set the [container package](https://github.com/users/ericbuehl/packages/container/package/delta-solar)
to **Public** under **Package settings** to allow anonymous pulls.
[GitHub creates new packages as private](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)
even for a public repository.

## Apple Silicon

For a native macOS executable, download `delta-solar-aarch64-apple-darwin.tar.gz`
from **Artifacts** on a successful push in the
[Rust workflow](https://github.com/ericbuehl/delta-solar/actions/workflows/rust.yml).
The `linux/arm64` container uses Linux BlueZ. The native executable uses
CoreBluetooth and runs directly from Terminal.

Give your [terminal Bluetooth access](https://github.com/deviceplug/btleplug#macos).
Use a BLE scanner on the same Mac to find each inverter's **CoreBluetooth
peripheral UUID**. The native build expects `serial=UUID` pairs in `INVERTERS`.
Replace the example UUID below with your own, and set `INFLUX_URL` if InfluxDB
runs on another host.

```sh
tar -xzf delta-solar-aarch64-apple-darwin.tar.gz
export INVERTERS='example-a=12345678-1234-1234-1234-123456789abc'
export SPOOL_DIR="$HOME/Library/Application Support/delta-solar"
./delta-solar
```

To build locally on Apple Silicon, run
`cargo build --locked --release --target aarch64-apple-darwin`. The executable
is at `target/aarch64-apple-darwin/release/delta-solar`. The CLI is not
notarized. Live inverter communication on macOS still needs verification.

## Protocol status and development

The protocol is ported from [jat255/solar-inverter-datalogger](https://github.com/jat255/solar-inverter-datalogger).
The decoder validates CRCs, reassembles fragmented frames, and matches replies
to command IDs. Captured clock-setting commands are deliberately omitted to
avoid replaying upstream's fixed 2021 date/time. The captured access exchange
is retained. Both inverters have returned readings and uploaded successfully on
the Pi with per-poll connections. Sequential reads remain the default because
overlapping reads produced intermittent connection issues in earlier tests.
Persistent connections still need verification on the Pi.

GitHub Actions checks pushes and pull requests on stable Rust. The project uses
default rustfmt formatting and forbids unsafe Rust in collector code. Cargo
enables Clippy's `all` and `pedantic` groups plus two nursery lints for deriving
`Eq` and identifying functions that can be `const`. CI treats warnings as errors.

Run the same checks locally with `rustfmt` and `clippy` installed. On Debian or
Ubuntu, install `libdbus-1-dev` and `pkg-config` first.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
```

The Docker build compiles the release binary. Run the tests separately.
Build on the Pi for native ARM64, or use a builder configured for linux/arm64.
Local protocol tests do not establish that the device handshake works: final
acceptance requires connecting to the configured inverters on the Pi and confirming
separate measurements in InfluxDB. To check persistence, observe both serials
across several daylight polls. Verify that `session_reads` increases for each
and check the Power sample count panel for missed minutes. If either inverter
repeatedly drops its link between polls, set `CONNECTION_MODE=per_poll` in
`/etc/solar-inverters.env` and restart the service to compare.
