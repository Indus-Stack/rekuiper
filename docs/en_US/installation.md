# Installation and Deployment

rekuiper operates on diverse edge architectures. Supported platforms include single-board computers (Raspberry Pi, BeagleBone), industrial PCs, and edge servers.

---

## 1. Network Ports Reference

rekuiper uses these standard network ports:

| Port | Protocol | Service / Purpose | Default Accessibility |
| :--- | :--- | :--- | :--- |
| **`9081`** | HTTP / TCP | REST API and management UI | Loopback by default; authenticated when bound externally |
| **`20498`** | TCP | NanoIPC / Edge IPC socket for high-speed local connector streaming | Internal / IPC |
| **`20499`** | TCP | Management RPC daemon for the `kuiper` CLI | Host / Internal |

---

## 2. Run with Docker

Docker provides a consistent deployment method for edge gateways.

### Quick Run

Start the container:

```shell
export REKUIPER_UI_PASSWORD='replace-with-a-unique-16-character-password'
docker run -d \
  --name rekuiper \
  -p 127.0.0.1:9081:9081 \
  -p 127.0.0.1:20499:20499 \
  -e REKUIPER_UI_PASSWORD="$REKUIPER_UI_PASSWORD" \
  indusstack/rekuiper:2026.12.1
```

### Production Deployment with Persistent Storage

For production environments, mount host directories for stream schemas, rule definitions, and state databases. Keep the SQLite database and its sibling `-wal` file writable only by the container's UID 1001; do not mount a directory writable by a less-trusted user or workload:

```shell
export REKUIPER_UI_PASSWORD='replace-with-a-unique-16-character-password'
sudo install -d -m 0700 -o 1001 -g 1001 /var/lib/rekuiper/data /var/log/rekuiper
docker run -d \
  --name rekuiper \
  --restart unless-stopped \
  -p 127.0.0.1:9081:9081 \
  -p 127.0.0.1:20499:20499 \
  -e REKUIPER_UI_PASSWORD="$REKUIPER_UI_PASSWORD" \
  -v /var/lib/rekuiper/data:/kuiper/data \
  -v /var/log/rekuiper:/kuiper/log \
  -e KUIPER__BASIC__PROMETHEUS="true" \
  -e LOG_LEVEL="info" \
  indusstack/rekuiper:2026.12.1
```

The image supplies its default `/kuiper/etc` configuration. Mount a custom configuration only after preparing that directory with the required files; an empty bind mount would hide the image defaults.

Verify service availability:

```shell
curl http://localhost:9081/ping
# Response: pong
```

---

## 3. Production Deployment with Docker Compose

Set a unique password of at least 16 characters, then use the maintained Compose file. Supply an authenticated MQTT broker separately when needed:

```shell
export REKUIPER_UI_PASSWORD='replace-with-a-unique-16-character-password'
docker compose -f deploy/docker/docker-compose.yml up -d
```

Service endpoints:
- **rekuiper REST API**: `http://localhost:9081`
- **Embedded Web Console**: `http://localhost:9081/ui`
- **Prometheus Metrics**: `http://localhost:20499/metrics` (or `http://localhost:9081/metrics`)
The default Compose stack does not publish an MQTT broker or Redis.

---

## 4. Standalone Binary Installation

On bare-metal Linux gateways, OpenWrt devices, or systems without container runtimes, rekuiper can run as a single native binary.

### Download Prebuilt Binaries

Prebuilt binaries are available on [GitHub Releases](https://github.com/Indus-Stack/rekuiper/releases):

```shell
# Example for Linux x86_64 (replace with desired release tag)
curl -LO https://github.com/Indus-Stack/rekuiper/releases/download/v2026.12.1/rekuiper-v2026.12.1-x86_64-unknown-linux-gnu.tar.gz
tar -xzf rekuiper-v2026.12.1-x86_64-unknown-linux-gnu.tar.gz
cd rekuiper-v2026.12.1-x86_64-unknown-linux-gnu

# Start the daemon
./bin/kuiperd
```

### Compile from Source

To compile rekuiper with specific CPU architecture optimizations:

**Prerequisites:** Rust 1.80 or later, and Cargo.

```shell
# Clone the repository
git clone https://github.com/Indus-Stack/rekuiper.git
cd rekuiper

# Compile in release mode
cargo build --release

# The compiled binaries will be located at:
# target/release/kuiperd  (Server engine)
# target/release/kuiper   (CLI tool)
# target/release/rekuiper-mcp (MCP AI server)
```

Start the compiled daemon:

```shell
./target/release/kuiperd --etc etc --data data --log log
```

---

## 5. Configuration Reference

rekuiper reads configuration from `etc/kuiper.yaml`. The engine supports environment variable overrides that use a double-underscore (`__`) delimiter:

| Environment Variable | Config Equivalent | Default | Description |
| :--- | :--- | :--- | :--- |
| `KUIPER__BASIC__REST_PORT` | `basic.restPort` | `9081` | Port for the HTTP REST API |
| `KUIPER__BASIC__CLI_PORT` | `basic.cliPort` | `20499` | Port for the internal CLI management RPC |
| `KUIPER__BASIC__PROMETHEUS` | `basic.prometheus` | `false` | Enable Prometheus metrics at `/metrics` |
| `KUIPER__BASIC__CONSOLELOG` | `basic.consoleLog` | `true` | Log events directly to stdout / console |
| `LOG_LEVEL` | - | `info` | Logging verbosity (`debug`, `info`, `warn`, `error`) |
| `MQTT_SOURCE__DEFAULT__SERVERS` | `mqtt.default.servers` | `[tcp://127.0.0.1:1883]` | Default MQTT broker address list |

---

## 6. Systemd Service Setup (Linux)

To run rekuiper as a background system service on Linux gateways:

Create `/etc/systemd/system/rekuiper.service`:

```ini
[Unit]
Description=rekuiper Stream Processing Engine
After=network.target

[Service]
Type=simple
User=rekuiper
ExecStart=/opt/rekuiper/bin/kuiperd --etc /opt/rekuiper/etc --data /opt/rekuiper/data --log /opt/rekuiper/log
Restart=always
RestartSec=5s
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Enable and start the service:

```shell
sudo systemctl daemon-reload
sudo systemctl enable --now rekuiper
sudo systemctl status rekuiper
```

---

## 7. Kubernetes Deployment via Helm

Deploy `rekuiper` on Kubernetes or edge distributions (K3s, MicroK8s) using the official Helm chart:

```shell
# Clone the repository
git clone https://github.com/Indus-Stack/rekuiper.git
cd rekuiper

# Create a Secret with a unique management password, then install the chart
kubectl create secret generic rekuiper-management --from-literal=ui-password='replace-with-a-unique-16-character-password'
helm install rekuiper deploy/chart/rekuiper --set management.existingSecret=rekuiper-management
```

If using an existing persistent volume claim, verify the SQLite database and its sibling `-wal` file are writable only by the rekuiper container UID 1001. The access mode alone is not a file-permission boundary.

### Custom Configurations

Configure custom settings such as persistent volume claims:

```shell
helm install rekuiper deploy/chart/rekuiper \
  --set management.existingSecret=rekuiper-management \
  --set persistence.enabled=true \
  --set persistence.size=1Gi
```

For the complete values schema, review the [rekuiper Helm Chart Documentation](https://github.com/Indus-Stack/rekuiper/tree/main/deploy/chart/rekuiper).

---

## 8. Cargo (crates.io) Installation

You can install rekuiper as a Rust crate using Cargo. The official package name on crates.io is **`rule-engine`**.

![Cargo Installation and Scaffolding Flow](public/diagrams/cargo-install-flow.svg)

### 8.1 Install the Package

Install from source using `cargo`:

```shell
cargo install rule-engine
```

Or install pre-compiled binaries directly using `cargo-binstall`:

```shell
cargo binstall rule-engine
```

This command installs three binary aliases in `~/.cargo/bin/`:
- `rule-engine` (primary command)
- `kuiperd` (100% drop-in command for LF Edge eKuiper)
- `rekuiperd`

### 8.2 Scaffold Configuration Files

`cargo install` copies only executable files. It does not copy default configuration directories.

Run the `init` command to create the default configuration files:

```shell
rule-engine init
```

Expected output:
```text
Scaffolding configuration in 'etc/':
  [CREATED] etc/kuiper.yaml
  [CREATED] etc/mqtt_source.yaml
  [CREATED] etc/client.yaml
  [CREATED] ./data/
  [CREATED] ./log/

Configuration complete! You can now start the daemon:
  rule-engine
```

To write configuration to a custom directory:

```shell
rule-engine init --dir /opt/rekuiper/etc
```

To overwrite existing files, add the `--force` flag:

```shell
rule-engine init --force
```

### 8.3 Start the Engine

Start the daemon:

```shell
rule-engine
```

Verify service status:

```shell
curl http://localhost:9081/ping
# Response: pong
```



