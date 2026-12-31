# LYAPUNOV installation

LYAPUNOV supports three installation paths:

1. **Docker Compose** for the complete local platform.
2. **Source install** for development on Linux, macOS, WSL and Windows.
3. **Binary distribution** (`.zip` / `.tar.gz`) for machines without the source tree.

All paths require **Java 21** for the CLI tools. Docker Compose also requires Docker Desktop or Docker Engine with the Compose plugin.

> **Local demo only:** the Compose stack uses development credentials, unauthenticated HTTP APIs and plaintext single-node Kafka, with host ports bound to `127.0.0.1`. Production deployment needs authentication/authorization, secret handling, TLS/SASL, replicated infrastructure and operational procedures. See [INFRASTRUCTURE.md](INFRASTRUCTURE.md#localdemo-only-deployment-boundary).

---

## 1. Docker Compose (recommended for the full stack)

```bash
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
docker compose up --build -d
docker compose ps
```

Verify the local APIs:

```bash
curl http://127.0.0.1:8080/api/v1/health
curl http://127.0.0.1:8081/health
```

Useful ports:

| Service | Address | Purpose |
| --- | --- | --- |
| Health API | `127.0.0.1:8080` | Health and readiness |
| Reliability API | `127.0.0.1:8081` | Event creation and operations |
| Kafka | `localhost:9092` | Broker bootstrap server |
| PostgreSQL | `localhost:5432` | Outbox, inbox and heartbeat state |
| Prometheus | `127.0.0.1:9090` | Metrics and alerts |
| Grafana | `127.0.0.1:3000` | Worker and reliability dashboards |

The default development credentials are `lyapunov` / `password` for PostgreSQL and `admin` / `admin` for Grafana. Override them with `POSTGRES_PASSWORD` and `GRAFANA_PASSWORD`.

---

## 2. Source install

### Linux, macOS and WSL

```bash
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
./scripts/install-lyapunov.sh
"$HOME/.local/bin/lyapunov" --version
```

The installer builds the shaded jar, installs it under `${LYAPUNOV_HOME:-$HOME/.lyapunov}` and writes a shim to `${LYAPUNOV_BIN:-$HOME/.local/bin}`. Add that directory to `PATH` to use `lyapunov` without a full path:

```bash
export PATH="$HOME/.local/bin:$PATH"
```

### Windows (PowerShell)

```powershell
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
.\scripts\install-lyapunov.ps1
& "$env:USERPROFILE\.lyapunov\bin\lyapunov.cmd" --version
```

The Windows installer places launchers under `%USERPROFILE%\.lyapunov\bin` by default and adds that directory to the user `PATH` when possible. Open a new terminal after installation.

### Developer launcher (no install)

If you only want to run from a checkout:

```bash
./mvnw -DskipTests package
./scripts/lyapunov --help
```

```powershell
.\mvnw.cmd -DskipTests package
.\scripts\lyapunov.cmd --help
```

The launchers are version-agnostic: they select the newest `target/*-all.jar`.

---

## 3. Binary distribution

Each successful `package` build produces:

- `target/lyapunov-<version>-bin.zip` (Windows and general use)
- `target/lyapunov-<version>-bin.tar.gz` (Linux, macOS and WSL)

The archive contains:

```text
lyapunov-<version>/
├── bin/lyapunov          # POSIX launcher
├── bin/lyapunov.cmd      # Windows launcher
├── lib/lyapunov-<version>-all.jar
├── LICENSE
├── README.md
├── CHANGELOG.md
└── docs/*.md
```

### Linux, macOS and WSL

```bash
tar -xzf lyapunov-*-bin.tar.gz
cd lyapunov-*/
./bin/lyapunov --version
```

To make it global:

```bash
export PATH="$PWD/bin:$PATH"
lyapunov --version
```

### Windows (PowerShell)

```powershell
$archive = Get-ChildItem .\lyapunov-*-bin.zip | Select-Object -First 1
Expand-Archive $archive.FullName -DestinationPath .
cd (Get-ChildItem -Directory -Filter 'lyapunov-*' | Sort-Object LastWriteTime -Descending | Select-Object -First 1).FullName
.\bin\lyapunov.cmd --version
```

`JAVA_OPTS` is honoured by both launchers, for example:

```bash
JAVA_OPTS="-Xmx1g" ./bin/lyapunov --help
```

```powershell
$env:JAVA_OPTS = "-Xmx1g"
.\bin\lyapunov.cmd --help
```

---

## 4. Container image (GHCR) and Homebrew

### Container image

Every `v*` tag publishes `ghcr.io/bagichethan-decode/lyapunov:<version>` (plus `:latest` for non-prerelease tags) via [.github/workflows/docker.yml](../.github/workflows/docker.yml); you can also trigger that workflow manually from the Actions tab (`workflow_dispatch` publishes the `pom.xml` version). The image defaults to the Reliability API with the bundled workbench UI; set `JAVA_MAIN_CLASS` to run a component instead (for example `com.lyapunov.cli.OutboxRelayWorkerCli`). A single container still needs a reachable PostgreSQL and Kafka — for the instant local stack, use `lyapunov demo` or the Compose file in this repository.

```bash
docker run --rm -p 127.0.0.1:8081:8081 \
  -e LYAPUNOV_JDBC_URL=jdbc:postgresql://host.docker.internal:5432/lyapunov \
  -e LYAPUNOV_DB_USER=lyapunov \
  -e LYAPUNOV_DB_PASSWORD=password \
  -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 \
  -e LYAPUNOV_API_TOKENS='demo-token:demo:events:read,events:write,workers:read,chaos:control,dlq:operator,metrics:read' \
  -e LYAPUNOV_API_HOST=0.0.0.0 \
  ghcr.io/bagichethan-decode/lyapunov:<version>
```

### Homebrew

A formula mirroring the GitHub release tarball lives at `packaging/homebrew/lyapunov.rb`. To publish it, copy that file into a `homebrew-tap` repository for the `bagichethan-decode` GitHub account (for example `bagichethan-decode/homebrew-tap`, `Formula/lyapunov.rb`), update its `url`/`sha256` per release, then:

```bash
brew tap bagichethan-decode/tap
brew install lyapunov
lyapunov --version
```

The formula depends on OpenJDK 21 from Homebrew and invokes the shaded jar from the release tarball.

---

## Configuration

The CLI talks to the Reliability API unless a command uses the database directly.

| Variable | Default | Used by |
| --- | --- | --- |
| `LYAPUNOV_API_URL` | `http://127.0.0.1:8081` | `lyapunov status`, `workers`, `events` |
| `LYAPUNOV_JDBC_URL` | `jdbc:postgresql://localhost:5432/lyapunov` | chaos, metrics, evidence, benchmarks |
| `LYAPUNOV_DB_USER` | `lyapunov` | chaos, metrics, evidence, benchmarks |
| `LYAPUNOV_DB_PASSWORD` | `password` | chaos, metrics, evidence, benchmarks |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | worker, consumer, evidence |
| `LYAPUNOV_KAFKA_TOPIC` | `lyapunov.events` | worker, consumer, evidence |
| `LYAPUNOV_CLASSPATH` | detected from `target/` | evidence harness subprocesses |

See [INTEGRATING_YOUR_APPLICATION.md](INTEGRATING_YOUR_APPLICATION.md) for the single-transaction application example, [RELEASE_AND_PACKAGING.md](RELEASE_AND_PACKAGING.md) for artifact verification, and [RELIABILITY_EVIDENCE.md](RELIABILITY_EVIDENCE.md) for fault injection and evidence runs.
