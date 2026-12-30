# LYAPUNOV release and packaging

> **Local/demo reliability tooling:** released artifacts are intended for local development, reliability experiments and learning. They do not include production authentication, secret management or TLS/SASL. See [INFRASTRUCTURE.md](INFRASTRUCTURE.md#localdemo-only-deployment-boundary).

## Build artifacts

`mvn package` produces three distributable artifacts in `target/`:

| Artifact | Contents | Intended use |
| --- | --- | --- |
| `lyapunov-<version>-all.jar` | Application classes plus all runtime dependencies | Run any CLI directly |
| `lyapunov-<version>-bin.zip` | POSIX/Windows launchers, shaded jar, license and docs | Windows and general distribution |
| `lyapunov-<version>-bin.tar.gz` | Same layout with POSIX permissions | Linux, macOS and WSL distribution |

The shaded jar keeps `com.lyapunov.cli.LyapunovCli` as its `Main-Class`. Every other entry point is run with `java -cp <all.jar> <fully-qualified-class>`, for example:

```bash
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.cli.OutboxRelayWorkerCli
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.cli.KafkaInboxConsumerCli
java -cp target/lyapunov-0.3.1-all.jar com.lyapunov.evidence.ReliabilityEvidenceCli
```

## Build

Linux, macOS and WSL:

```bash
./mvnw -B -ntp clean package
```

Windows:

```powershell
.\mvnw.cmd -B -ntp clean package
```

## Verify the archives

Linux, macOS and WSL:

```bash
test -f target/lyapunov-0.3.1-all.jar
unzip -l target/lyapunov-0.3.1-bin.zip | grep -E 'bin/lyapunov|lib/.*-all.jar'
tar -tzf target/lyapunov-0.3.1-bin.tar.gz | grep -E 'bin/lyapunov|lib/.*-all.jar'
```

Windows PowerShell:

```powershell
Add-Type -AssemblyName System.IO.Compression.FileSystem
$zip = [System.IO.Compression.ZipFile]::OpenRead('target\lyapunov-0.3.1-bin.zip')
$zip.Entries | Where-Object { $_.FullName -match 'bin/lyapunov|lib/.*-all.jar' } | Select-Object FullName
$zip.Dispose()
tar -tzf target\lyapunov-0.3.1-bin.tar.gz
```

Smoke test the distribution launcher:

```bash
./bin/lyapunov --version
./bin/lyapunov --help
```

## Release procedure

1. Update `CHANGELOG.md` with the final version and date.
2. Confirm `./mvnw -B -ntp clean verify` passes on a clean checkout.
3. Confirm the real-process and reliability evidence reports (`real-process-failure-recovery.json`, `publish-window-dedup.json`, `consumer-inbox-dedup.json` and `worker-crash-recovery.json`, all asserted in CI's `real-process-evidence` job) have verdict `PASS` for that commit.
4. Tag the commit with the new version: `git tag -a vX.Y.Z -m "LYAPUNOV vX.Y.Z"` (replacing `X.Y.Z` with the release version from `pom.xml`) and push the tag.
5. `.github/workflows/release.yml` builds the artifacts and attaches the shaded jar, zip and tar.gz to the GitHub release.
6. Publish the release notes from `CHANGELOG.md`.

Snapshot builds are not released. The assembly id `bin` and artifact versions are derived from `pom.xml`, so no manual version edits are required in the descriptor.

## Cross-platform notes

- POSIX launchers use `/bin/sh` and accept `JAVA_OPTS` as word-split JVM flags.
- Windows launchers are `.cmd` files for `cmd.exe` and PowerShell.
- Both prefer `lib/*-all.jar` inside the distribution and fall back to `../target/*-all.jar` in a source checkout.
- The archive sets executable permissions on the POSIX launcher; Windows ignores that metadata.
- No native binaries are required. Java 21 and Docker are the only host prerequisites for the full platform.
