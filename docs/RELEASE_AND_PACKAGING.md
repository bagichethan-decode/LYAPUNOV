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
JAR=$(ls target/*-all.jar)
java -cp "$JAR" com.lyapunov.cli.OutboxRelayWorkerCli
java -cp "$JAR" com.lyapunov.cli.KafkaInboxConsumerCli
java -cp "$JAR" com.lyapunov.evidence.ReliabilityEvidenceCli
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
JAR=$(ls target/*-all.jar)
test -s "$JAR"
unzip -l target/*-bin.zip | grep -E 'bin/lyapunov|lib/.*-all.jar'
tar -tzf target/*-bin.tar.gz | grep -E 'bin/lyapunov|lib/.*-all.jar'
```

Windows PowerShell:

```powershell
Add-Type -AssemblyName System.IO.Compression.FileSystem
$zipPath = Get-ChildItem target\*-bin.zip | Select-Object -First 1 -ExpandProperty FullName
$zip = [System.IO.Compression.ZipFile]::OpenRead($zipPath)
$zip.Entries | Where-Object { $_.FullName -match 'bin/lyapunov|lib/.*-all.jar' } | Select-Object FullName
$zip.Dispose()
$tarPath = Get-ChildItem target\*-bin.tar.gz | Select-Object -First 1 -ExpandProperty FullName
tar -tzf $tarPath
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
4. Tag the commit with the new version: `git tag -a vX.Y.Z -m "LYAPUNOV vX.Y.Z"` (replacing `X.Y.Z` with the release version from `pom.xml`, which must match `frontend/package.json`) and push the tag. The release workflow fails if the tag version does not match `pom.xml`.
5. `.github/workflows/release.yml` builds the artifacts and attaches the shaded jar, zip and tar.gz to the GitHub release. In parallel, `.github/workflows/docker.yml` publishes the GHCR container image `ghcr.io/bagichethan-decode/lyapunov:<version>` (plus `:latest` for non-prerelease tags); it can also be run manually from the Actions tab to publish the `pom.xml` version without a new tag. Update `packaging/homebrew/lyapunov.rb` (`url`/`sha256`) from the published tarball asset when publishing to a Homebrew tap.
6. Publish the release notes from `CHANGELOG.md`.
7. Confirm the GitHub release contains exactly the three assets for the new version (`lyapunov-<version>-all.jar`, `lyapunov-<version>-bin.zip`, `lyapunov-<version>-bin.tar.gz`) and no assets from earlier versions; delete any stale asset if a previous run left one behind.

Snapshot builds are not released. The assembly id `bin` and artifact versions are derived from `pom.xml`, so no manual version edits are required in the descriptor.

## Cross-platform notes

- POSIX launchers use `/bin/sh` and accept `JAVA_OPTS` as word-split JVM flags.
- Windows launchers are `.cmd` files for `cmd.exe` and PowerShell.
- Both prefer `lib/*-all.jar` inside the distribution and fall back to `../target/*-all.jar` in a source checkout.
- The archive sets executable permissions on the POSIX launcher; Windows ignores that metadata.
- No native binaries are required. Java 21 and Docker are the only host prerequisites for the full platform.
