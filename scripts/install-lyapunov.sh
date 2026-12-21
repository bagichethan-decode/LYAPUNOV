#!/bin/sh
# Install LYAPUNOV from source on Linux, macOS and WSL.
#
# Usage:
#   ./scripts/install-lyapunov.sh
#   LYAPUNOV_HOME="$HOME/.local/share/lyapunov" ./scripts/install-lyapunov.sh
#
# Optional environment:
#   LYAPUNOV_HOME   installation prefix (default: $HOME/.lyapunov)
#   LYAPUNOV_BIN    directory for the `lyapunov` shim (default: $HOME/.local/bin)
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
HOME_DIR=${HOME:-}
if [ -z "$HOME_DIR" ]; then
    echo "install-lyapunov: HOME must be set" >&2
    exit 1
fi

PREFIX=${LYAPUNOV_HOME:-"$HOME_DIR/.lyapunov"}
BIN_DIR=${LYAPUNOV_BIN:-"$HOME_DIR/.local/bin"}

if ! command -v java >/dev/null 2>&1; then
    echo "install-lyapunov: Java 21 or newer is required on PATH" >&2
    exit 1
fi

echo "==> Building LYAPUNOV"
if [ -x "$ROOT/mvnw" ]; then
    (cd "$ROOT" && ./mvnw -q -DskipTests package)
else
    (cd "$ROOT" && mvn -q -DskipTests package)
fi

JAR=""
for candidate in "$ROOT"/target/*-all.jar; do
    if [ -f "$candidate" ]; then
        JAR=$candidate
        break
    fi
done

if [ -z "$JAR" ]; then
    echo "install-lyapunov: no shaded jar was produced" >&2
    exit 1
fi

echo "==> Installing to $PREFIX"
mkdir -p "$PREFIX/lib" "$PREFIX/bin" "$BIN_DIR"
cp "$JAR" "$PREFIX/lib/"
cp "$ROOT/src/main/dist/bin/lyapunov" "$PREFIX/bin/lyapunov"
chmod 0755 "$PREFIX/bin/lyapunov"

SHIM="$BIN_DIR/lyapunov"
cat > "$SHIM" <<EOF
#!/bin/sh
exec "$PREFIX/bin/lyapunov" "\$@"
EOF
chmod 0755 "$SHIM"

echo
echo "LYAPUNOV installed."
echo "  Prefix: $PREFIX"
echo "  Command: $SHIM"
echo
echo "Verify with:"
echo "  $SHIM --help"
echo
echo "If $BIN_DIR is not on PATH, add this to your shell profile:"
echo "  export PATH=\"$BIN_DIR:\$PATH\""
