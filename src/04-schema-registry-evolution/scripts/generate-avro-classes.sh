#!/usr/bin/env bash
# Regenerate C# Avro classes from the .avsc files using Apache.Avro.Tools (avrogen).
# Writes output into generated/. After running, copy the class body into the
# matching ProducerVN.cs / ConsumerVN.cs files — the runtime uses the INLINED
# copy, this folder is kept only for diff visibility.
#
# Deps: dotnet SDK 10+, internet access for the first install.

set -euo pipefail

AVRO_TOOLS_VERSION=${AVRO_TOOLS_VERSION:-1.12.1}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCHEMAS_DIR="$ROOT/schemas"
OUT_DIR="$ROOT/generated"

mkdir -p "$OUT_DIR"

if ! command -v dotnet >/dev/null 2>&1; then
    echo "error: dotnet SDK not found on PATH" >&2
    exit 1
fi

if ! dotnet tool list -g | grep -qi "apache.avro.tools"; then
    echo "-> installing Apache.Avro.Tools@$AVRO_TOOLS_VERSION as global tool"
    dotnet tool install -g Apache.Avro.Tools --version "$AVRO_TOOLS_VERSION"
else
    echo "-> Apache.Avro.Tools already installed (global)"
fi

if ! command -v avrogen >/dev/null 2>&1; then
    echo "error: avrogen not on PATH — make sure ~/.dotnet/tools is in PATH" >&2
    exit 1
fi

# avrogen always writes to <out>/Contracts/CustomerUpgraded.cs because every schema
# shares the same record name+namespace. Rename per-version after each run.
for v in v1 v2 v3; do
    schema="$SCHEMAS_DIR/customer-upgraded-$v.avsc"
    echo "-> generating from $schema"
    avrogen -s "$schema" "$OUT_DIR"
    mv "$OUT_DIR/Contracts/CustomerUpgraded.cs" "$OUT_DIR/CustomerUpgraded$(echo "$v" | tr '[:lower:]' '[:upper:]').cs"
done
rmdir "$OUT_DIR/Contracts" 2>/dev/null || true

echo
echo "generated sources written to $OUT_DIR/"
echo "REMINDER: copy the class body from generated/CustomerUpgradedVN.cs"
echo "          into the Contracts namespace block at the bottom of each"
echo "          ProducerVN.cs / ConsumerVN.cs (the runtime uses the inlined copy)."
