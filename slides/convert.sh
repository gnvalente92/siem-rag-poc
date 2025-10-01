#!/usr/bin/env bash
set -euo pipefail

if ! command -v pandoc >/dev/null 2>&1; then
  echo "Error: pandoc not found. Install from https://pandoc.org/install.html" >&2
  exit 1
fi

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
cd "$SCRIPT_DIR"

OUT="meetup-demo.pptx"
SRC="meetup-demo.md"

if [[ -f reference.pptx ]]; then
  echo "Using reference theme: reference.pptx"
  pandoc -t pptx -o "$OUT" --reference-doc=reference.pptx "$SRC"
else
  pandoc -t pptx -o "$OUT" "$SRC"
fi

echo "Wrote $(realpath "$OUT")"

