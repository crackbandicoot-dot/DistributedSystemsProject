#!/usr/bin/env bash
set -euo pipefail

# Always run from the repo root, no matter where the script is called from
cd "$(dirname "$0")/.."

# 1. Git hooks
chmod u+x .githooks/commit-msg
git config core.hooksPath .githooks
echo "✔ Git hooks configured"

# 2. Python virtual environment
if ! command -v python3.12 >/dev/null 2>&1; then
    echo "❌ python3.12 not found. Install it first." >&2
    exit 1
fi

if [ ! -d .venv ]; then
    python3.12 -m venv .venv
    echo "✔ Created .venv"
fi

# 3. Dependencies
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
echo "✔ Dependencies installed"

echo ""
echo "Done. Activate the environment with: source .venv/bin/activate"