#!/usr/bin/env bash
# Boot a broker and use it, as a CI gate: `fluxor ci` builds and lints every
# graph and module, and none of that says a client is served. The cases are
# `tests/integration/broker_smoke.py`'s. `[ci.test] scripts` in fluxor.toml
# is what makes this run.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 tests/integration/broker_smoke.py
