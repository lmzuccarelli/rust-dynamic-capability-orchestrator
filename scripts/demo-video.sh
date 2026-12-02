#!/usr/bin/env bash
#
# Interactive runner for docs/DEMO_SCRIPT.md.
#
# Usage:
#   ./scripts/demo-video.sh [--no-pause] [--full-demo] [--skip-ci]
#
# The default pauses between sections so the presenter can narrate. The local
# demo is filtered to its narrative lines; pass --full-demo to show the complete
# policy/execution audit log.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PAUSE=1
FULL_DEMO=0
SKIP_CI=0

usage() {
  sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
}

while (($# > 0)); do
  case "$1" in
    --no-pause)
      PAUSE=0
      ;;
    --full-demo)
      FULL_DEMO=1
      ;;
    --skip-ci)
      SKIP_CI=1
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'unknown option: %s\n\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

CYAN=$'\033[1;36m'
DIM=$'\033[2m'
RESET=$'\033[0m'

section() {
  printf '\n%s== %s ==%s\n' "$CYAN" "$1" "$RESET"
}

run() {
  local title="$1"
  local cmd="$2"
  section "$title"
  printf '%s$ %s%s\n' "$DIM" "$cmd" "$RESET"
  bash -lc "$cmd"
  if ((PAUSE)); then
    read -r -p "Press Enter to continue... " _
  fi
}

run_allow_fail() {
  local title="$1"
  local cmd="$2"
  section "$title"
  printf '%s$ %s%s\n' "$DIM" "$cmd" "$RESET"
  set +e
  bash -lc "$cmd"
  local status=$?
  set -e
  printf 'exit code: %s (expected non-zero)\n' "$status"
  if ((PAUSE)); then
    read -r -p "Press Enter to continue... " _
  fi
}

section "00:00 Cold open"
run "Environment" 'pwd; rustc --version; cargo --version'

run "Command surface" 'make help'

run "dcoctl help" 'cargo run -q -p dco-cli -- help'

run "dcoctl version" 'cargo run -q -p dco-cli -- version'

run "Validate coordinator config" \
  'cargo run -q -p dco-cli -- config validate deploy/coordinator.json'

run "Validate worker config" \
  'cargo run -q -p dco-cli -- config validate deploy/worker.json'

run "Show worker config" \
  'cargo run -q -p dco-cli -- config show deploy/worker.json'

run_allow_fail "Fail-closed config validation" \
  "sed 's/\"max_concurrency\": 4/\"max_concurrency\": 0/' deploy/worker.json > /tmp/dco-worker-invalid.json && cargo run -q -p dco-cli -- config validate /tmp/dco-worker-invalid.json"

if ((FULL_DEMO)); then
  run "Core local demo (full audit output)" 'make demo'
else
  run "Core local demo (narrative lines)" \
    "make demo 2>&1 | grep -E '(Registered skills|Discovered capabilities|Schema-composed|Route decision|Routed result|Uppercase result|Word count result|DAG completion order|DAG summary|Protected skill|Agent |Child agent|Persisted agent lifecycle)'"
fi

run "Distributed execution" 'cargo run -q -p dco-demo --bin distributed'

section "Feature proof reel"
printf '%s$ cargo test -q -p <crate> --all-features%s\n' "$DIM" "$RESET"
for crate in \
  dco-core \
  dco-registry \
  dco-security \
  dco-runtime \
  dco-history \
  dco-orchestrator \
  dco-agents \
  dco-models \
  dco-adapters \
  dco-sandbox \
  dco-coordination \
  dco-observability \
  dco-deploy \
  dco-readiness
do
  printf '\n%s--- %s ---%s\n' "$CYAN" "$crate" "$RESET"
  cargo test -q -p "$crate" --all-features
done
if ((PAUSE)); then
  read -r -p "Press Enter to continue... " _
fi

run "Skill/adapter conformance" 'make conformance'

run "Standalone skill template" 'make template-check'

if ((SKIP_CI)); then
  section "Quality gate skipped (--skip-ci)"
else
  run "Quality gate" 'make ci'
fi

section "Demo complete"
printf '%sQuestions to answer on camera:%s\n' "$CYAN" "$RESET"
printf '  - Which parts are deterministic by default?\n'
printf '  - Who owns authorization and secret storage?\n'
printf '  - What must a host supply before production?\n'
