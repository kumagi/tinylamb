#!/usr/bin/env bash
# Local controller for the continuous SQL fuzzing campaign on `ssh oci`.
#
# Usage:
#   scripts/oci_fuzz.sh deploy          # Sync code, build fuzzers on oci, start daemon
#   scripts/oci_fuzz.sh sync            # Sync local source tree to oci
#   scripts/oci_fuzz.sh build           # Configure and build fuzzers on oci
#   scripts/oci_fuzz.sh status          # Show live worker status, throughput & findings
#   scripts/oci_fuzz.sh collect [--drain|--clear]  # Pull failing SQL queries & .test repros locally
#   scripts/oci_fuzz.sh logs [pattern]  # View recent remote fuzzer logs
#   scripts/oci_fuzz.sh start           # Start remote fuzzer supervisor
#   scripts/oci_fuzz.sh stop            # Stop remote fuzzer supervisor
#   scripts/oci_fuzz.sh restart         # Restart remote fuzzer supervisor
#
# The supervisor runs the libFuzzer SQL workers and the out-of-core campaign
# (scripts/ooc_fuzz.py over build-fuzz/sql_ooc_fuzz, see docs/ooc_fuzzing.md).
# `collect` mirrors the remote findings into .fuzz_findings/; the out-of-core
# ones arrive bucketed by failure signature, with replayable traces:
#   .fuzz_findings/ooc/summary.json
#   .fuzz_findings/ooc/findings/<bucket>/{SIGNATURE,minimized.test,seed-N.test,*.report.txt}
# `collect --drain` also clears the remote findings; `deploy` clears them
# too (collect first), then syncs, rebuilds and restarts everything.
#
# The local .fuzz_findings/ store is add-only: collect stages the remote copy
# outside it and merges with `fuzz_collector.py --merge-from`, which never
# deletes or overwrites a local file.  Findings leave the store only through
# `fuzz_collector.py --retire ... --reason {bug-absent,regression-test}`,
# after an agent has verified the bug is gone or committed a regression test.

set -euo pipefail

LOCAL_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SSH_HOST="${TINYLAMB_OCI_HOST:-oci}"
# Default to the *remote* user's home: `$HOME` here would expand on the local
# machine (e.g. /home/kumagi) while the oci user differs (/home/ubuntu).
# quote_remote_path keeps the leading ~/ for remote tilde expansion; the
# systemd unit, which does not expand `~`, gets a path resolved on the remote.
REMOTE_ROOT="${TINYLAMB_OCI_DIR:-~/tinylamb}"
REMOTE_CAMPAIGN="${REMOTE_ROOT}/.fuzz_campaign"
# Shell-escaped forms for remote command strings: a TINYLAMB_OCI_DIR with
# spaces or shell metacharacters must not word-split on the remote side.
# A leading ~/ keeps remote tilde expansion: %q would escape it literal.
quote_remote_path() {
  if [[ "$1" == '~/'* ]]; then
    printf '~/%q' "${1:2}"
  else
    printf '%q' "$1"
  fi
}
printf -v REMOTE_ROOT_Q '%s' "$(quote_remote_path "${REMOTE_ROOT}")"
printf -v REMOTE_CAMPAIGN_Q '%s' "$(quote_remote_path "${REMOTE_CAMPAIGN}")"
LOCAL_FINDINGS_DIR="${LOCAL_ROOT}/.fuzz_findings"

FUZZ_TARGETS=(
  sql_oracle_fuzzer_libfuzzer
  sql_session_fuzzer_libfuzzer
  sql_join_fuzzer_libfuzzer
  sql_aggregate_fuzzer_libfuzzer
  sql_plan_cache_fuzzer_libfuzzer
  griffin_fuzzer_libfuzzer
  expr_oracle_fuzzer_libfuzzer
  sql_diff_oracle_fuzzer_libfuzzer
  sql_fastpath_diff_fuzzer
  googlesql_ast_fuzzer
  postgres_protocol_fuzzer
  postgres_session_fuzzer
  plan_quality_fuzzer_libfuzzer
  sql_ooc_fuzz
)

RSYNC_RSH="ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3"

ssh_oci() {
  ssh -o BatchMode=yes -o ConnectTimeout=10 \
    -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    "${SSH_HOST}" "$@"
}

cmd_sync() {
  echo "[oci_fuzz] Syncing local source tree to ${SSH_HOST}:${REMOTE_ROOT} ..."
  rsync -az --delete -e "${RSYNC_RSH}" \
    --exclude '.git/' \
    --exclude 'build*/' \
    --exclude '.fuzz*/' \
    --exclude '.t15-repro/' \
    --exclude '.freebuff/' \
    --exclude '.idea/' \
    --exclude 'Testing/' \
    --exclude 'tlaplus/out/' \
    --exclude '*.db' \
    --exclude '*.log' \
    "${LOCAL_ROOT}/" "${SSH_HOST}:${REMOTE_ROOT}/"
  ssh_oci "chmod +x ${REMOTE_ROOT_Q}/scripts/*.sh ${REMOTE_ROOT_Q}/scripts/*.py"
}

cmd_build() {
  echo "[oci_fuzz] Configuring and building SQL fuzzers on ${SSH_HOST} ..."
  local targets_str="${FUZZ_TARGETS[*]}"
  ssh_oci "bash -lc '
    set -euo pipefail
    cd ${REMOTE_ROOT_Q}
    mkdir -p ~/.local/share/googlesql-zygote
    for f in /tmp/eq_client /tmp/eq_client.c /tmp/execute_query.real; do
      if [[ -f \"\${f}\" ]]; then
        # Best-effort cache seeding: a missing or unwritable cache dir is
        # harmless because the original /tmp file still exists here.
        cp -p \"\${f}\" ~/.local/share/googlesql-zygote/ 2>/dev/null || true
      fi
    done
    for f in eq_client eq_client.c execute_query.real; do
      if [[ ! -e \"/tmp/\${f}\" && -e ~/.local/share/googlesql-zygote/\"\${f}\" ]]; then
        cp -p ~/.local/share/googlesql-zygote/\"\${f}\" \"/tmp/\${f}\"
        # Best-effort mode fix; if it fails the first invocation of the
        # helper reports the real error, so do not abort the whole build.
        chmod +x \"/tmp/\${f}\" 2>/dev/null || true
      fi
    done
    LAUNCHER_ARGS=\"\"
    if command -v ccache >/dev/null 2>&1; then
      LAUNCHER_ARGS=\"-DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache\"
    fi
    CC=clang CXX=clang++ cmake -S . -B build-fuzz -G Ninja \
      \${LAUNCHER_ARGS} \
      -DCMAKE_BUILD_TYPE=RelWithDebInfo \
      -DCMAKE_CXX_FLAGS=\"-UNDEBUG\" \
      -DTINYLAMB_ENABLE_SANITIZERS=ON \
      -DTINYLAMB_ENABLE_FUZZ=ON \
      -DTINYLAMB_ENABLE_GOOGLESQL=ON
    cmake --build build-fuzz -j\$(nproc) --target ${targets_str}
  '"
}

cmd_start() {
  echo "[oci_fuzz] Starting endless SQL fuzzer supervisor on ${SSH_HOST} ..."
  ssh_oci "bash -lc '
    set -euo pipefail
    mkdir -p ${REMOTE_CAMPAIGN_Q}/logs ~/.config/systemd/user
    # systemd does not expand ~ (nor shell escapes), so write the unit with
    # the checkout path resolved to an absolute path on the remote side.
    root_abs=\$(cd ${REMOTE_ROOT_Q} && pwd -P)
    cat > ~/.config/systemd/user/tinylamb-fuzz.service <<UNIT
[Unit]
Description=Tinylamb Continuous SQL Pattern Fuzzer Supervisor
After=network.target

[Service]
Type=simple
WorkingDirectory=\${root_abs}
ExecStart=\${root_abs}/scripts/remote_fuzz_supervisor.sh
Restart=always
RestartSec=5
StandardOutput=append:\${root_abs}/.fuzz_campaign/logs/supervisor.log
StandardError=append:\${root_abs}/.fuzz_campaign/logs/supervisor.log

[Install]
WantedBy=default.target
UNIT
    loginctl enable-linger \$(whoami) 2>/dev/null || true
    if systemctl --user daemon-reload >/dev/null 2>&1; then
      # enable is idempotent; the restart below is authoritative and is not
      # suppressed, so an enable failure does not need to abort here.
      systemctl --user enable tinylamb-fuzz.service >/dev/null 2>&1 || true
      systemctl --user restart tinylamb-fuzz.service
      sleep 2
      # status is informational only; a non-zero exit means inactive.
      systemctl --user status tinylamb-fuzz.service --no-pager --lines=5 || true
    else
      # Fallback if systemd user bus is unavailable
      if [[ -f \"${REMOTE_CAMPAIGN_Q}/supervisor.pid\" ]] &&
         pid=\$(cat -- \"${REMOTE_CAMPAIGN_Q}/supervisor.pid\") &&
         [[ \$pid =~ ^[1-9][0-9]*\$ ]] && kill -0 \"\$pid\" 2>/dev/null &&
         ps -p \"\$pid\" -o args= 2>/dev/null | grep -Fq \"remote_fuzz_supervisor.sh\"; then
        echo \"Supervisor already running with PID \$pid\"
      else
        nohup ${REMOTE_ROOT_Q}/scripts/remote_fuzz_supervisor.sh >>${REMOTE_CAMPAIGN_Q}/logs/supervisor.log 2>&1 &
        sleep 2
        echo \"Started supervisor in background (PID=\$(cat ${REMOTE_CAMPAIGN_Q}/supervisor.pid 2>/dev/null || echo unknown))\"
      fi
    fi
  '"
}

cmd_stop() {
  echo "[oci_fuzz] Stopping SQL fuzzer supervisor on ${SSH_HOST} ..."
  local root_arg
  printf -v root_arg '%q' "${REMOTE_ROOT}"
  ssh_oci "bash -s -- ${root_arg}" <<'REMOTE'
root=$1
if [[ $root == '~/'* ]]; then
  root="$HOME/${root:2}"
fi
root=$(cd -- "$root" && pwd -P) || exit 1
# Best-effort: the service may not be enabled for this user session. The
# pid-file and pkill fallbacks below still stop any stray supervisor.
systemctl --user stop tinylamb-fuzz.service 2>/dev/null || true
if [[ -f "$root/.fuzz_campaign/supervisor.pid" ]]; then
  # read returns 1 at EOF when the file lacks a trailing newline, yet the
  # pid is still assigned; it is validated before use below.
  read -r pid < "$root/.fuzz_campaign/supervisor.pid" || true
  if [[ $pid =~ ^[1-9][0-9]*$ ]] &&
     ps -p "$pid" -o args= 2>/dev/null | grep -Fq "remote_fuzz_supervisor.sh"; then
    kill -TERM "$pid" 2>/dev/null || true
  fi
fi
# The supervisor normally stops its own workers. Limit fallback matching
# to commands launched from the selected checkout's build directory.
pattern=$(printf '%s' "$root/build-fuzz/" | sed 's/[][\\.^$*+?{}()|]/\\&/g')
# pkill exits 1 when nothing matched, which is the normal case here.
pkill -f -- "^$pattern" 2>/dev/null || true
echo "Stopped."
REMOTE
}

cmd_status() {
  ssh_oci "bash -s -- ${REMOTE_ROOT_Q} ${REMOTE_CAMPAIGN_Q}" <<'REMOTE'
    set -euo pipefail
    cd -- "$1"
    campaign=$2
    if [[ -d /tmp/tinylamb-fuzz/corpus ]]; then
      # Best-effort additive mirror for the status view: never pass --delete,
      # because status is read-only and a stale/partial tmpfs must not wipe
      # the durable campaign corpus.
      rsync -a /tmp/tinylamb-fuzz/corpus/ "$campaign"/corpus/ 2>/dev/null || true
    fi
    if [[ -d /tmp/tinylamb-fuzz/logs ]]; then
      # Best-effort mirror for the status view; keep the rest of status alive.
      rsync -a /tmp/tinylamb-fuzz/logs/ "$campaign"/logs/ 2>/dev/null ||
        echo "WARN: could not refresh the campaign log mirror" >&2
    fi
    # Best-effort refresh of the summary; raw data is still printed below.
    python3 scripts/fuzz_collector.py --campaign-dir "$campaign" >/dev/null 2>&1 || true
    echo "=== [1] Service & Active Fuzzer Processes ==="
    if systemctl --user is-active tinylamb-fuzz.service >/dev/null 2>&1; then
      echo "Service: tinylamb-fuzz.service (ACTIVE)"
    elif [[ -f "$campaign/supervisor.pid" ]] &&
         pid=$(cat -- "$campaign/supervisor.pid") &&
         [[ $pid =~ ^[1-9][0-9]*$ ]] && kill -0 "$pid" 2>/dev/null &&
         ps -p "$pid" -o args= 2>/dev/null | grep -Fq "remote_fuzz_supervisor.sh"; then
      echo "Service: background supervisor PID $pid (ACTIVE)"
    else
      echo "Service: INACTIVE"
    fi
    # grep exits 1 when no process matches, which is the expected idle case.
    ps -eo pid,pcpu,pmem,etime,args | grep -E "remote_fuzz_supervisor|_fuzzer|sql_ooc_fuzz|ooc_fuzz\.py|execute_query.real" | grep -v -E "grep|bash -s|ssh " || true
    echo ""
    echo "=== [2] Worker Status & Corpus ==="
    for s in "$campaign"/status/worker-*.json; do
      [[ -f "${s}" ]] || continue
      echo "--- $(basename "${s}") ---"
      cat "${s}"
    done
    if [[ -d "$campaign"/corpus ]]; then
      echo "Corpus files per fuzzer:"
      for d in "$campaign"/corpus/*; do
        [[ -d "${d}" ]] || continue
        echo "  $(basename "${d}"): $(find "${d}" -maxdepth 1 -type f | wc -l) inputs"
      done
    fi
    echo ""
    echo "=== [3] Latest Worker Progress ==="
    for lf in "$campaign"/logs/worker-*.log; do
      [[ -f "${lf}" ]] || continue
      echo "--- $(basename "${lf}") (tail) ---"
      tail -n 4 "${lf}"
    done
    echo ""
    echo "=== [4] Resource Usage (/ and /tmp) ==="
    df -h / /tmp
    free -h
    echo ""
    echo "=== [5] Collected Failing Queries Summary ==="
    if [[ -f "$campaign/findings/SUMMARY.md" ]]; then
      cat -- "$campaign/findings/SUMMARY.md"
    else
      echo "No SUMMARY.md yet."
    fi
REMOTE
}

cmd_collect() (
  if (( $# > 1 )); then
    echo "[oci_fuzz] Error: unexpected extra arguments to collect: $*" >&2
    echo "Usage: $0 collect [--drain|--clear]" >&2
    exit 2
  fi
  local mode="${1:-}"
  case "${mode}" in
    ""|--drain|--clear)
      ;;
    *)
      echo "[oci_fuzz] Error: unknown collect mode: ${mode}" >&2
      echo "Usage: $0 collect [--drain|--clear]" >&2
      exit 2
      ;;
  esac
  echo "[oci_fuzz] Running remote collector and syncing new findings to ${LOCAL_FINDINGS_DIR} ..."
  ssh_oci "python3 ${REMOTE_ROOT_Q}/scripts/fuzz_collector.py --campaign-dir ${REMOTE_CAMPAIGN_Q}"
  mkdir -p "${LOCAL_FINDINGS_DIR}"
  # Stage outside the store, then merge add-only (never rsync --delete into
  # .fuzz_findings: a drained or freshly deployed remote is empty).
  local stage
  stage="$(mktemp -d "${TMPDIR:-/tmp}/tinylamb-fuzz-collect.XXXXXX")"
  # stage comes from mktemp -d and -- stops option parsing, so this only
  # removes the temporary staging directory created just above.
  trap 'rm -rf -- "${stage}"' EXIT
  rsync -az -e "${RSYNC_RSH}" --exclude 'raw/' "${SSH_HOST}:${REMOTE_CAMPAIGN}/findings/" "${stage}/"
  python3 "${LOCAL_ROOT}/scripts/fuzz_collector.py" \
    --merge-from "${stage}" --findings-dir "${LOCAL_FINDINGS_DIR}"
  if [[ "${mode}" == "--drain" || "${mode}" == "--clear" ]]; then
    echo "[oci_fuzz] Clearing remote findings directory (${mode}) ..."
    # Only clear the collector's findings tree.  Worker run directories are
    # not a merge source: an artifact there may still be waiting to be copied
    # into findings/, and deleting it by broad glob loses the only evidence.
    ssh_oci "rm -rf ${REMOTE_CAMPAIGN_Q}/findings/* && mkdir -p ${REMOTE_CAMPAIGN_Q}/findings/raw/crashes && python3 ${REMOTE_ROOT_Q}/scripts/fuzz_collector.py --campaign-dir ${REMOTE_CAMPAIGN_Q}"
  fi
  echo ""
  echo "[oci_fuzz] Local findings merged into: ${LOCAL_FINDINGS_DIR} (add-only)"
  echo "  - Summary:        ${LOCAL_FINDINGS_DIR}/SUMMARY.md"
  echo "  - JSONL index:    ${LOCAL_FINDINGS_DIR}/findings.jsonl"
  echo "  - Standalone SQL: ${LOCAL_FINDINGS_DIR}/sql/"
  echo "  - Replay .test:   ${LOCAL_FINDINGS_DIR}/tests/"
  echo "  - Full reports:   ${LOCAL_FINDINGS_DIR}/reports/"
  if [[ -d "${LOCAL_FINDINGS_DIR}/ooc" ]]; then
    local ooc_traces
    ooc_traces="$(find "${LOCAL_FINDINGS_DIR}/ooc/findings" -name '*.test' 2>/dev/null | wc -l)"
    if [[ -f "${LOCAL_FINDINGS_DIR}/ooc/summary.json" ]]; then
      echo "  - Out-of-core:    ${LOCAL_FINDINGS_DIR}/ooc/summary.json"
    else
      echo "  - Out-of-core:    ${LOCAL_FINDINGS_DIR}/ooc/ (summary.json pending)"
    fi
    echo "                    ${LOCAL_FINDINGS_DIR}/ooc/findings/<bucket>/  (${ooc_traces} trace(s))"
    echo "    report: scripts/ooc_fuzz.py report ${LOCAL_FINDINGS_DIR}/ooc"
    echo "    replay: scripts/ooc_fuzz.py replay --bin build/sql_ooc_fuzz ${LOCAL_FINDINGS_DIR}/ooc/findings"
  else
    echo "  - Out-of-core:    (no ooc/ directory on ${SSH_HOST} yet)"
  fi
  echo ""
  if [[ -f "${LOCAL_FINDINGS_DIR}/SUMMARY.md" ]]; then
    cat "${LOCAL_FINDINGS_DIR}/SUMMARY.md"
  fi
)

cmd_logs() {
  local campaign_arg pattern_arg
  printf -v campaign_arg '%q' "${REMOTE_CAMPAIGN}"
  printf -v pattern_arg '%q' "${1:-*}"
  ssh_oci "bash -s -- ${campaign_arg} ${pattern_arg}" <<'REMOTE'
campaign=$1
if [[ $campaign == '~/'* ]]; then
  campaign="$HOME/${campaign:2}"
fi
if [[ -d /tmp/tinylamb-fuzz/logs ]]; then
  # Best-effort log mirror for the view; a failure must not hide the logs.
  rsync -a /tmp/tinylamb-fuzz/logs/ "$campaign/logs/" 2>/dev/null ||
    echo 'WARN: could not refresh the campaign log mirror' >&2
fi
shopt -s nullglob
IFS=
pattern="*$2*.log"
if [[ $pattern == */* ]]; then
  echo 'log pattern must not contain /' >&2
  exit 2
fi
logs=()
for log in "$campaign"/logs/*.log; do
  [[ -f $log ]] || continue
  name=${log##*/}
  [[ $name == $pattern ]] && logs+=("$log")
done
if (( ${#logs[@]} )); then
  tail -n 25 -- "${logs[@]}"
else
  echo "No matching logs."
fi
REMOTE
}

cmd_deploy() {
  cmd_stop
  # Remote findings are about to be cleared: merge them into the local store
  # first.  `set -e` aborts the deploy if this fails, so nothing is cleared
  # that was not collected.
  cmd_collect
  # Paths are %q-escaped and the globs match only collector findings and
  # crash/repro artifacts; cmd_collect has already preserved them locally.
  ssh_oci "rm -rf ${REMOTE_CAMPAIGN_Q}/findings/* /tmp/tinylamb-fuzz/work/worker-*/*/*-repro-* /tmp/tinylamb-fuzz/work/worker-*/*/crash-* /tmp/tinylamb-fuzz/work/worker-*/*/timeout-* /tmp/tinylamb-fuzz/work/worker-*/*/oom-* && mkdir -p ${REMOTE_CAMPAIGN_Q}/findings/raw/crashes"
  cmd_sync
  cmd_build
  cmd_start
  cmd_status
}

case "${1:-status}" in
  deploy)
    cmd_deploy
    ;;
  sync)
    cmd_sync
    ;;
  build)
    cmd_build
    ;;
  start)
    cmd_start
    ;;
  stop)
    cmd_stop
    ;;
  restart)
    cmd_stop
    cmd_start
    ;;
  status)
    cmd_status
    ;;
  collect)
    shift
    cmd_collect "$@"
    ;;
  logs)
    cmd_logs "${2:-*}"
    ;;
  *)
    echo "Usage: $0 {deploy|sync|build|start|stop|restart|status|collect [--drain|--clear]|logs [pattern]}" >&2
    exit 1
    ;;
esac
