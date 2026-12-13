#!/usr/bin/env bash
# Local controller for the continuous lightweight C++ fuzzing campaign on
# `ssh oci-small1` and `ssh oci-small2` (VM.Standard.E2.1.Micro: x86_64 AMD
# EPYC 7551, 1 GB RAM).
#
# Because oci-small1 / oci-small2 only have 1 GB RAM and run x86_64 Ubuntu,
# this script compiles the fuzzer binaries locally with `-DTINYLAMB_ARCH=znver1`
# (in seconds on 32 threads) and syncs only the compiled binaries + supervisor
# to each remote host, where they run continuously under `nice -n 19 ionice -c 3`
# and `-rss_limit_mb=192`.
#
# Usage:
#   scripts/oci_small_fuzz.sh deploy          # Build locally, sync binaries, start daemons
#   scripts/oci_small_fuzz.sh build           # Build x86_64 (znver1) libFuzzer binaries locally
#   scripts/oci_small_fuzz.sh sync            # Sync fuzzer binaries and supervisor to the hosts
#   scripts/oci_small_fuzz.sh status          # Show live status, CPU/RAM & findings on all hosts
#   scripts/oci_small_fuzz.sh collect [--drain|--clear] # Pull crash/mismatch reports locally
#   scripts/oci_small_fuzz.sh logs [target]   # View recent remote fuzzer logs
#   scripts/oci_small_fuzz.sh start           # Start remote fuzzer supervisors
#   scripts/oci_small_fuzz.sh stop            # Stop remote fuzzer supervisors
#   scripts/oci_small_fuzz.sh restart         # Restart remote fuzzer supervisors
#
# Target a single host via:
#   TINYLAMB_OCI_SMALL_HOST=oci-small2 scripts/oci_small_fuzz.sh status

set -euo pipefail

LOCAL_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOCAL_BUILD_DIR="${TINYLAMB_SMALL_FUZZ_BUILD_DIR:-${LOCAL_ROOT}/build-fuzz-small}"
if [[ -n "${TINYLAMB_OCI_SMALL_HOST:-}" ]]; then
  read -r -a SSH_HOSTS <<< "${TINYLAMB_OCI_SMALL_HOST}"
else
  read -r -a SSH_HOSTS <<< "${TINYLAMB_OCI_SMALL_HOSTS:-oci-small1 oci-small2}"
fi
REMOTE_ROOT="${TINYLAMB_OCI_SMALL_DIR:-~/tinylamb-small-fuzz}"
REMOTE_CAMPAIGN="${REMOTE_ROOT}/campaign"
# Shell-escaped forms for remote command strings: a TINYLAMB_OCI_SMALL_DIR
# with spaces or metacharacters must not word-split on the remote side (see
# oci_fuzz.sh). Keep a leading ~/ unescaped so the remote shell expands it.
quote_remote_path() {
  if [[ "$1" == '~/'* ]]; then
    printf '~/%q' "${1:2}"
  else
    printf '%q' "$1"
  fi
}
printf -v REMOTE_ROOT_Q '%s' "$(quote_remote_path "${REMOTE_ROOT}")"
printf -v REMOTE_CAMPAIGN_Q '%s' "$(quote_remote_path "${REMOTE_CAMPAIGN}")"
LOCAL_FINDINGS_DIR="${LOCAL_ROOT}/.fuzz_findings_small"

SMALL_FUZZ_TARGETS=(
  memcmp_fuzzer
  row_codec_fuzzer
  value_fuzzer
  date_interval_fuzzer
  encode_agree_fuzzer
  schema_fuzzer
  lsm_merge_fuzzer
  memtable_model_fuzzer
  nullmap_varchar_fuzzer
  region_scheme_fuzzer
  expression_fuzzer
  cast_fuzzer
  function_fuzzer
  pax_mutate_fuzzer
  data_chunk_fuzzer
  chunk_footer_fuzzer
  footer_sections_fuzzer
  logger_fuzzer
  tlcs_compression_fuzzer
  zone_map_scan_filter_fuzzer
  ooc_spill_memory_fuzzer
  json_proto_fuzzer
  collation_sort_codec_fuzzer
  lsm_index_fuzzer
  recovery_checkpoint_fuzzer
  mvcc_fuzzer
  tlcs_file_fuzzer
  ooc_codec_runtime_filter_fuzzer
  ooc_pipeline_sinks_fuzzer
  window_eval_fuzzer
  table_fuzzer
  plan_quality_fuzzer_libfuzzer
)

RSYNC_RSH="ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3"

ssh_host() {
  local host="$1"
  shift
  ssh -o BatchMode=yes -o ConnectTimeout=10 \
    -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    "${host}" "$@"
}

remote_has_rsync() {
  local host="$1"
  ssh_host "${host}" "command -v rsync >/dev/null 2>&1"
}

cmd_build() {
  echo "[oci_small_fuzz] Building x86_64 (znver1) libFuzzer binaries locally in ${LOCAL_BUILD_DIR} ..."
  local launcher_args=()
  if command -v ccache >/dev/null 2>&1; then
    launcher_args=(-DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache)
  fi
  CC=clang CXX=clang++ cmake -S "${LOCAL_ROOT}" -B "${LOCAL_BUILD_DIR}" -G Ninja \
    "${launcher_args[@]}" \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DTINYLAMB_ARCH=znver1 \
    -DCMAKE_CXX_FLAGS="-UNDEBUG" \
    -DTINYLAMB_ENABLE_SANITIZERS=ON \
    -DTINYLAMB_ENABLE_FUZZ=ON \
    -DTINYLAMB_ENABLE_GOOGLESQL=OFF \
    -DTINYLAMB_ENABLE_LLVM_JIT=OFF
  cmake --build "${LOCAL_BUILD_DIR}" -j"$(nproc)" --target "${SMALL_FUZZ_TARGETS[@]}"
}

sync_one_host() {
  local host="$1"
  echo "[oci_small_fuzz] Syncing fuzzer binaries and supervisor to ${host}:${REMOTE_ROOT} ..."
  ssh_host "${host}" "mkdir -p ${REMOTE_ROOT_Q}/bin ${REMOTE_ROOT_Q}/scripts ${REMOTE_CAMPAIGN_Q}/logs"
  if remote_has_rsync "${host}"; then
    local bins=()
    for t in "${SMALL_FUZZ_TARGETS[@]}"; do
      bins+=("${LOCAL_BUILD_DIR}/${t}")
    done
    rsync -az -e "${RSYNC_RSH}" "${bins[@]}" "${host}:${REMOTE_ROOT}/bin/"
    # Sync only the supervisor program; never carry campaign state (a stale
    # supervisor.pid or status/current.json would be shown as a live session).
    rsync -az -e "${RSYNC_RSH}" --exclude 'supervisor.pid' --exclude 'status/*' \
      "${LOCAL_ROOT}/scripts/remote_small_fuzz_supervisor.sh" "${host}:${REMOTE_ROOT}/scripts/"
  else
    tar -C "${LOCAL_BUILD_DIR}" -czf - "${SMALL_FUZZ_TARGETS[@]}" \
      | ssh_host "${host}" "tar -xzf - -C ${REMOTE_ROOT_Q}/bin"
    tar -C "${LOCAL_ROOT}/scripts" -czf - remote_small_fuzz_supervisor.sh \
      | ssh_host "${host}" "tar -xzf - -C ${REMOTE_ROOT_Q}/scripts"
  fi
  ssh_host "${host}" "chmod +x ${REMOTE_ROOT_Q}/bin/* ${REMOTE_ROOT_Q}/scripts/*.sh"
}

cmd_sync() {
  for host in "${SSH_HOSTS[@]}"; do
    sync_one_host "${host}"
  done
}

start_one_host() {
  local host="$1"
  echo "[oci_small_fuzz] Starting nice=19 fuzzer supervisor on ${host} ..."
  ssh_host "${host}" "bash -lc '
    set -euo pipefail
    mkdir -p ${REMOTE_CAMPAIGN_Q}/logs ~/.config/systemd/user
    # current.json is copied from the last worker status; a fresh session
    # must not inherit the previous snapshot before its first worker.
    rm -f ${REMOTE_CAMPAIGN_Q}/status/current.json
    # systemd/execve do not expand a leading ~ in unit paths; resolve it
    # against the remote user home before writing the service file.
    remote_root=${REMOTE_ROOT_Q}
    if [[ \${remote_root} == \"~/\"* ]]; then
      remote_root=\${HOME}/\${remote_root:2}
    fi
    cat > ~/.config/systemd/user/tinylamb-small-fuzz.service <<UNIT
[Unit]
Description=Tinylamb Continuous Lightweight C++ Fuzzer Supervisor (nice=19)
After=network.target

[Service]
Type=simple
WorkingDirectory="\${remote_root}"
Environment=TINYLAMB_SMALL_FUZZ_RSS_MB=192
ExecStart=/usr/bin/nice -n 19 /usr/bin/ionice -c 3 "\${remote_root}/scripts/remote_small_fuzz_supervisor.sh"
Nice=19
IOSchedulingClass=idle
MemoryHigh=420M
MemoryMax=512M
Restart=always
RestartSec=5
StandardOutput=append:\${remote_root}/campaign/logs/supervisor.log
StandardError=append:\${remote_root}/campaign/logs/supervisor.log

[Install]
WantedBy=default.target
UNIT
    # Best-effort: lingering only keeps the service alive after logout; the
    # nohup fallback below still starts the supervisor when it is unsupported.
    loginctl enable-linger \$(whoami) 2>/dev/null || true
    if systemctl --user daemon-reload >/dev/null 2>&1; then
      # Best-effort: restart activates the unit even if enable fails.
      systemctl --user enable tinylamb-small-fuzz.service >/dev/null 2>&1 || true
      systemctl --user restart tinylamb-small-fuzz.service
      sleep 2
      systemctl --user status tinylamb-small-fuzz.service --no-pager --lines=6 || true
    else
      if [[ -f ${REMOTE_CAMPAIGN_Q}/supervisor.pid ]] &&
         pid=\$(cat -- ${REMOTE_CAMPAIGN_Q}/supervisor.pid) &&
         [[ \$pid =~ ^[1-9][0-9]*\$ ]] && kill -0 \"\$pid\" 2>/dev/null &&
         ps -p \"\$pid\" -o args= 2>/dev/null | grep -Fq \"remote_small_fuzz_supervisor.sh\"; then
        echo \"Supervisor already running with PID \$pid\"
      else
        TINYLAMB_SMALL_FUZZ_RSS_MB=192 nohup nice -n 19 ionice -c 3 ${REMOTE_ROOT_Q}/scripts/remote_small_fuzz_supervisor.sh >>${REMOTE_CAMPAIGN_Q}/logs/supervisor.log 2>&1 &
        sleep 2
        echo \"Started supervisor in background (PID=\$(cat ${REMOTE_CAMPAIGN_Q}/supervisor.pid 2>/dev/null || echo unknown))\"
      fi
    fi
  '"
}

cmd_start() {
  for host in "${SSH_HOSTS[@]}"; do
    start_one_host "${host}"
  done
}

stop_one_host() {
  local host="$1"
  echo "[oci_small_fuzz] Stopping fuzzer supervisor on ${host} ..."
  ssh_host "${host}" "bash -lc '
    systemctl --user stop tinylamb-small-fuzz.service 2>/dev/null || true
    if [[ -f ${REMOTE_CAMPAIGN_Q}/supervisor.pid ]]; then
      pid=\$(cat -- ${REMOTE_CAMPAIGN_Q}/supervisor.pid)
      if [[ \$pid =~ ^[1-9][0-9]*\$ ]] &&
         ps -p \"\${pid}\" -o args= 2>/dev/null | grep -Fq \"remote_small_fuzz_supervisor.sh\"; then
        kill -TERM \"\${pid}\" 2>/dev/null || true
      fi
    fi
    # Resolve ~/ on the remote side before matching executable paths so we
    # never kill supervisors or fuzzers belonging to another TINYLAMB_OCI_SMALL_DIR
    # (or an editor/pager viewing the script).
    if remote_root=\$(cd ${REMOTE_ROOT_Q} 2>/dev/null && pwd -P); then
      while IFS= read -r process; do
        read -r process_pid process_command <<< \"\${process}\"
        case \"\${process_command}\" in
          \"\${remote_root}/bin/\"*|\
          \"\${remote_root}/scripts/remote_small_fuzz_supervisor.sh\"*|\
          \"bash \${remote_root}/scripts/remote_small_fuzz_supervisor.sh\"*|\
          *\"/bash \${remote_root}/scripts/remote_small_fuzz_supervisor.sh\"*)
            kill -TERM \"\${process_pid}\" 2>/dev/null || true ;;
        esac
      done < <(ps -eo pid=,args=)
    fi
    echo \"Stopped on ${host}.\"
  '"
}

cmd_stop() {
  for host in "${SSH_HOSTS[@]}"; do
    stop_one_host "${host}"
  done
}

status_one_host() {
  local host="$1"
  echo "=================================================================="
  echo "  HOST: ${host}"
  echo "=================================================================="
  ssh_host "${host}" "bash -lc '
    set -euo pipefail
    echo \"=== [1] Service & Active Fuzzer Processes (with NI priority) ===\"
    if systemctl --user is-active tinylamb-small-fuzz.service >/dev/null 2>&1; then
      echo \"Service: tinylamb-small-fuzz.service (ACTIVE)\"
    elif [[ -f ${REMOTE_CAMPAIGN_Q}/supervisor.pid ]] &&
         pid=\$(cat -- ${REMOTE_CAMPAIGN_Q}/supervisor.pid) &&
         [[ \$pid =~ ^[1-9][0-9]*\$ ]] && kill -0 \"\$pid\" 2>/dev/null &&
         ps -p \"\$pid\" -o args= 2>/dev/null | grep -Fq \"remote_small_fuzz_supervisor.sh\"; then
      echo \"Service: background supervisor PID \$pid (ACTIVE)\"
    else
      echo \"Service: INACTIVE\"
    fi
    # grep exits 1 when no fuzzer is running; this is a status display, not a
    # gate, so keep going under `set -euo pipefail`.
    ps -eo pid,ni,pcpu,pmem,rss,etime,args | grep -E \"PID|remote_small_fuzz|_fuzzer\" | grep -v grep || true
    echo \"\"
    echo \"=== [2] Current Slice & Corpus Stats ===\"
    shopt -s nullglob
    worker_files=(${REMOTE_CAMPAIGN_Q}/status/worker-*.json)
    if [[ \${#worker_files[@]} -gt 0 ]]; then
      for wf in \"\${worker_files[@]}\"; do
        cat \"\${wf}\"
      done
    elif [[ -f ${REMOTE_CAMPAIGN_Q}/status/current.json ]]; then
      cat ${REMOTE_CAMPAIGN_Q}/status/current.json
    fi
    shopt -u nullglob
    for croot in /tmp/tinylamb-small-fuzz/corpus /dev/shm/tinylamb-small-fuzz/corpus; do
      if [[ -d \"\${croot}\" ]]; then
        echo \"Corpus files per fuzzer (\${croot}):\"
        for d in \"\${croot}\"/*; do
          [[ -d \"\${d}\" ]] || continue
          echo \"  \$(basename \"\${d}\"): \$(find \"\${d}\" -maxdepth 1 -type f | wc -l) inputs\"
        done
      fi
    done
    echo \"\"
    echo \"=== [3] Latest Fuzzer Log Progress ===\"
    for lf in ${REMOTE_CAMPAIGN_Q}/logs/*.log; do
      [[ -f \"\${lf}\" ]] || continue
      echo \"--- \$(basename \"\${lf}\") (tail) ---\"
      tail -n 4 \"\${lf}\"
    done
    echo \"\"
    echo \"=== [4] Resource Usage (/ , /tmp, /dev/shm, and RAM) ===\"
    df -h / /tmp /dev/shm
    free -h
    echo \"\"
    echo \"=== [5] Findings Summary ===\"
    if [[ -f ${REMOTE_CAMPAIGN_Q}/findings/SUMMARY.md ]]; then
      cat ${REMOTE_CAMPAIGN_Q}/findings/SUMMARY.md
    else
      echo \"No SUMMARY.md yet.\"
    fi
  '"
}

cmd_status() {
  local succeeded=0
  local failed=0
  for host in "${SSH_HOSTS[@]}"; do
    if status_one_host "${host}"; then
      succeeded=$((succeeded + 1))
    else
      echo "[oci_small_fuzz] warning: failed to query status from ${host}" >&2
      failed=$((failed + 1))
    fi
  done
  if (( succeeded == 0 && failed > 0 )); then
    return 1
  fi
}

collect_one_host() (
  local host="$1"
  local mode="${2:-}"
  local host_dir="${LOCAL_FINDINGS_DIR}/${host}"
  echo "[oci_small_fuzz] Merging findings from ${host} into ${host_dir} (add-only) ..."
  # Never clear the local store: stage the remote copy and merge it with
  # fuzz_collector.py, which only adds files (see scripts/oci_fuzz.sh).
  mkdir -p "${host_dir}"
  local tmpdir="${TMPDIR:-/tmp}"
  tmpdir="${tmpdir%/}"
  tmpdir="${tmpdir:-/}"
  local stage_prefix="${tmpdir%/}/tinylamb-small-collect."
  local stage
  stage="$(mktemp -d "${stage_prefix}XXXXXX")"
  # `stage` is a fresh mktemp directory; guard the trap anyway so an empty or
  # unexpected value can never turn this into a dangerous recursive removal.
  trap 'if [[ -n "${stage}" && "${stage}" == "${stage_prefix}"* ]]; then rm -rf -- "${stage}"; fi' EXIT
  if remote_has_rsync "${host}"; then
    rsync -az -e "${RSYNC_RSH}" "${host}:${REMOTE_CAMPAIGN}/findings/" "${stage}/"
  else
    ssh_host "${host}" "tar -C ${REMOTE_CAMPAIGN_Q}/findings -czf - ." \
      | tar -xzf - -C "${stage}"
  fi
  python3 "${LOCAL_ROOT}/scripts/fuzz_collector.py" \
    --merge-small-from "${stage}" --findings-dir "${host_dir}"
  if [[ "${mode}" == "--drain" || "${mode}" == "--clear" ]]; then
    echo "[oci_small_fuzz] Clearing remote findings directory on ${host} (${mode}) ..."
    # Also drop the supervisor's summary artifacts: a stale SUMMARY.md /
    # findings.jsonl would otherwise be re-collected as if findings remained.
    ssh_host "${host}" "rm -rf ${REMOTE_CAMPAIGN_Q}/findings/crashes/* ${REMOTE_CAMPAIGN_Q}/findings/reports/* ${REMOTE_CAMPAIGN_Q}/findings/SUMMARY.md ${REMOTE_CAMPAIGN_Q}/findings/findings.jsonl && mkdir -p ${REMOTE_CAMPAIGN_Q}/findings/crashes ${REMOTE_CAMPAIGN_Q}/findings/reports"
  fi
  if [[ -f "${host_dir}/SUMMARY.md" ]]; then
    echo "--- ${host} SUMMARY.md ---"
    cat "${host_dir}/SUMMARY.md"
  fi
)

cmd_collect() {
  if (( $# > 1 )); then
    echo "[oci_small_fuzz] Error: unexpected extra arguments to collect: $*" >&2
    echo "Usage: $0 collect [--drain|--clear]" >&2
    exit 2
  fi
  local mode="${1:-}"
  case "${mode}" in
    ""|--drain|--clear)
      ;;
    *)
      echo "[oci_small_fuzz] Error: unknown collect mode: ${mode}" >&2
      echo "Usage: $0 collect [--drain|--clear]" >&2
      exit 2
      ;;
  esac
  for host in "${SSH_HOSTS[@]}"; do
    collect_one_host "${host}" "${mode}"
  done
}

cmd_logs() {
  local raw_pattern="${1:-*}"
  if [[ "${raw_pattern}" == */* ]]; then
    echo "[oci_small_fuzz] Error: log pattern must not contain /" >&2
    exit 2
  fi
  local campaign_arg pattern_arg
  printf -v campaign_arg '%q' "${REMOTE_CAMPAIGN}"
  printf -v pattern_arg '%q' "${raw_pattern}"
  local succeeded=0
  local failed=0
  for host in "${SSH_HOSTS[@]}"; do
    echo "=== ${host} logs (${raw_pattern}) ==="
    if ssh_host "${host}" "bash -s -- ${campaign_arg} ${pattern_arg}" <<'REMOTE'
campaign=$1
if [[ $campaign == '~/'* ]]; then
  campaign="$HOME/${campaign:2}"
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
    then
      succeeded=$((succeeded + 1))
    else
      echo "[oci_small_fuzz] warning: failed to fetch logs from ${host}" >&2
      failed=$((failed + 1))
    fi
  done
  if (( succeeded == 0 && failed > 0 )); then
    return 1
  fi
}

cmd_deploy() {
  cmd_build
  cmd_stop
  # Collect in-flight campaign artifacts before the restart wipes status,
  # mirroring oci_fuzz.sh's deploy ordering.
  cmd_collect
  cmd_sync
  cmd_start
  cmd_status
}

case "${1:-status}" in
  deploy)
    cmd_deploy
    ;;
  build)
    cmd_build
    ;;
  sync)
    cmd_sync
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
    echo "Usage: $0 {deploy|build|sync|start|stop|restart|status|collect [--drain|--clear]|logs [pattern]}" >&2
    exit 1
    ;;
esac
