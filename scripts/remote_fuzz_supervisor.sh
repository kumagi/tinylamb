#!/usr/bin/env bash
# Continuous SQL Fuzzer Supervisor for tinylamb (runs on the remote server).
#
# Manages:
#   1. GoogleSQL parser zygote watchdog (/tmp/googlesql_zygote.sock)
#   2. Four parallel endless libFuzzer workers across SQL pattern fuzzers:
#      - worker-1 (oracle):   sql_oracle_fuzzer_libfuzzer
#      - worker-2 (session):  sql_session_fuzzer_libfuzzer (normal + route-flip)
#      - worker-3 (patterns): sql_join_fuzzer_libfuzzer (default + nobc)
#                             + sql_aggregate_fuzzer_libfuzzer (default + legacy)
#      - worker-4 (oracles):  griffin_fuzzer_libfuzzer
#                             + expr_oracle_fuzzer_libfuzzer (with row oracle)
#                             + sql_plan_cache_fuzzer_libfuzzer
#                             + sql_diff_oracle_fuzzer_libfuzzer (TQS / subset /
#                               DQP / Radar)
#                             + sql_fastpath_diff_fuzzer
#                             + googlesql_ast_fuzzer
#                             + postgres_protocol_fuzzer
#                             + postgres_session_fuzzer
#                             + plan_quality_fuzzer_libfuzzer
#   3. One out-of-core campaign worker (worker-5, sql_ooc): scripts/ooc_fuzz.py
#      drives one sql_ooc_fuzz process per session (so a crash or a hang
#      costs one session), buckets the findings by signature under
#      ${CAMPAIGN_DIR}/findings/ooc/findings/<bucket>/ and shrinks one trace
#      per new bucket.  See docs/ooc_fuzzing.md.
#   4. Automatic crash SQL trace extraction & periodic fuzz_collector.py runs.

set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${TINYLAMB_FUZZ_BUILD_DIR:-${REPO_DIR}/build-fuzz}"
CAMPAIGN_DIR="${TINYLAMB_FUZZ_CAMPAIGN_DIR:-${REPO_DIR}/.fuzz_campaign}"
TMP_ROOT="${TINYLAMB_FUZZ_TMP_ROOT:-/tmp/tinylamb-fuzz}"
WORK_ROOT="${TINYLAMB_FUZZ_WORK_ROOT:-${TMP_ROOT}/work}"
TMP_CORPUS_ROOT="${TMP_ROOT}/corpus"
TMP_LOGS_ROOT="${TMP_ROOT}/logs"
ZYGOTE_BACKUP_DIR="${HOME}/.local/share/googlesql-zygote"
SLICE_SECONDS="${TINYLAMB_FUZZ_SLICE_SECONDS:-600}"

# Out-of-core campaign (worker 5).  Its output lives under findings/ so that
# `oci_fuzz.sh collect` pulls it with everything else.
OOC_OUT_DIR="${CAMPAIGN_DIR}/findings/ooc"
OOC_KNOWN_DIR="${TINYLAMB_FUZZ_OOC_KNOWN_DIR:-${REPO_DIR}/query/testdata/ooc_open_findings}"
OOC_JOBS="${TINYLAMB_FUZZ_OOC_JOBS:-2}" # 0 disables the worker
OOC_SLICE_SECONDS="${TINYLAMB_FUZZ_OOC_SLICE_SECONDS:-${SLICE_SECONDS}}"
OOC_SESSION_SECONDS="${TINYLAMB_FUZZ_OOC_SESSION_SECONDS:-20}"
OOC_MAX_TRACES="${TINYLAMB_FUZZ_OOC_MAX_TRACES:-5}"
OOC_MINIMIZE_SECONDS="${TINYLAMB_FUZZ_OOC_MINIMIZE_SECONDS:-300}"
OOC_OP_TIMEOUT="${TINYLAMB_FUZZ_OOC_OP_TIMEOUT:-180}"
MAX_CRASHES_PER_SLICE="${TINYLAMB_FUZZ_MAX_CRASHES_PER_SLICE:-2}"

if [[ ! "${OOC_JOBS}" =~ ^[0-9]+$ ]]; then
  echo "TINYLAMB_FUZZ_OOC_JOBS must be a non-negative integer" >&2
  exit 2
fi
if [[ ! "${SLICE_SECONDS}" =~ ^[1-9][0-9]*$ ]] || (( SLICE_SECONDS < 10 )); then
  echo "TINYLAMB_FUZZ_SLICE_SECONDS must be an integer >= 10 (got '${SLICE_SECONDS}')" >&2
  exit 2
fi
for _var in OOC_SLICE_SECONDS OOC_SESSION_SECONDS OOC_MAX_TRACES OOC_MINIMIZE_SECONDS OOC_OP_TIMEOUT MAX_CRASHES_PER_SLICE; do
  if [[ ! "${!_var}" =~ ^[1-9][0-9]*$ ]]; then
    echo "${_var} must be a positive integer (got '${!_var}')" >&2
    exit 2
  fi
done

mkdir -p \
  "${CAMPAIGN_DIR}/findings/raw/crashes" \
  "${CAMPAIGN_DIR}/corpus" \
  "${CAMPAIGN_DIR}/logs" \
  "${CAMPAIGN_DIR}/status" \
  "${WORK_ROOT}" \
  "${TMP_CORPUS_ROOT}" \
  "${TMP_LOGS_ROOT}" \
  "${ZYGOTE_BACKUP_DIR}"

# Best-effort housekeeping (syncs, log copies, collector runs) must not abort the
# supervisor, but a bare `|| true` hides real setup/IO failures.  Log a warning
# so failures are observable without changing the non-fatal behaviour.
log_warn() {
  echo "[$(date -Is)] WARN: $*" >&2
}

# Restrict recursive cleanup to a directory inside a worker's work tree.
# Resolve path components so a symlink cannot redirect cleanup outside it.
safe_rm_rf() {
  local target="$1"
  local root resolved relative
  if [[ -z "${target}" ]] || ! root="$(realpath -m -- "${WORK_ROOT}")" ||
     ! resolved="$(realpath -m -- "${target}")" ||
     [[ "${root}" == "/" || "${resolved}" != "${root}/"* ]]; then
    log_warn "refusing rm -rf on unsafe path: '${target}'"
    return 0
  fi
  relative="${resolved#"${root}/"}"
  if [[ ! "${relative}" =~ ^worker-[0-9]+/[^/]+(/.*)?$ ]]; then
    log_warn "refusing rm -rf on unsafe path: '${target}'"
    return 0
  fi
  rm -rf -- "${target}"
}

TMPFS_CORPUS_HYDRATED=0

sync_campaign_to_tmpfs() {
  if ! rsync -a "${CAMPAIGN_DIR}/corpus/" "${TMP_CORPUS_ROOT}/" 2>/dev/null; then
    log_warn "sync_campaign_to_tmpfs: rsync corpus to tmpfs failed; aborting startup to protect durable corpus"
    return 1
  fi
  TMPFS_CORPUS_HYDRATED=1
  rsync -a --ignore-existing "${CAMPAIGN_DIR}/logs/" "${TMP_LOGS_ROOT}/" 2>/dev/null ||
    log_warn "sync_campaign_to_tmpfs: rsync logs to tmpfs failed"
}

sync_tmpfs_to_campaign() {
  if [[ "${TMPFS_CORPUS_HYDRATED}" -ne 1 ]]; then
    log_warn "sync_tmpfs_to_campaign: skipping corpus reverse sync because tmpfs hydration did not complete"
  else
    rsync -a --delete "${TMP_CORPUS_ROOT}/" "${CAMPAIGN_DIR}/corpus/" 2>/dev/null ||
      log_warn "sync_tmpfs_to_campaign: rsync corpus to campaign failed"
  fi
  rsync -a "${TMP_LOGS_ROOT}/" "${CAMPAIGN_DIR}/logs/" 2>/dev/null ||
    log_warn "sync_tmpfs_to_campaign: rsync logs to campaign failed"
}

# Publish an append-only worker log without rewriting its full history after
# each slice. If the source was rotated/replaced or the published prefix no
# longer matches, replace the destination from scratch.
publish_worker_log() {
  local source="$1"
  local destination="${CAMPAIGN_DIR}/logs/$(basename "$1")"
  local source_bytes destination_bytes
  source_bytes="$(stat -c%s -- "$source" 2>/dev/null || echo 0)"
  destination_bytes="$(stat -c%s -- "$destination" 2>/dev/null || echo 0)"
  if [[ -f "$destination" ]] && (( destination_bytes <= source_bytes )) &&
     cmp -s -n "$destination_bytes" -- "$source" "$destination"; then
    tail -c "+$((destination_bytes + 1))" -- "$source" >>"$destination"
  else
    cp -f -- "$source" "${CAMPAIGN_DIR}/logs/"
  fi
}

backup_zygote_assets() {
  for f in /tmp/eq_client /tmp/eq_client.c /tmp/execute_query.real; do
    if [[ -f "${f}" ]]; then
      cp -p "${f}" "${ZYGOTE_BACKUP_DIR}/$(basename "${f}")" 2>/dev/null ||
        log_warn "backup_zygote_assets: failed to back up ${f}"
    fi
  done
}

ensure_zygote() {
  backup_zygote_assets
  for f in eq_client eq_client.c execute_query.real; do
    if [[ ! -e "/tmp/${f}" && -e "${ZYGOTE_BACKUP_DIR}/${f}" ]]; then
      cp -p "${ZYGOTE_BACKUP_DIR}/${f}" "/tmp/${f}"
      chmod +x "/tmp/${f}" 2>/dev/null || true
    fi
  done
  if [[ -f /tmp/eq_client && -d "${BUILD_DIR}/_deps/googlesql" ]]; then
    if [[ ! -x "${BUILD_DIR}/_deps/googlesql/execute_query" ]]; then
      cp -p /tmp/eq_client "${BUILD_DIR}/_deps/googlesql/execute_query"
      chmod +x "${BUILD_DIR}/_deps/googlesql/execute_query"
    fi
  fi
  if [[ -x /tmp/execute_query.real ]]; then
    local started_any=0
    for sock_suffix in "" "_1" "_2" "_3" "_4" "_5"; do
      local sock_path="/tmp/googlesql_zygote${sock_suffix}.sock"
      local sock_arg_pattern="--zygote_sock=/tmp/googlesql_zygote${sock_suffix}\.sock([[:space:]]|$)"
      local healthy=0
      if pgrep -f "${sock_arg_pattern}" >/dev/null 2>&1 && [[ -S "${sock_path}" ]]; then
        if python3 -c 'import socket, sys; s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); s.settimeout(2.0); s.connect(sys.argv[1]); s.close()' "${sock_path}" 2>/dev/null; then
          healthy=1
        fi
      fi
      if [[ "${healthy}" -eq 0 ]]; then
        pkill -TERM -f "${sock_arg_pattern}" 2>/dev/null || true
        rm -f "${sock_path}"
        GOOGLESQL_ZYGOTE_SOCK="${sock_path}" \
          nohup /tmp/execute_query.real --mode=parse --zygote_sock="${sock_path}" - \
          >>/tmp/zygote.log 2>&1 &
        started_any=1
      fi
    done
    if [[ "${started_any}" -eq 1 ]]; then
      sleep 0.5
    fi
  fi
}

cleanup_db_artifacts() {
  local dir="$1"
  if [[ -d "${dir}" ]]; then
    find "${dir}" -maxdepth 1 \( \
      -name "*.db" -o -name "*.db.tmp" -o -name "*.log" -o -name "*.log.*" \
      -o -name "*.master.db" -o -name "*.last_checkpoint*" \
      -o -name "*.ckpt*" -o -name "*.wal" -o -name "core*" \
    \) -delete 2>/dev/null ||
      log_warn "cleanup_db_artifacts: failed to delete artifacts in ${dir}"
  fi
}

harvest_worker_artifacts() {
  local work_dir="$1"
  local label="$2"
  local bin_path="$3"
  shift 3
  local extra_env=("$@")

  # 1. Move any .test / .report.txt written in work_dir
  shopt -s nullglob
  for f in "${work_dir}"/*-repro-*.test "${work_dir}"/*-repro-*.report.txt; do
    mv -f "${f}" "${CAMPAIGN_DIR}/findings/raw/" 2>/dev/null ||
      log_warn "harvest_worker_artifacts: failed to move ${f} to findings"
  done

  # 2. Process any libFuzzer crash-*, timeout-*, oom-* files
  local crash_dest="${CAMPAIGN_DIR}/findings/raw/crashes/${label}"
  for art in "${work_dir}"/crash-* "${work_dir}"/timeout-* "${work_dir}"/oom-*; do
    [[ -f "${art}" ]] || continue
    mkdir -p "${crash_dest}"
    local base
    base="$(basename "${art}")"
    local target="${crash_dest}/${base}"

    # Replay once in isolation with TINYLAMB_FUZZ_TRACE_SQL=1 to extract exact
    # SQL statements and filter out transient CPU/zygote contention timeouts.
    if [[ -x "${bin_path}" ]]; then
      local replay_dir="${work_dir}/replay_tmp"
      safe_rm_rf "${replay_dir}"
      mkdir -p "${replay_dir}"
      # Replay against the same worker-specific zygote the artifact was
      # generated with; the base socket runs a different process with no
      # shared macro catalog / parse cache.
      local replay_worker_id
      replay_worker_id="$(basename "$(dirname "${work_dir}")")"
      replay_worker_id="${replay_worker_id#worker-}"
      local replay_rc=0
      (
        cd "${replay_dir}"
        env "${extra_env[@]}" \
          TINYLAMB_GOOGLESQL_ZYGOTE_SOCK="/tmp/googlesql_zygote_${replay_worker_id}.sock" \
          TINYLAMB_FUZZ_DB_DIR="${replay_dir}" \
          TINYLAMB_FUZZ_TRACE_SQL=1 \
          TINYLAMB_FUZZ_VERBOSE=1 \
          timeout 65s "${bin_path}" -timeout=45 -rss_limit_mb=4096 "${art}" \
          >"${replay_dir}/crash.log.tmp" 2>&1
      ) || replay_rc=$?

      local found_repro=0
      for tf in "${replay_dir}"/*-repro-*.test "${replay_dir}"/*-repro-*.report.txt; do
        if [[ -e "${tf}" ]]; then
          found_repro=1
          mv -f "${tf}" "${CAMPAIGN_DIR}/findings/raw/" 2>/dev/null ||
            log_warn "harvest_worker_artifacts: failed to move ${tf} to findings"
        fi
      done

      if [[ "${base}" == timeout-* && "${replay_rc}" -eq 0 && "${found_repro}" -eq 0 ]] && \
         ! grep -qE "ERROR: libFuzzer:|Sanitizer|runtime error:|Assertion \`|Check failed|FATAL|\[fuzz-sigtrap\]" "${replay_dir}/crash.log.tmp" 2>/dev/null; then
        # Transient timeout under multi-worker load that finished cleanly on isolated replay.
        rm -f "${art}"
        safe_rm_rf "${replay_dir}"
        continue
      fi

      mv -f "${art}" "${target}" 2>/dev/null ||
        log_warn "harvest_worker_artifacts: failed to move ${art} to ${target}"
      mv -f "${replay_dir}/crash.log.tmp" "${target}.crash.log" 2>/dev/null ||
        log_warn "harvest_worker_artifacts: failed to move crash log to ${target}.crash.log"
      safe_rm_rf "${replay_dir}"
    else
      mv -f "${art}" "${target}" 2>/dev/null ||
        log_warn "harvest_worker_artifacts: failed to move ${art} to ${target}"
    fi
  done
  shopt -u nullglob
}

# Fast shutdown harvest: move any in-flight crash/timeout/oom/repro artifacts
# out of tmpfs into durable findings without running slow isolated replays.
harvest_all_inflight_artifacts() {
  shopt -s nullglob
  for wdir in "${WORK_ROOT}"/worker-*/*; do
    [[ -d "${wdir}" ]] || continue
    local label
    label="$(basename "${wdir}")"
    if [[ "${label}" == "ooc" ]]; then
      continue
    fi
    harvest_worker_artifacts "${wdir}" "${label}" ""
  done
  shopt -u nullglob
}

run_one_slice() {
  local worker_id="$1"
  local label="$2"
  local bin_name="$3"
  local slice_sec="$4"
  shift 4
  local extra_env=("$@")

  local bin_path="${BUILD_DIR}/${bin_name}"
  local work_dir="${WORK_ROOT}/worker-${worker_id}/${label}"
  local corpus_dir="${TMP_CORPUS_ROOT}/${label}"
  local log_file="${TMP_LOGS_ROOT}/worker-${worker_id}-${label}.log"
  local status_file="${CAMPAIGN_DIR}/status/worker-${worker_id}.json"

  mkdir -p "${work_dir}" "${corpus_dir}" "${CAMPAIGN_DIR}/corpus/${label}"
  cleanup_db_artifacts "${work_dir}"
  ensure_zygote

  if [[ ! -x "${bin_path}" ]]; then
    echo "[$(date -Is)] [worker-${worker_id}] binary missing: ${bin_path}" >>"${log_file}"
    sleep 5
    return
  fi

  local started_at
  started_at="$(date -Is)"
  cat >"${status_file}.tmp.$$" <<EOF
{
  "worker_id": ${worker_id},
  "label": "${label}",
  "binary": "${bin_name}",
  "state": "running",
  "slice_seconds": ${slice_sec},
  "started_at": "${started_at}",
  "pid": $$
}
EOF
  mv "${status_file}.tmp.$$" "${status_file}"

  echo "=== [$(date -Is)] worker-${worker_id} starting ${label} (${bin_name}) for ${slice_sec}s ===" >>"${log_file}"

  local start_epoch
  start_epoch="$(date +%s)"
  local deadline=$((start_epoch + slice_sec))
  local slice_crashes=0
  local max_crashes_per_slice="${MAX_CRASHES_PER_SLICE}"

  while true; do
    local now_epoch
    now_epoch="$(date +%s)"
    local remaining=$((deadline - now_epoch))
    if [[ "${remaining}" -le 5 ]]; then
      break
    fi

    # All SQL/expression pattern fuzzers (sql_oracle, sql_session, sql_join,
    # sql_aggregate, griffin, expr_oracle, sql_plancache, sql_diff_oracle) hash
    # (data, size) into
    # a 32-bit std::mt19937 seed. Re-loading hundreds of prior corpus files at
    # startup wastes the slice in libFuzzer's INITED phase re-running old passing
    # seeds. Use a clean ephemeral corpus directory per invocation seeded with a
    # fresh 16-byte random file so 100% of executions from second 0 test new seeds.
    local active_corpus_dir="${work_dir}/ephemeral_corpus"
    safe_rm_rf "${active_corpus_dir}"
    mkdir -p "${active_corpus_dir}"

    local seed_in_dir="${work_dir}/seed_in"
    safe_rm_rf "${seed_in_dir}"
    mkdir -p "${seed_in_dir}"
    head -c 16 /dev/urandom >"${seed_in_dir}/seed" 2>/dev/null ||
      log_warn "run_one_slice: failed to generate fuzzer seed"

    local rng_seed=$(( ((RANDOM << 15) ^ RANDOM ^ now_epoch) & 0xffffffff ))
    local run_started
    run_started="$(date +%s)"
    local hard_timeout=$((remaining + 45))
    local rc=0
    (
      cd "${work_dir}"
      env "${extra_env[@]}" \
        UBSAN_OPTIONS="halt_on_error=1:print_stacktrace=1" \
        TINYLAMB_GOOGLESQL_ZYGOTE_SOCK="/tmp/googlesql_zygote_${worker_id}.sock" \
        TINYLAMB_FUZZ_DB_DIR="${work_dir}" \
        TINYLAMB_WRITE_INTENT_WAIT_MS=1 \
        TINYLAMB_PARSE_CACHE_SIZE=65536 \
        TINYLAMB_NEGATIVE_CACHE_TTL_SEC=3600 \
        TINYLAMB_FUZZ_CONTINUE=1 \
        TINYLAMB_FUZZ_FINDINGS_DIR="${work_dir}" \
        timeout "${hard_timeout}s" "${bin_path}" \
        "${active_corpus_dir}" "${seed_in_dir}" \
        -seed="${rng_seed}" \
        -max_total_time="${remaining}" \
        -timeout=45 \
        -rss_limit_mb=4096 \
        -print_final_stats=1 \
        >>"${log_file}" 2>&1 &
      fuzzer_pid=$!
      echo "${fuzzer_pid}" > "${work_dir}/fuzzer.pid"
      # The status file is written before the child starts; update its pid
      # to the real fuzzer process so `oci_fuzz.sh status` is accurate.
      python3 - "${status_file}" "${fuzzer_pid}" <<'PYEOF'
import json, os, sys, tempfile
tmp = None
path = sys.argv[1] if len(sys.argv) > 1 else "<unknown>"
try:
    path, pid = sys.argv[1], sys.argv[2]
    with open(path) as f:
        data = json.load(f)
    data['pid'] = int(pid)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix='.status-')
    with os.fdopen(fd, 'w') as f:
        json.dump(data, f)
    os.chmod(tmp, os.stat(path).st_mode & 0o777)
    os.replace(tmp, path)
    tmp = None
except Exception as error:
    print(f"could not update worker status PID in {path}: {error}",
          file=sys.stderr)
    sys.exit(1)
finally:
    if tmp is not None:
        try:
            os.unlink(tmp)
        except OSError:
            pass
PYEOF
      wait "${fuzzer_pid}"
    ) || rc=$?
    local run_elapsed=$(( $(date +%s) - run_started ))
    echo "=== [$(date -Is)] worker-${worker_id} run ${label} exited rc=${rc} (${run_elapsed}s) ===" >>"${log_file}"

    harvest_worker_artifacts "${work_dir}" "${label}" "${bin_path}" "${extra_env[@]}"
    cleanup_db_artifacts "${work_dir}"
    safe_rm_rf "${active_corpus_dir}"
    publish_worker_log "${log_file}" 2>/dev/null ||
      log_warn "run_one_slice: failed to copy log to campaign"
    python3 "${REPO_DIR}/scripts/fuzz_collector.py" --campaign-dir "${CAMPAIGN_DIR}" >/dev/null 2>&1 ||
      log_warn "run_one_slice: fuzz_collector.py failed"
    # Timeout exits with 124; libFuzzer crash/abort exits with non-zero (typically 77).
    if [[ "${rc}" -ne 0 && "${rc}" -ne 124 ]]; then
      slice_crashes=$((slice_crashes + 1))
      if [[ "${slice_crashes}" -ge "${max_crashes_per_slice}" ]]; then
        echo "=== [$(date -Is)] worker-${worker_id} ${label} hit ${slice_crashes} crashes in slice; rotating to next fuzzer ===" >>"${log_file}"
        break
      fi
    fi
    sleep 1
  done

  # Rotate log file if > 20MB
  if [[ -f "${log_file}" ]] && [[ "$(stat -c%s "${log_file}" 2>/dev/null || echo 0)" -gt 20971520 ]]; then
    mv -f "${log_file}" "${log_file}.prev"
  fi
}

worker_1_loop() {
  while true; do
    run_one_slice 1 "sql_oracle" "sql_oracle_fuzzer_libfuzzer" "$((SLICE_SECONDS * 6))"
    sleep 1
  done
}

worker_2_loop() {
  while true; do
    run_one_slice 2 "sql_session" "sql_session_fuzzer_libfuzzer" "${SLICE_SECONDS}"
    run_one_slice 2 "sql_session_flip" "sql_session_fuzzer_libfuzzer" "${SLICE_SECONDS}" "TINYLAMB_SESSION_ROUTE_FLIP=1"
    sleep 1
  done
}

worker_3_loop() {
  while true; do
    run_one_slice 3 "sql_join" "sql_join_fuzzer_libfuzzer" "${SLICE_SECONDS}"
    run_one_slice 3 "sql_aggregate" "sql_aggregate_fuzzer_libfuzzer" "${SLICE_SECONDS}"
    run_one_slice 3 "sql_aggregate_legacy" "sql_aggregate_fuzzer_libfuzzer" "$((SLICE_SECONDS / 2))" "TINYLAMB_EXEC_ENGINE=legacy"
    run_one_slice 3 "sql_join_nobc" "sql_join_fuzzer_libfuzzer" "$((SLICE_SECONDS / 2))" "TINYLAMB_DISABLE_BYTECODE=1"
    sleep 1
  done
}

worker_4_loop() {
  while true; do
    run_one_slice 4 "griffin" "griffin_fuzzer_libfuzzer" "${SLICE_SECONDS}"
    run_one_slice 4 "expr_oracle" "expr_oracle_fuzzer_libfuzzer" "${SLICE_SECONDS}" "TINYLAMB_EXPR_ROW_ORACLE=1"
    run_one_slice 4 "sql_plancache" "sql_plan_cache_fuzzer_libfuzzer" "$((SLICE_SECONDS / 2))"
    run_one_slice 4 "sql_diff_oracle" "sql_diff_oracle_fuzzer_libfuzzer" "${SLICE_SECONDS}"
    run_one_slice 4 "sql_fastpath_diff" "sql_fastpath_diff_fuzzer" "${SLICE_SECONDS}"
    run_one_slice 4 "googlesql_ast" "googlesql_ast_fuzzer" "$((SLICE_SECONDS / 2))"
    run_one_slice 4 "postgres_protocol" "postgres_protocol_fuzzer" "$((SLICE_SECONDS / 2))"
    run_one_slice 4 "postgres_session" "postgres_session_fuzzer" "$((SLICE_SECONDS / 2))"
    run_one_slice 4 "plan_quality" "plan_quality_fuzzer_libfuzzer" "$((SLICE_SECONDS / 2))"
    sleep 1
  done
}

# One slice of the out-of-core campaign: OOC_SLICE_SECONDS of fresh seeds,
# then one minimization per bucket that is new and not shrunk yet.  The
# campaign directory accumulates across slices (--resume) until it is cleared
# (`oci_fuzz.sh collect --drain`, `oci_fuzz.sh deploy`).
run_ooc_slice() {
  local worker_id=5
  local label="sql_ooc"
  local bin_path="${BUILD_DIR}/sql_ooc_fuzz"
  local work_dir="${WORK_ROOT}/worker-${worker_id}/ooc"
  local log_file="${TMP_LOGS_ROOT}/worker-${worker_id}-${label}.log"
  local status_file="${CAMPAIGN_DIR}/status/worker-${worker_id}.json"

  # Sessions killed with the previous slice leave their databases behind.
  safe_rm_rf "${work_dir}"
  mkdir -p "${work_dir}/tmp" "${OOC_OUT_DIR}"
  ensure_zygote

  if [[ ! -x "${bin_path}" ]]; then
    echo "[$(date -Is)] [worker-${worker_id}] binary missing: ${bin_path}" >>"${log_file}"
    sleep 60
    return
  fi

  local known_args=()
  if [[ -d "${OOC_KNOWN_DIR}" ]]; then
    known_args=(--known "${OOC_KNOWN_DIR}")
  fi

  cat >"${status_file}.tmp.$$" <<EOF
{
  "worker_id": ${worker_id},
  "label": "${label}",
  "binary": "sql_ooc_fuzz",
  "state": "running",
  "slice_seconds": ${OOC_SLICE_SECONDS},
  "jobs": ${OOC_JOBS},
  "campaign": "${OOC_OUT_DIR}",
  "started_at": "$(date -Is)",
  "pid": $$
}
EOF
  mv "${status_file}.tmp.$$" "${status_file}"

  echo "=== [$(date -Is)] worker-${worker_id} starting ${label} (sql_ooc_fuzz x${OOC_JOBS}) for ${OOC_SLICE_SECONDS}s ===" >>"${log_file}"

  # Seeds never repeat across slices: nanosecond time plus the worker pid
  # keeps a fast supervisor restart from re-minting the same seed.
  local start_seed=$(( $(date +%s%N) / 1000 + $$ ))
  local minutes
  minutes="$(awk -v s="${OOC_SLICE_SECONDS}" 'BEGIN { printf "%.2f", s / 60 }')"
  # Generation is bounded by --minutes and each minimization by
  # --minimize-seconds; the hard cap only catches a driver that stopped moving.
  local hard_timeout=$((OOC_SLICE_SECONDS + 4 * 3600))
  local rc=0
  # --foreground keeps the driver in this worker's process group, so stopping
  # the supervisor reaches it (and it takes its sessions down with it).
  TMPDIR="${work_dir}/tmp" PYTHONUNBUFFERED=1 \
    timeout --foreground -k 60s "${hard_timeout}s" \
    python3 "${REPO_DIR}/scripts/ooc_fuzz.py" run \
    --bin "${bin_path}" \
    --out "${OOC_OUT_DIR}" \
    --work "${work_dir}/sessions" \
    --resume \
    --start "${start_seed}" \
    --minutes "${minutes}" \
    --seconds "${OOC_SESSION_SECONDS}" \
    --jobs "${OOC_JOBS}" \
    --rss-limit-mb "${OOC_RSS_LIMIT_MB:-768}" \
    --op-timeout "${OOC_OP_TIMEOUT}" \
    --max-traces "${OOC_MAX_TRACES}" \
    --minimize \
    --minimize-seconds "${OOC_MINIMIZE_SECONDS}" \
    ${known_args[@]+"${known_args[@]}"} \
    --env "TINYLAMB_GOOGLESQL_ZYGOTE_SOCK=/tmp/googlesql_zygote_${worker_id}.sock" \
    >>"${log_file}" 2>&1 || rc=$?
  # 0: nothing new, 1: new buckets, 130: interrupted.
  echo "=== [$(date -Is)] worker-${worker_id} run ${label} exited rc=${rc} ===" >>"${log_file}"

  safe_rm_rf "${work_dir}"
  publish_worker_log "${log_file}" 2>/dev/null ||
    log_warn "run_ooc_slice: failed to copy log to campaign"
  python3 "${REPO_DIR}/scripts/fuzz_collector.py" --campaign-dir "${CAMPAIGN_DIR}" >/dev/null 2>&1 ||
    log_warn "run_ooc_slice: fuzz_collector.py failed"

  if [[ -f "${log_file}" ]] && [[ "$(stat -c%s "${log_file}" 2>/dev/null || echo 0)" -gt 20971520 ]]; then
    mv -f "${log_file}" "${log_file}.prev"
  fi
}

worker_5_loop() {
  while true; do
    run_ooc_slice
    sleep 1
  done
}

collector_watchdog_loop() {
  while true; do
    ensure_zygote
    # Harvest any newly written findings from active working dirs without moving in-flight files
    for wdir in "${WORK_ROOT}"/worker-*/*; do
      [[ -d "${wdir}" ]] || continue
      shopt -s nullglob
      for tf in "${wdir}"/*-repro-*.test "${wdir}"/*-repro-*.report.txt; do
        cp -n "${tf}" "${CAMPAIGN_DIR}/findings/raw/" 2>/dev/null ||
          log_warn "collector_watchdog_loop: failed to copy ${tf} to findings"
      done
      shopt -u nullglob
    done
    sync_tmpfs_to_campaign
    python3 "${REPO_DIR}/scripts/fuzz_collector.py" --campaign-dir "${CAMPAIGN_DIR}" >/dev/null 2>&1 ||
      log_warn "collector_watchdog_loop: fuzz_collector.py failed"
    sleep 30
  done
}

if [[ "${1:-}" == "--worker" ]]; then
  case "${2:-}" in
    1) worker_1_loop ;;
    2) worker_2_loop ;;
    3) worker_3_loop ;;
    4) worker_4_loop ;;
    5) worker_5_loop ;;
    *) echo "Unknown worker: ${2:-}" >&2; exit 1 ;;
  esac
  exit 0
fi

declare -A WORKER_PIDS=()
WORKER_IDS=(1 2 3 4)
if [[ "${OOC_JOBS}" -gt 0 ]]; then
  WORKER_IDS+=(5)
fi
WATCHDOG_PID=""
SUPERVISOR_STOPPING=0
RESPAWN_BACKOFF_SECONDS="${RESPAWN_BACKOFF_SECONDS:-5}"

cleanup_supervisor() {
  SUPERVISOR_STOPPING=1
  echo "[$(date -Is)] Stopping supervisor and child workers..."
  for pid in "${WORKER_PIDS[@]}"; do
    kill -TERM -"${pid}" 2>/dev/null ||
      log_warn "cleanup_supervisor: failed to signal pid ${pid}"
  done
  # The collector watchdog is a direct child in the supervisor's process
  # group, not a setsid worker; signal it as a PID, never as a process group.
  if [[ -n "${WATCHDOG_PID}" ]]; then
    kill -TERM "${WATCHDOG_PID}" 2>/dev/null || true
  fi
  for pid in "${WORKER_PIDS[@]}"; do
    kill -TERM "${pid}" 2>/dev/null || true
  done
  pkill -P $$ 2>/dev/null || true
  wait 2>/dev/null || log_warn "cleanup_supervisor: wait failed"
  harvest_all_inflight_artifacts
  sync_tmpfs_to_campaign
  python3 "${REPO_DIR}/scripts/fuzz_collector.py" --campaign-dir "${CAMPAIGN_DIR}" >/dev/null 2>&1 ||
    log_warn "cleanup_supervisor: fuzz_collector.py failed"
  if [[ -f "${CAMPAIGN_DIR}/supervisor.pid" ]] &&
     [[ "$(cat -- "${CAMPAIGN_DIR}/supervisor.pid" 2>/dev/null || true)" == "$$" ]]; then
    rm -f -- "${CAMPAIGN_DIR}/supervisor.pid"
  fi
  exit 0
}

trap cleanup_supervisor SIGINT SIGTERM

echo $$ >"${CAMPAIGN_DIR}/supervisor.pid"
echo "[$(date -Is)] Supervisor started (PID=$$, BUILD_DIR=${BUILD_DIR}, CAMPAIGN_DIR=${CAMPAIGN_DIR}, TMP_ROOT=${TMP_ROOT})"

sync_campaign_to_tmpfs
ensure_zygote
python3 "${REPO_DIR}/scripts/fuzz_collector.py" --campaign-dir "${CAMPAIGN_DIR}" ||
  log_warn "initial fuzz_collector.py refresh failed"

SCRIPT_PATH="${REPO_DIR}/scripts/remote_fuzz_supervisor.sh"
spawn_worker() {
  local wid="$1"
  setsid "${SCRIPT_PATH}" --worker "${wid}" &
  WORKER_PIDS["${wid}"]=$!
}

for wid in "${WORKER_IDS[@]}"; do
  spawn_worker "${wid}"
done

collector_watchdog_loop &
WATCHDOG_PID=$!

while [[ "${SUPERVISOR_STOPPING}" -eq 0 ]]; do
  wait -n 2>/dev/null || true
  [[ "${SUPERVISOR_STOPPING}" -eq 0 ]] || break
  respawned=0
  for wid in "${WORKER_IDS[@]}"; do
    pid="${WORKER_PIDS[${wid}]:-}"
    if [[ -n "${pid}" ]] && ! kill -0 "${pid}" 2>/dev/null; then
      rc=0
      wait "${pid}" 2>/dev/null || rc=$?
      log_warn "worker ${wid} (PID ${pid}) exited with status ${rc}; clearing stale status and respawning after ${RESPAWN_BACKOFF_SECONDS}s"
      rm -f -- "${CAMPAIGN_DIR}/status/worker-${wid}.json" 2>/dev/null || true
      respawned=1
      WORKER_PIDS["${wid}"]=""
    fi
  done
  if [[ -n "${WATCHDOG_PID}" ]] && ! kill -0 "${WATCHDOG_PID}" 2>/dev/null; then
    rc=0
    wait "${WATCHDOG_PID}" 2>/dev/null || rc=$?
    log_warn "collector_watchdog_loop (PID ${WATCHDOG_PID}) exited with status ${rc}; respawning"
    collector_watchdog_loop &
    WATCHDOG_PID=$!
  fi
  if [[ "${respawned}" -eq 1 ]]; then
    sleep "${RESPAWN_BACKOFF_SECONDS}"
    [[ "${SUPERVISOR_STOPPING}" -eq 0 ]] || break
    for wid in "${WORKER_IDS[@]}"; do
      if [[ -z "${WORKER_PIDS[${wid}]:-}" ]]; then
        spawn_worker "${wid}"
      fi
    done
  fi
done
