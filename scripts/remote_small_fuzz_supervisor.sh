#!/usr/bin/env bash
# Continuous Lightweight C++ In-Process Fuzzer Supervisor for `oci-small`
# (VM.Standard.E2.1.Micro: x86_64 AMD EPYC 7551, 2 vCPUs, 1 GB RAM).
#
# Design constraints for oci-small:
#   1. Runs at lowest CPU & I/O priority (`nice -n 19`, `ionice -c 3`) so SSH
#      and system tasks are never delayed.
#   2. Multi-worker parallel execution (defaults to `nproc` = 2 workers, one per
#      vCPU) with `-rss_limit_mb=192` per worker so both vCPUs are 100% utilized
#      while keeping ~500 MiB RAM available.
#   3. Pure in-process C++ fuzzers (no `execute_query` child processes, no disk
#      database churn): focuses heavily on Memcomparable Format, Composite Keys,
#      SortKeyOrder, Row Codecs, PAX Codecs, LSM MemTable/SortedRun, and
#      AST/Bytecode/JIT Expression equivalence.

set -euo pipefail

export UBSAN_OPTIONS="halt_on_error=1:print_stacktrace=1"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${TINYLAMB_SMALL_FUZZ_BIN_DIR:-${ROOT_DIR}/bin}"
CAMPAIGN_DIR="${TINYLAMB_SMALL_FUZZ_CAMPAIGN_DIR:-${ROOT_DIR}/campaign}"
# This directory is the target of the recursive deletes in
# sync_tmpfs_to_campaign(); refuse obviously dangerous overrides up front.
if [[ -z "${CAMPAIGN_DIR}" || "${CAMPAIGN_DIR}" == "/" ]]; then
  echo "[supervisor] error: unsafe CAMPAIGN_DIR='${CAMPAIGN_DIR}'" >&2
  exit 1
fi
NUM_WORKERS="${TINYLAMB_SMALL_FUZZ_WORKERS:-$(nproc 2>/dev/null || echo 2)}"
if [[ ! "${NUM_WORKERS}" =~ ^[1-9][0-9]*$ ]] || (( NUM_WORKERS > 64 )); then
  echo "[supervisor] error: TINYLAMB_SMALL_FUZZ_WORKERS must be an integer in 1..64 (got '${NUM_WORKERS}')" >&2
  exit 2
fi
# One constant for the live worker, the replay/backup path and the status
# report, so a systemd Restart cannot silently drop the low-memory constraint.
RSS_LIMIT_MB="${TINYLAMB_SMALL_FUZZ_RSS_MB:-192}"
if [[ ! "${RSS_LIMIT_MB}" =~ ^[1-9][0-9]*$ ]] || (( RSS_LIMIT_MB < 32 || RSS_LIMIT_MB > 65536 )); then
  echo "[supervisor] error: TINYLAMB_SMALL_FUZZ_RSS_MB must be an integer in 32..65536 (got '${RSS_LIMIT_MB}')" >&2
  exit 2
fi
if [[ -n "${TINYLAMB_SMALL_FUZZ_TMP_ROOT:-}" ]]; then
  TMP_ROOT="${TINYLAMB_SMALL_FUZZ_TMP_ROOT}"
elif [[ "$(df -T /tmp 2>/dev/null | awk 'NR==2 {print $2}')" == "tmpfs" ]]; then
  TMP_ROOT="/tmp/tinylamb-small-fuzz"
elif [[ -d /dev/shm && -w /dev/shm ]]; then
  TMP_ROOT="/dev/shm/tinylamb-small-fuzz"
else
  TMP_ROOT="/tmp/tinylamb-small-fuzz"
fi
WORK_DIR="${TMP_ROOT}/work"
TMP_CORPUS="${TMP_ROOT}/corpus"

# Lower our own scheduling priority immediately. Failure is best-effort but
# must be visible: silently ignoring it can leave a runaway fuzzer at nice 0.
renice -n 19 -p $$ >/dev/null 2>&1 || echo "[supervisor] warning: renice -n 19 failed" >&2
ionice -c 3 -p $$ >/dev/null 2>&1 || echo "[supervisor] warning: ionice -c 3 failed" >&2

if ! mkdir -p \
  "${CAMPAIGN_DIR}/findings/crashes" \
  "${CAMPAIGN_DIR}/findings/reports" \
  "${CAMPAIGN_DIR}/corpus" \
  "${CAMPAIGN_DIR}/logs" \
  "${CAMPAIGN_DIR}/status" \
  "${WORK_DIR}" \
  "${TMP_CORPUS}"; then
  echo "[supervisor] error: cannot initialize campaign/work directories" >&2
  exit 1
fi

# Target rotation: (target_name:slice_seconds)
# Target index is derived from wall-clock epoch (epoch / SLICE_SECONDS) plus
# the worker stride offset modulo rotation_len, so execution-time drift cannot
# collapse workers into the same phase or corpus directory.
SLICE_SECONDS=180
ROTATION=(
  "row_codec_fuzzer:180"
  "value_fuzzer:180"
  "date_interval_fuzzer:180"
  "encode_agree_fuzzer:180"
  "memcmp_fuzzer:180"
  "schema_fuzzer:180"
  "lsm_merge_fuzzer:180"
  "memtable_model_fuzzer:180"
  "nullmap_varchar_fuzzer:180"
  "region_scheme_fuzzer:180"
  "expression_fuzzer:180"
  "cast_fuzzer:180"
  "function_fuzzer:180"
  "pax_mutate_fuzzer:180"
  "data_chunk_fuzzer:180"
  "chunk_footer_fuzzer:180"
  "footer_sections_fuzzer:180"
  "logger_fuzzer:180"
  "tlcs_compression_fuzzer:180"
  "zone_map_scan_filter_fuzzer:180"
  "ooc_spill_memory_fuzzer:180"
  "json_proto_fuzzer:180"
  "collation_sort_codec_fuzzer:180"
  "lsm_index_fuzzer:180"
  "recovery_checkpoint_fuzzer:180"
  "mvcc_fuzzer:180"
  "tlcs_file_fuzzer:180"
  "ooc_codec_runtime_filter_fuzzer:180"
  "ooc_pipeline_sinks_fuzzer:180"
  "window_eval_fuzzer:180"
  "table_fuzzer:180"
  "plan_quality_fuzzer_libfuzzer:180"
)

sync_corpus_to_tmpfs() {
  # This is a startup/setup step, not cleanup. Swallowing a failure here would
  # leave an empty tmpfs corpus which the later `rsync --delete` would then
  # propagate back to the durable corpus, losing all accumulated inputs.
  if command -v rsync >/dev/null 2>&1; then
    if ! rsync -a "${CAMPAIGN_DIR}/corpus/" "${TMP_CORPUS}/" 2>/dev/null; then
      echo "[supervisor] error: rsync of persistent corpus to tmpfs failed" >&2
      return 1
    fi
  else
    if ! cp -a "${CAMPAIGN_DIR}/corpus/." "${TMP_CORPUS}/" 2>/dev/null; then
      echo "[supervisor] error: copy of persistent corpus to tmpfs failed" >&2
      return 1
    fi
  fi
}

sync_tmpfs_to_campaign() {
  (
    # Every completed worker pass must reach durable storage. Serialize syncs
    # rather than dropping one when another worker is already copying.
    flock -x 9 || exit 1
    if command -v rsync >/dev/null 2>&1; then
      if ! rsync -a --delete "${TMP_CORPUS}/" "${CAMPAIGN_DIR}/corpus/" 2>/dev/null; then
        echo "[supervisor] warning: rsync of tmpfs corpus failed; keeping persistent corpus" >&2
      fi
    else
      # Stage the copy BEFORE deleting the persistent corpus: the old code
      # removed first and ignored a cp failure, so an empty/unmounted tmpfs
      # silently destroyed the only durable corpus.
      local staging="${CAMPAIGN_DIR}/corpus.tmp.$$"
      # CAMPAIGN_DIR was validated at startup; `--` also prevents a leading
      # dash in the path from being read as an rm option.
      rm -rf -- "${staging}"
      if mkdir -p "${staging}" &&
         cp -a "${TMP_CORPUS}/." "${staging}/" 2>/dev/null; then
        rm -rf -- "${CAMPAIGN_DIR}/corpus"
        mv "${staging}" "${CAMPAIGN_DIR}/corpus"
      else
        echo "[supervisor] warning: copying tmpfs corpus failed; keeping persistent corpus" >&2
        rm -rf -- "${staging}"
      fi
    fi
  ) 9>"${TMP_ROOT}/sync.lock"
}

update_summary() {
  local summary="${CAMPAIGN_DIR}/findings/SUMMARY.md"
  local tmp_summary="${summary}.tmp.$$"
  if ! (
    exec 9>"${TMP_ROOT}/summary.lock"
    flock -x 9 || exit 0
    local now
    now="$(date -u '+%Y-%m-%d %H:%M:%S UTC')"
    local count=0
    shopt -s nullglob
    local reports=("${CAMPAIGN_DIR}/findings/reports/"*.report.txt)
    count="${#reports[@]}"

    {
      echo "# Tinylamb oci-small Lightweight C++ Fuzzing — Findings Summary"
      echo ""
      echo "- **Updated**: ${now}"
      echo "- **Workers**: ${NUM_WORKERS}"
      echo "- **Total Crash / Mismatch Artifacts**: ${count}"
      echo ""
      if [[ "${count}" -eq 0 ]]; then
        echo "> No crashes or oracle mismatches discovered yet. Fuzzers are running cleanly (${NUM_WORKERS} workers at nice=19)."
      else
        echo "## Discovered Artifacts"
        echo ""
        for rep in "${reports[@]}"; do
          local base
          base="$(basename "${rep}" .report.txt)"
          echo "### \`${base}\`"
          echo '```text'
          tail -n 35 "${rep}"
          echo '```'
          echo ""
        done
      fi
    } > "${tmp_summary}"
    mv "${tmp_summary}" "${summary}"
  ); then
    rm -f -- "${tmp_summary}" 2>/dev/null || true
    echo "[supervisor] warning: update_summary failed (continuing)" >&2
  fi
  return 0
}

harvest_artifacts() {
  local target="$1"
  local run_dir="$2"
  local bin_path="${BIN_DIR}/${target}"
  shopt -s nullglob
  for art in "${run_dir}"/crash-* "${run_dir}"/timeout-* "${run_dir}"/oom-*; do
    [[ -f "${art}" ]] || continue
    local art_name
    art_name="$(basename "${art}")"
    local dest_name="${target}-${art_name}"
    local dest_art="${CAMPAIGN_DIR}/findings/crashes/${dest_name}"
    local dest_rep="${CAMPAIGN_DIR}/findings/reports/${dest_name}.report.txt"
    if [[ ! -f "${dest_art}" ]]; then
      local tmp_rep="${run_dir}/replay_${art_name}.txt"
      local replay_rc=0
      (cd "${run_dir}" && timeout 25s nice -n 19 "${bin_path}" -rss_limit_mb="${RSS_LIMIT_MB}" -timeout=15 "${art}") >"${tmp_rep}" 2>&1 || replay_rc=$?
      if [[ "${art_name}" == timeout-* && "${replay_rc}" -eq 0 ]] && \
         ! grep -qE "ERROR: libFuzzer:|Sanitizer|runtime error:|Assertion \`|Check failed|FATAL|\[fuzz-sigtrap\]" "${tmp_rep}" 2>/dev/null; then
        # Transient timeout on shared fractional vCPU that completed cleanly on replay.
        rm -f "${tmp_rep}" "${art}"
        continue
      fi
      if ! cp -p "${art}" "${dest_art}"; then
        # Never delete the only copy of a crash artifact: keep it in the run
        # directory and surface the backup failure instead of losing it.
        echo "warning: backup of crash artifact ${art_name} failed; keeping ${art}" >&2
        rm -f "${tmp_rep}"
        continue
      fi
      {
        echo "=== Target: ${target} | Artifact: ${art_name} | Date: $(date -u -Iseconds) ==="
        echo "=== Input Hex Dump (first 256 bytes) ==="
        hexdump -C -n 256 "${dest_art}" 2>/dev/null || od -tx1 -N 256 "${dest_art}" 2>/dev/null || true
        echo ""
        echo "=== Replay Output ==="
        cat "${tmp_rep}" 2>/dev/null || echo "[supervisor] warning: cannot read replay output ${tmp_rep}" >&2
      } > "${dest_rep}"
      rm -f "${tmp_rep}"
    fi
    rm -f "${art}"
  done
  # Harvest .test reproducers emitted by oracle fuzzers (e.g. expression_fuzzer).
  for repro in "${run_dir}"/*-repro-*.test; do
    [[ -f "${repro}" ]] || continue
    local repro_name
    repro_name="$(basename "${repro}")"
    local dest_repro="${CAMPAIGN_DIR}/findings/crashes/${target}-${repro_name}"
    if [[ ! -f "${dest_repro}" ]]; then
      if ! cp -p "${repro}" "${dest_repro}"; then
        echo "warning: backup of repro ${repro_name} failed; keeping ${repro}" >&2
        continue
      fi
    fi
    rm -f "${repro}"
  done
  update_summary
}

# Fast shutdown harvest: preserve any in-flight crash/timeout/oom/repro
# artifacts from tmpfs before the supervisor exits without slow replays.
harvest_inflight_artifacts() {
  local harvested=0
  shopt -s nullglob
  for run_dir in "${WORK_DIR}"/worker-*/*; do
    [[ -d "${run_dir}" ]] || continue
    local target
    target="$(basename "${run_dir}")"
    for art in "${run_dir}"/crash-* "${run_dir}"/timeout-* "${run_dir}"/oom-*; do
      [[ -f "${art}" ]] || continue
      local art_name
      art_name="$(basename "${art}")"
      local dest_name="${target}-${art_name}"
      local dest_art="${CAMPAIGN_DIR}/findings/crashes/${dest_name}"
      local dest_rep="${CAMPAIGN_DIR}/findings/reports/${dest_name}.report.txt"
      if [[ ! -f "${dest_art}" ]]; then
        if ! cp -p "${art}" "${dest_art}"; then
          echo "[supervisor] warning: shutdown backup of crash artifact ${art_name} failed; keeping ${art}" >&2
          continue
        fi
        {
          echo "=== Target: ${target} | Artifact: ${art_name} | Date: $(date -u -Iseconds) ==="
          echo "=== Input Hex Dump (first 256 bytes) ==="
          hexdump -C -n 256 "${dest_art}" 2>/dev/null || od -tx1 -N 256 "${dest_art}" 2>/dev/null || true
          echo ""
          echo "=== Replay Output ==="
          echo "(Harvested during supervisor shutdown; replay skipped)"
        } > "${dest_rep}" 2>/dev/null || true
        harvested=1
      fi
      rm -f "${art}"
    done
    for repro in "${run_dir}"/*-repro-*.test; do
      [[ -f "${repro}" ]] || continue
      local repro_name
      repro_name="$(basename "${repro}")"
      local dest_repro="${CAMPAIGN_DIR}/findings/crashes/${target}-${repro_name}"
      if [[ ! -f "${dest_repro}" ]]; then
        if ! cp -p "${repro}" "${dest_repro}"; then
          echo "[supervisor] warning: shutdown backup of repro ${repro_name} failed; keeping ${repro}" >&2
          continue
        fi
        harvested=1
      fi
      rm -f "${repro}"
    done
  done
  shopt -u nullglob
  if [[ "${harvested}" -eq 1 ]]; then
    update_summary
  fi
}

run_worker_loop() {
  local worker_id="$1"
  local rotation_len="${#ROTATION[@]}"
  local host_hash
  host_hash="$(hostname | cksum | cut -d' ' -f1)"
  local base_offset="${TINYLAMB_ROTATION_OFFSET:-$((host_hash % rotation_len))}"
  # A non-numeric or out-of-range offset would silently collapse every
  # worker onto phase 0; fall back to the hostname hash instead.
  if ! [[ "${base_offset}" =~ ^[0-9]+$ ]] || \
     [[ "${base_offset}" -ge "${rotation_len}" ]]; then
    echo "[supervisor] warning: invalid TINYLAMB_ROTATION_OFFSET=" \
      "${TINYLAMB_ROTATION_OFFSET:-<unset>} (need 0..$((rotation_len - 1))); " \
      "using hostname hash" >&2
    base_offset=$((host_hash % rotation_len))
  fi
  local worker_stride=$(( rotation_len / NUM_WORKERS ))
  if [[ "${worker_stride}" -lt 1 ]]; then
    worker_stride=1
  fi
  local worker_offset=$(( (base_offset + (worker_id - 1) * worker_stride) % rotation_len ))

  renice -n 19 -p $$ >/dev/null 2>&1 || echo "[supervisor] warning: worker ${worker_id} renice failed" >&2
  ionice -c 3 -p $$ >/dev/null 2>&1 || echo "[supervisor] warning: worker ${worker_id} ionice failed" >&2

  local cycle=0
  while true; do
    cycle=$((cycle + 1))
    local slice_idx=$(( $(date +%s) / SLICE_SECONDS ))
    local rot_idx=$(( (slice_idx + worker_offset) % rotation_len ))
    local entry="${ROTATION[${rot_idx}]}"
    local target="${entry%%:*}"
    local slice_sec="${entry##*:}"
    local bin_path="${BIN_DIR}/${target}"
    if [[ ! -x "${bin_path}" ]]; then
      local found=0
      for ((probe = 1; probe < rotation_len; ++probe)); do
        local probe_idx=$(( (rot_idx + probe) % rotation_len ))
        entry="${ROTATION[${probe_idx}]}"
        target="${entry%%:*}"
        slice_sec="${entry##*:}"
        bin_path="${BIN_DIR}/${target}"
        if [[ -x "${bin_path}" ]]; then
          found=1
          break
        fi
      done
      if [[ "${found}" -eq 0 ]]; then
        sleep 5
        continue
      fi
    fi

      local corpus_dir="${TMP_CORPUS}/${target}"
      local run_dir="${WORK_DIR}/worker-${worker_id}/${target}"
      local log_file="${CAMPAIGN_DIR}/logs/worker-${worker_id}-${target}.log"
      local status_file="${CAMPAIGN_DIR}/status/worker-${worker_id}.json"
      if ! mkdir -p "${corpus_dir}" "${run_dir}"; then
        echo "[supervisor] error: cannot initialize worker directories for ${target}" >&2
        return 1
      fi
      rm -f "${run_dir}"/*.db "${run_dir}"/*.log "${run_dir}"/core* 2>/dev/null || \
        echo "[supervisor] warning: stale run-file cleanup in ${run_dir} failed" >&2

      # Cap corpus size on tmpfs to at most 400 small inputs per target so tmpfs
      # usage stays tiny (<10 MiB total across all targets).
      local num_files
      num_files="$(find "${corpus_dir}" -maxdepth 1 -type f 2>/dev/null | wc -l)"
      if [[ "${num_files}" -gt 400 ]]; then
        find "${corpus_dir}" -maxdepth 1 -type f -printf '%T@ %p\n' 2>/dev/null \
          | sort -n 2>/dev/null | head -n $((num_files - 300)) | cut -d' ' -f2- \
          | xargs -r rm -f 2>/dev/null || true
      fi

      local start_iso
      start_iso="$(date -u -Iseconds)"
      local status_tmp="${status_file}.tmp.$$"
      if ! cat > "${status_tmp}" <<JSON
{
  "worker_id": ${worker_id},
  "cycle": ${cycle},
  "target": "${target}",
  "slice_seconds": ${slice_sec},
  "started_at": "${start_iso}",
  "nice": 19,
  "rss_limit_mb": ${RSS_LIMIT_MB}
}
JSON
      then
        echo "[supervisor] error: cannot write worker status for ${target}" >&2
        rm -f "${status_tmp}"
        return 1
      fi
      if ! mv "${status_tmp}" "${status_file}"; then
        echo "[supervisor] error: cannot publish worker status for ${target}" >&2
        rm -f "${status_tmp}"
        return 1
      fi
      # current.json is shared by every worker: publish via temp+rename so a
      # concurrent reader never sees a half-written file.
      local current_tmp="${CAMPAIGN_DIR}/status/current.json.tmp.$$"
      if ! cp -f "${status_file}" "${current_tmp}" ||
         ! mv -f "${current_tmp}" "${CAMPAIGN_DIR}/status/current.json"; then
        echo "[supervisor] error: cannot publish current worker status" >&2
        rm -f "${current_tmp}"
        return 1
      fi

      # Mask to 63 bits: libFuzzer -seed wants a non-negative value and the
      # XOR can otherwise set the sign bit for large worker ids.
      local seed="$(( ((RANDOM << 16) ^ RANDOM ^ $(date +%s) ^ (worker_id * 2654435761)) & 0x7fffffffffffffff ))"
      echo "=== [${start_iso}] worker=${worker_id} cycle=${cycle} target=${target} slice=${slice_sec}s nice=19 ===" >> "${log_file}"

      local rc=0
      (
        cd "${run_dir}"
        timeout "$((slice_sec + 20))s" \
          nice -n 19 ionice -c 3 \
          "${bin_path}" \
          "${corpus_dir}" \
          -seed="${seed}" \
          -max_total_time="${slice_sec}" \
          -timeout=20 \
          -rss_limit_mb="${RSS_LIMIT_MB}" \
          -max_len=4096 \
          -print_final_stats=1 \
          >> "${log_file}" 2>&1
      ) || rc=$?
      local end_iso
      end_iso="$(date -u -Iseconds)"
      echo "=== [${end_iso}] worker=${worker_id} target=${target} exited rc=${rc} ===" >> "${log_file}"

      # Keep log files bounded (< 512 KB per target).
      local log_bytes=0
      if [[ -f "${log_file}" ]]; then
        log_bytes=$(wc -c < "${log_file}" 2>/dev/null | tr -d ' ') || log_bytes=0
        [[ -n "${log_bytes}" ]] || log_bytes=0
      fi
      if [[ "${log_bytes}" -gt 524288 ]]; then
        local trimmed_log="${log_file}.tmp.$$"
        if tail -n 500 "${log_file}" > "${trimmed_log}"; then
          if ! mv "${trimmed_log}" "${log_file}"; then
            rm -f "${trimmed_log}"
            echo "[supervisor] warning: log rotation failed for ${log_file}" >&2
          fi
        else
          rm -f "${trimmed_log}"
          echo "[supervisor] warning: log trimming failed for ${log_file}" >&2
        fi
      fi

      harvest_artifacts "${target}" "${run_dir}"
      sync_tmpfs_to_campaign
      sleep 1
  done
}

if [[ "${1:-}" == "--worker" ]]; then
  run_worker_loop "${2:-1}"
  exit $?
fi

echo $$ > "${CAMPAIGN_DIR}/supervisor.pid"
rm -f "${CAMPAIGN_DIR}/status/worker-"*.json 2>/dev/null || true
if ! sync_corpus_to_tmpfs; then
  echo "[supervisor] error: cannot seed tmpfs corpus; refusing to start so the durable corpus is not wiped by a later --delete sync" >&2
  exit 1
fi
update_summary

declare -A WORKER_PIDS=()
SUPERVISOR_STOPPING=0
RESPAWN_BACKOFF_SECONDS="${RESPAWN_BACKOFF_SECONDS:-5}"

cleanup_supervisor() {
  SUPERVISOR_STOPPING=1
  for pid in "${WORKER_PIDS[@]}"; do
    [[ -n "${pid}" ]] || continue
    kill -TERM -"${pid}" 2>/dev/null || kill -TERM "${pid}" 2>/dev/null || \
      echo "[supervisor] warning: failed to terminate worker ${pid}" >&2
  done
  pkill -P $$ 2>/dev/null || true
  wait 2>/dev/null || echo "[supervisor] warning: wait during shutdown returned non-zero" >&2
  harvest_inflight_artifacts || \
    echo "[supervisor] warning: harvest_inflight_artifacts failed during shutdown" >&2
  sync_tmpfs_to_campaign || \
    echo "[supervisor] warning: sync_tmpfs_to_campaign failed during shutdown" >&2
  exit 0
}
trap cleanup_supervisor SIGINT SIGTERM

SCRIPT_PATH="${ROOT_DIR}/scripts/remote_small_fuzz_supervisor.sh"
spawn_worker() {
  local wid="$1"
  setsid "${SCRIPT_PATH}" --worker "${wid}" &
  WORKER_PIDS["${wid}"]=$!
}

for ((w = 1; w <= NUM_WORKERS; ++w)); do
  spawn_worker "${w}"
done

while [[ "${SUPERVISOR_STOPPING}" -eq 0 ]]; do
  wait -n 2>/dev/null || true
  [[ "${SUPERVISOR_STOPPING}" -eq 0 ]] || break
  respawned=0
  for ((w = 1; w <= NUM_WORKERS; ++w)); do
    pid="${WORKER_PIDS[${w}]:-}"
    if [[ -n "${pid}" ]] && ! kill -0 "${pid}" 2>/dev/null; then
      rc=0
      wait "${pid}" 2>/dev/null || rc=$?
      echo "[supervisor] warning: worker ${w} (PID ${pid}) exited with status ${rc}; clearing stale status and respawning after ${RESPAWN_BACKOFF_SECONDS}s" >&2
      rm -f -- "${CAMPAIGN_DIR}/status/worker-${w}.json" 2>/dev/null || true
      respawned=1
      WORKER_PIDS["${w}"]=""
    fi
  done
  if [[ "${respawned}" -eq 1 ]]; then
    sleep "${RESPAWN_BACKOFF_SECONDS}"
    [[ "${SUPERVISOR_STOPPING}" -eq 0 ]] || break
    for ((w = 1; w <= NUM_WORKERS; ++w)); do
      if [[ -z "${WORKER_PIDS[${w}]:-}" ]]; then
        spawn_worker "${w}"
      fi
    done
  fi
done
