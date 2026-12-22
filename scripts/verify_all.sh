#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir=${1:-"$root/build-verification"}
log_file=${2:-"$build_dir/verification.log"}
jobs=${JOBS:-$(nproc)}

mkdir -p "$build_dir"
cmake -S "$root" -B "$build_dir" -G Ninja \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DTINYLAMB_ENABLE_GOOGLESQL=ON \
  -DBUILD_TESTING=ON
cmake --build "$build_dir" -j"$jobs"

{
  printf 'root=%s\n' "$root"
  printf 'build_dir=%s\n' "$build_dir"
  printf 'head=%s\n' "$(git -C "$root" rev-parse HEAD)"
  printf 'build_type=RelWithDebInfo\n'
  printf 'ctest_jobs=%s\n' "${CTEST_JOBS:-$jobs}"
  ctest --test-dir "$build_dir" --output-on-failure --no-tests=error \
    -j"${CTEST_JOBS:-$jobs}" -LE scale
  python3 "$root/scripts/check_layering.py" --root "$root"
  python3 "$root/scripts/check_ooc_invariants.py" --root "$root"
  python3 "$root/scripts/check_perf_antipatterns.py" --root "$root"
  python3 "$root/scripts/check_docs_links.py" --root "$root"
  python3 "$root/scripts/check_lean_refs.py" --root "$root"
  python3 "$root/scripts/check_tlaplus.py" --root "$root"
  python3 "$root/scripts/check_code_budget.py" --root "$root"
  wiring_args=(--root "$root" --strict-stale)
  if [[ -n "${WIRING_PHASE:-}" ]]; then
    wiring_args+=(--phase "$WIRING_PHASE")
  fi
  if [[ "${FORBID_PIPELINE_DATACHUNK:-0}" == "1" ]]; then
    wiring_args+=(--forbid-pipeline-datachunk)
  fi
  python3 "$root/scripts/check_wiring.py" "${wiring_args[@]}"

  # Optional runtime/IR hard gates (enabled via env vars, matching JOBS/CTEST_JOBS).
  if [[ "${RUN_RULE_REACHABILITY:-0}" == "1" ]]; then
    rr_args=(--binary "$build_dir/tinylamb" --root "$root" --doc "$root/docs/ir/77-optimization-rules.md" --strict-stale)
    if [[ "${RULE_REACHABILITY_CHECK_DOC:-0}" == "1" ]]; then
      rr_args+=(--check-doc)
    fi
    if [[ "${RULE_REACHABILITY_REPORT_ONLY:-0}" == "1" ]]; then
      rr_args+=(--report-only)
    fi
    if [[ -n "${JIT_IR_DUMP_DIR:-}" && "${RUN_JIT_IR_GATE:-0}" == "1" ]]; then
      rr_args+=(--jit-dump-dir "$JIT_IR_DUMP_DIR")
    fi
    if [[ -n "${RULE_REACHABILITY_JSON:-}" ]]; then
      rr_args+=(--json "$RULE_REACHABILITY_JSON")
    fi
    python3 "$root/scripts/check_rule_reachability.py" "${rr_args[@]}"
  fi

  if [[ "${RUN_JIT_IR_GATE:-0}" == "1" ]]; then
    if [[ -z "${JIT_IR_DUMP_DIR:-}" ]]; then
      echo "verify_all.sh error: RUN_JIT_IR_GATE=1 requires JIT_IR_DUMP_DIR to be set" >&2
      exit 2
    fi
    jit_args=(--root "$root" --dump-dir "$JIT_IR_DUMP_DIR")
    if [[ -n "${JIT_IR_GATE:-}" ]]; then
      jit_args+=(--gate "$JIT_IR_GATE")
    fi
    if [[ -n "${JIT_IR_BASELINE:-}" ]]; then
      jit_args+=(--baseline "$JIT_IR_BASELINE")
    fi
    if [[ -n "${JIT_IR_JSON:-}" ]]; then
      jit_args+=(--json "$JIT_IR_JSON")
    fi
    python3 "$root/scripts/check_jit_ir_gate.py" "${jit_args[@]}"
  fi
} 2>&1 | tee "$log_file"
