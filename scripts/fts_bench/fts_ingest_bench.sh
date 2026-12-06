#!/bin/bash
# Search-index ingest A/B (docs/FulltextSearch.md, 永続化込みの投入).
# usage: fts_ingest_bench.sh <tinylamb-binary> <workdir> [reps]
set -euo pipefail
if [ "$#" -lt 2 ]; then
  echo "usage: $0 <tinylamb-binary> <workdir> [reps]" >&2
  exit 2
fi
BIN=$1; WORK=$2; REPS=${3:-3}
GEN=$(dirname "$0")/gen_fts_sql.py
mkdir -p "$WORK"
export TINYLAMB_CHECKPOINT_SECONDS=0
printf "%-8s %-6s %-7s %8s %10s %12s\n" mode rows percmt sec rows_per_s wal_bytes
for spec in "5000 1" "20000 100"; do
  set -- $spec; ROWS=$1; PER=$2
  python3 "$GEN" "$WORK/idx_${ROWS}_${PER}.sql" "$ROWS" "$PER" index
  python3 "$GEN" "$WORK/noidx_${ROWS}_${PER}.sql" "$ROWS" "$PER" noindex
  for mode in noindex single batch; do
    for rep in $(seq 1 "$REPS"); do
      db="$WORK/db_${mode}_${ROWS}_${PER}_${rep}"
      rm -rf "$db"*; sql="$WORK/idx_${ROWS}_${PER}.sql"
      [ "$mode" = noindex ] && sql="$WORK/noidx_${ROWS}_${PER}.sql"
      if [ "$mode" = single ]; then export TINYLAMB_SEARCH_INDEX_SINGLE_PUT=1; else unset TINYLAMB_SEARCH_INDEX_SINGLE_PUT; fi
      start=$(date +%s.%N)
      if ! "$BIN" "$db.db" < "$sql" > "$WORK/out_${mode}.txt" 2>&1; then
        echo "FAILED $mode (rows=$ROWS per_commit=$PER rep=$rep)" >&2
        tail -n 10 "$WORK/out_${mode}.txt" >&2
        rm -rf "$db"*
        exit 1
      fi
      end=$(date +%s.%N)
      wal=$(shopt -s nullglob; files=("$db"*.log "$db"*.log.* "$db"*.wal); if [ "${#files[@]}" -gt 0 ]; then stat -c%s "${files[@]}" | awk '{s+=$1} END{print s+0}'; else echo 0; fi)
      sec=$(echo "$end - $start" | bc)
      printf "%-8s %-6s %-7s %8.2f %10.0f %12s\n" "$mode" "$ROWS" "$PER" "$sec" "$(echo "$ROWS / $sec" | bc -l)" "$wal"
      rm -rf "$db"*
    done
  done
done
