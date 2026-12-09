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
      wal=$(python3 - "$db" <<'PY'
import glob, os, struct, sys

prefix = sys.argv[1]
paths = sorted(set(
    glob.glob(prefix + "*.log")
    + glob.glob(prefix + "*.log.*")
    + glob.glob(prefix + "*.wal")
))
TAIL_MAGIC = 0x544C4632
SLOT_BYTES = 32
TAIL_BYTES = 2 * SLOT_BYTES
total = 0
for p in paths:
    if p.endswith(".meta") or not os.path.isfile(p):
        continue
    sz = os.path.getsize(p)
    logical = sz
    if sz >= TAIL_BYTES:
        with open(p, "rb") as f:
            f.seek(sz - TAIL_BYTES)
            tail = f.read(TAIL_BYTES)
        best = None
        for off in (0, SLOT_BYTES):
            magic, _idx, gen, end, _crc = struct.unpack(">IQQQI", tail[off:off + SLOT_BYTES])
            if magic == TAIL_MAGIC and end <= sz - TAIL_BYTES:
                if best is None or gen >= best[0]:
                    best = (gen, end)
        if best is not None:
            logical = best[1]
    total += logical
print(total)
PY
)
      sec=$(echo "$end - $start" | bc)
      printf "%-8s %-6s %-7s %8.2f %10.0f %12s\n" "$mode" "$ROWS" "$PER" "$sec" "$(echo "$ROWS / $sec" | bc -l)" "$wal"
      rm -rf "$db"*
    done
  done
done
