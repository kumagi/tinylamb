# BigBench クエリ別 LLVM-IR 最適化調査メモ

- **対象リポジトリ**: `tinylamb` (HEAD `74ce9a35`)
- **調査環境**: macOS `arm64`（ローカル SF=1 データセット `/tmp/bigbench_ir_study/bb` で `EXPLAIN ANALYZE`・`TINYLAMB_JIT_DUMP_DIR`・`TINYLAMB_FUSION_DEBUG=1` を取得）
- **SF=100 参照値**: `benchmark/comparison/reports/sf100/measurements.jsonl`（EVO-X2, 8 threads, compact/insert 中央値）
- **重要な前提（IR ダンプの可視性）**:
  - `expression/jit.cpp` の `OptimizeAndCompileModule` は `TINYLAMB_JIT_DUMP_DIR` 指定時に `<dump_tag>-<seq>.ll` と `.o` をダンプする。
  - 調査時点（`74ce9a35`）の `expression/pax_jit.cpp` の `CompileModuleO3` は IR ダンプに未対応だったため、当時の実行経路はソースコードでも確認した。後述の P0 で `TINYLAMB_JIT_DUMP_DIR` による `.ll` と `.o` の出力に対応した。

> **注記（Wave 7 / Wave 9b 以降のアーカイブ扱い）**: 本ドキュメントは `74ce9a35` 時点の調査・実装記録である。記載の `executor/detail/typed_stream_aggregate_dict.cpp`・`executor/detail/typed_stream_aggregate_direct.cpp`・`executor/detail/analytics_factorized_join.{hpp,cpp}` および対応 JIT カーネルは Wave 7 で、`expression/pax_jit.{hpp,cpp}`・`expression/pax_jit_test.cpp` は Wave 9b でそれぞれ廃止・削除された。

## SF=100 ベースライン比較（参考）

| Query | TL Compact (ms) | DuckDB Compact (ms) | 比率 (TL/DuckDB) | TL Insert (ms) | DuckDB Insert (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| B1 | 360.7 | 910.5 | 0.40x (TL 高速) | 862.7 | 902.9 |
| B2 | 332.2 | 571.4 | 0.58x (TL 高速) | 1167.9 | 558.1 |
| B3 | 197.3 | 36.7 | **5.38x (TL 低速)** | 250.3 | 36.0 |
| B4 | 309.5 | 21.7 | **14.26x (TL 低速)** | 191.2 | 21.4 |
| B5 | 73.5 | 19.6 | **3.75x (TL 低速)** | 76.1 | 19.2 |

---

## B1: `uservisits` 辞書エンコード集約 + ソート

### SQL
```sql
SELECT dest_url, SUM(ad_revenue) AS total
FROM uservisits
GROUP BY dest_url
ORDER BY total DESC
```

### 観測結果（SF=1 / `TINYLAMB_JIT_DUMP_DIR`）
- **出力された LLVM-IR (`.ll`)**: **0 件**（`TINYLAMB_JIT_THRESHOLD_ROWS=1` でも 0 件）。`expression/jit.cpp` も `expression/pax_jit.cpp`（Wave 9b で削除済み）も呼ばれない。
- **SF=1 `EXPLAIN ANALYZE` 要約**:
  - `dictionary_aggregations=1`, `dictionary_aggregate_rows=150000`, `aggregate_groups=19646`
  - `aggregate_ms=1.149 ms`, `execute_ms=2.773 ms`, `scan_values_decoded=0`
- **実行パス**: `executor/detail/typed_stream_aggregate_dict.cpp` の `TryDictionaryAggregate`（C++ 静的コード、Wave 7 で廃止済み）で完結している。
  - SF=1（`domain = 19,647 < 65,536`）では `!use_shared_atomic` 経路：ワーカー毎の `PagedDomainAccumulator<GroupSlot>`（256 エントリ/ページ、16B `GroupSlot{count, first}`）と別配列 `PagedDomainAccumulator<int64_t>` (`sums`) に加算し、並列マージ → `RadixSortIndicesByUint64Key` → シリアルに `Row(std::vector<Value>)` を構築。
  - SF=100（`domain ≈ 1,964,521 >= 65,536` かつ `workers > 1`）では `use_shared_atomic` 経路に入り、各行で以下を実行している：
    1. `has_enc_filters` の実行時分岐（フィルタなしでもループ内で判定）
    2. `ReadDictionaryCode(dictionary, row)`（`wide_code_bytes` 1/2/4 バイトの実行時分岐）
    3. `if (allowed[code] != 0)` のランダム参照（`plan.filter_compares.empty()` でも `allowed[domain]` 配列をロード）
    4. `merged.slots[code].count` と `merged.sums[code]` に対する **2 回別々の `atomic_ref::fetch_add(..., relaxed)`**（別配列のため 1 行あたり 2 キャッシュライン RMW + 2 TLB 参照。SF=100 では `slots` 32MB + `sums` 16MB + `allowed` 2MB = 約 50MB で L2/L3 を完全に溢れる）
    5. 後段で `merged.slots[code].first = code` を並列ループで埋めた後、シリアルに `groups.push_back(code)` で `domain` 全走査 → `RadixSortIndicesByUint64Key` → シリアルに `output.AddRow`。

### 4 観点での最適化可能性

1. **定数化（Constantization / Specialization）: 効果大**
   - B1 はフィルタ無し（`has_enc_filters=false`, `has_key_filter=false`）・`SUM` のみ（`COUNT(*)` 不要、`has_num=true`）・`wide_code_bytes` 固定（SF=1 なら 2B、SF=100 なら 4B）・`null_code` 定数。
   - これらをコンパイル時定数として特殊化することで、`allowed[code]` のランダムメモリアクセス・`ReadDictionaryCode` の分岐・`has_enc_filters` 分岐・不要な `first` フィールド更新をすべて除去できる。
2. **ループフュージョン（Loop Fusion）: 効果大**
   - `slots[code].count` と `sums[code]` が SoA（別配列）になっているため、1 行につき 2 本のキャッシュラインにランダム RMW が発生している。これを AoS `struct { int64_t sum; uint64_t seen_or_count; }`（16B、同一キャッシュライン）へ融合するだけで、ランダム L3/DRAM ミスと TLB プレッシャーを半減できる。
   - さらに後段の `first = code` 設定ループと `groups` 圧縮ループを 1 パスに融合し、`count > 0`（または bitset 判定）のみを抽出できる。
3. **タイリング（Tiling / Radix Partitioning）: SF=100 で効果極大**
   - SF=100 では `domain ≈ 2M` に対して集約テーブルが 32MB 以上になり、共有配列へのランダム `atomic fetch_add` が L3/DRAM スラッシングとキャッシュライン競合（false sharing / hot key contention）を引き起こす。
   - 入力コード列を上位ビット `code >> shift` で 64〜256 パーティション（各パーティションの集約配列が L1/L2 = 128〜256KB に収まるサイズ）へ 1 パスでパーティション分割（Radix Partitioning）し、パーティション単位で**非アトミック**に集約すれば、アトミック命令と L3 ミスを同時に排除できる。
   - さらにパーティション内ループでは `llvm.prefetch`（16〜32 行先読み）を組み合わせられる。
4. **インライン化（Inlining）: 効果中**
   - `ReadDictionaryCode` や `encoded_filters` の `std::ranges::all_of` 呼び出しをタイトループ内へ完全インライン化し、ループ不変条件（ベースポインタ、コード幅）をレジスタに固定する。

### 最適化された LLVM-IR を出力するための設計案

`expression/jit.cpp`（または Wave 9b で削除済みの `expression/pax_jit.cpp`）に `JitDictAggregate` カーネルを追加し、`TryDictionaryAggregate` から `(code_bytes, has_filters, agg_kind, use_partitioned)` をキーにキャッシュ・呼び出しする。

- **特化パラメータ（IR 生成時の定数）**:
  - `code_bytes ∈ {1, 2, 4}` → `load i8/i16/i32, ptr %codes_i` + `zext` を直接発行（分岐ゼロ）。
  - `has_key_filter == false` → `allowed` 引数とロードを完全に省略。
  - `need_count == false`（`SUM` のみ）→ `{ i64 sum, i32 seen }`（または 16B `{ i64 sum, i64 count }`）を 1 回のロード/加算/ストアで更新。
- **パーティション（タイリング）対応の IR 構造**:
  - **Pass 1 (Scatter)**: `code = zext (load i32, ptr %codes[i])`, `b = lshr i32 %code, %shift`, パーティション別バッファ `buf[b]` へ `{code, val}` を順次書き出し（キャッシュフレンドリなストリーミング書き込み）。
  - **Pass 2 (L2-resident Accumulate)**: 各パーティション `b` をスレッドに割り当て、ローカル配列 `table[local_code]`（サイズ ≤ 256KB）に対し非アトミック `add i64` で集約。`code_pf = load i32, ptr %codes[i + 16]` に対して `call void @llvm.prefetch.p0(ptr %pf_addr, i32 1, i32 3, i32 1)` を発行。
  - **Pass 3 (Fused Compact)**: 非空エントリ（`seen != 0`）のみを `(global_code, sum)` ペアとして出力配列に書き出し、そのまま Radix Sort へ渡す。
- **LLVM-IR 属性**:
  - ポインタ引数に `noalias readonly`（入力配列）・`noalias`（集約テーブル）を付与し、LLVM のエイリアス解析・LICM・ループアンロールを有効化する。
  - `OptLevel::O3` 通過後に `TINYLAMB_JIT_DUMP_DIR` へ `dict-agg-<seq>.ll` をダンプし、ループ内に `atomicrmw` や余分な分岐が残っていないことを検証可能にする。

---

## B2: `uservisits ⋈ rankings` 文字列キー結合 + 低カーディナリティ集約

### SQL
```sql
SELECT u.country_code, COUNT(*) AS n, SUM(u.ad_revenue) AS r
FROM uservisits u
JOIN rankings k ON u.dest_url = k.page_url
WHERE k.page_rank > 40
GROUP BY u.country_code
ORDER BY r DESC
```

### 観測結果（SF=1 / `TINYLAMB_JIT_DUMP_DIR`）
- **出力された LLVM-IR (`.ll`)**: **0 件**（`TINYLAMB_JIT_THRESHOLD_ROWS=1` でも 0 件）。`expression/jit.cpp` も `expression/pax_jit.cpp`（Wave 9b で削除済み）も呼ばれない。
- **SF=1 `EXPLAIN ANALYZE` / `TINYLAMB_FUSION_DEBUG=1` 要約**:
  - `[fusion] greedy hook: eligible=1 fully_applied=1 last=1 residual=0 next=uservisits left_rows=11826 right_rows=150000`
  - `[fusion] try: eligible=1 join_type=1 left_rows=150000`（直後の `[fusion] join_keys=` が出ない＝`TryCollapsedRightGroupedJoin` で即リターン）
  - `grouped_join_fusions=1`, `hash_joins=1`, `join_comparisons=1,476,707`（SF=100 では `409,921,364`）, `peak_intermediate_rows=5`
  - `scan_rows=161,826`, `scan_values_decoded=473,652`
- **実行パス**: `executor/detail/analytics_factorized_join.cpp` の `TryCollapsedRightGroupedJoin`（C++ 静的コード、Wave 7 で廃止済み）。
  - **Phase A（build 側 `rankings` の縮約）**: `k.page_url` で重複を集約し `collapsed_cnt[sid]`（多重度 `weight`）を構築。`n_build_aggs == 0`。`TryParseCanonicalPageUrl` により `page-<N>` 形式なら `page_url_slots[page_id]` 配列に格納。
  - **辞書事前解決**: probe 側（`uservisits.dest_url`）が全チャンク同一の `LSTableColumnDictionary` を共有していれば `probe_dict_to_sid[code]` を並列構築する（Compact/TLCS はヒットするが、Insert ロード時はチャンク毎に辞書が分かれると未ヒットとなり全 1,500 万行で文字列パース/ハッシュが走り、SF=100 で Compact 332 ms vs Insert 1,168 ms と 3.5 倍差がつく要因になる）。
  - **Phase B（probe 側 `uservisits` の走査と集約）**:
    - 高速パス `can_fast_int_phase_b` は `is_int_join_key && use_dense_int && single_int_group_key` を要求するため、文字列結合キー + 文字列 GROUP BY キーの B2 は**非該当**。
    - 結果として汎用 per-row ループ（`ParallelForEachRelationEntryRange`）に落ち、SF=100 で 1,500 万行に対して毎行以下を実行している：
      1. `lookup_build_slot`: `CheckedDictCodeAt(ri)` のエンコーディング分岐 → `probe_dict_to_sid[code]` → `collapsed_cnt[sid]` の **2 段ランダム参照**、さらに未使用の `probe_shared_dict->StringEntryAt(code)` まで毎行ロード。
      2. `single_pack7_group_key`: `u.country_code` は 5 値しかない低カーディナリティ列なのに、毎行 `ReadStringKeyFromEntry` → `PackShortString7`（バイトシフト） → `wl.pack7_map.Find(pk)`（ハッシュテーブル参照）。
      3. `charge_worker_groups(wl)` の毎行チェック。
      4. `probe_agg_indices` ループ内で `AddCheckedCount` / `AddEntryCellWithWeight` を呼び出し、巨大な `AggSlotState`（`count`, `sum_i128`, `pos_i128`, `neg_i128`, `sum_dbl`, `Value extremum` 等で約 112B+）に対して毎行 `numeric_mode` 分岐と `Int128` 乗算・3 本の `Int128` 加算を実行。

### 4 観点での最適化可能性

1. **定数化（Constantization / Specialization）: 効果極大**
   - B2 の実体は `n_build_aggs == 0`, `join_type == kInner`, `agg[0] = COUNT(*)`, `agg[1] = SUM(int64_t ad_revenue)`（NOT NULL/Uniform）, `group_key = 辞書コード(基数 5)` に完全に固定されている。
   - `AggSlotState` の汎用状態機械（`numeric_mode`, `invalid`, `extremum`, `sum_dbl`）と `for (ai : probe_agg_indices)` ループを定数展開し、`struct { uint64_t cnt; __int128 sum; }`（24〜32B、5 グループ合計 160B で L1 キャッシュ常駐）へ特化できる。
2. **ループフュージョン（Loop Fusion）: 効果大**
   - `probe_dict_to_sid[code]` → `collapsed_cnt[sid]` の 2 段参照を、`n_build_aggs == 0` 時に `uint32_t probe_dict_weight[dict_n]`（0 = 不一致）へ**事前融合**できる（SF=100 で 24MB → 8MB へ縮小、ランダムロード回数を半減）。
   - さらに 1 チャンク内の `dest_url_code`・`country_code`・`ad_revenue` の 3 列デコードと weight 参照・集約を 1 本のタイトループに融合する（`StringEntryAt` と `PackShortString7` と `pack7_map.Find` を完全消滅させる）。
3. **タイリング（Tiling / Prefetching）: SF=100 で効果中〜大**
   - SF=100 では `probe_dict_weight` が約 8MB（`dict_n ≈ 2M × 4B`）となり L2 を超えるため、チャンク内ループで 16〜32 行先の `dest_codes[i + 16]` に対する `llvm.prefetch` を発行することで、DRAM/L3 レイテンシを隠蔽できる。
   - `country_code` 辞書がチャンク毎に異なる場合でも、チャンク先頭で `local_code -> global_gid`（最大 5〜256 要素、L1 常駐）の小さなマッピング配列を作るだけで、チャンク内ループを完全に L1 タイリングされた直接配列インデックス化できる。
4. **インライン化（Inlining）: 効果大**
   - `CheckedDictCodeAt` / `ReadStringKeyFromEntry` / `PackShortString7` / `AddEntryCellWithWeight` / `TryReadNonNullInt` の毎行コール・分岐を、チャンクのエンコーディング（`u8`/`u16`/`u32` 辞書コード、`kFlat`/`kFrameOfReference` の `ad_revenue`）に特化した JIT カーネル内へ完全インライン化する。

### 最適化された LLVM-IR を出力するための設計案

`expression/jit.cpp` に `JitCollapsedProbeGroupAgg` カーネルを追加し、`TryCollapsedRightGroupedJoin` の Phase B（`n_build_aggs == 0` かつ `use_probe_dict_sid` またはチャンク毎辞書解決可能な場合）からチャンク単位で呼び出す。

- **チャンク単位ディスパッチ（エンコーディング定数化）**:
  - `(dest_code_width ∈ {1,2,4}, grp_code_width ∈ {1,2,4}, val_encoding ∈ {flat_i64, for_1/2/4}, has_nulls, agg_signature)` をキーに LLVM 関数をコンパイル・キャッシュ。
  - Insert ロードでチャンク毎に辞書が分かれている場合も、チャンク開始時に `local_dict -> weight[]`（`dict_size <= chunk.rows` のとき）を解決するか、あるいは `probe_dict_weight` をそのまま引数 `ptr noalias readonly %weights` で渡す。
- **生成する LLVM-IR ループ骨格（B2 向け）**:
  ```llvm
  ; %dest_codes: ptr noalias readonly (i16* or i32*)
  ; %grp_codes:  ptr noalias readonly (i8* for country_code, 5 groups)
  ; %ad_rev:     ptr noalias readonly (i64* or FoR base+delta)
  ; %weights:    ptr noalias readonly (i32*, 0 = miss)
  ; %acc:        ptr noalias ({ i64 cnt, i128 sum }[G])
  loop:
    %pf_code = zext i32 (load %dest_codes[i + 16]) to i64
    call void @llvm.prefetch.p0(ptr %weights[%pf_code], i32 0, i32 3, i32 1)
    %code = zext i32 (load %dest_codes[i]) to i64
    %w32  = load i32, ptr %weights[%code]
    %hit  = icmp ne i32 %w32, 0
    br i1 %hit, label %update, label %latch
  update:
    %w64  = zext i32 %w32 to i64
    %gid  = zext i8 (load %grp_codes[i]) to i64
    %rev  = load i64, ptr %ad_rev[i]
    ; acc[gid].cnt += w64
    ; acc[gid].sum += sext(rev to i128) * zext(w64 to i128)
    br label %latch
  ```
- **期待効果**:
  - 1 行あたりのメモリアクセスを「2 段ランダム参照 + ハッシュテーブル参照 + 文字列読み出し」から「1 回のランダム参照（プリフェッチ付き）+ L1 常駐 5 要素配列への直接加算」へ削減でき、SF=100 Compact で 2〜3 倍、Insert ロード（チャンク辞書解決併用時）ではさらに大きな高速化が見込める。

---

## B3: 4 テーブル Star Join (`store_sales ⋈ store ⋈ item ⋈ customer`) + 3 列 GROUP BY

### SQL
```sql
SELECT s.region, i.category, ss.yr, SUM(ss.revenue) AS total
FROM store_sales ss
JOIN store s ON ss.store_id = s.id
JOIN item i ON ss.item_id = i.id
JOIN customer c ON ss.customer_id = c.id
WHERE c.since_yr <= 2012 AND ss.yr BETWEEN 2011 AND 2016
GROUP BY s.region, i.category, ss.yr
ORDER BY total DESC
```

### 観測結果（SF=1 / `TINYLAMB_JIT_DUMP_DIR` / `TINYLAMB_FUSION_DEBUG=1`）
- **出力された LLVM-IR (`.ll`)**: **0 件**（`TINYLAMB_JIT_THRESHOLD_ROWS=1` でも 0 件）。`expression/jit.cpp` の JIT も `expression/pax_jit.cpp`（Wave 9b で削除済み）のスタージョイン直接集約 JIT (`Star2DimAggSpec`) も一切発火しない。
- **SF=100 での深刻な性能差**: TL Compact `197.3 ms` vs DuckDB `36.7 ms`（**5.38 倍遅い**）、TL Insert `250.3 ms` vs DuckDB `36.0 ms`（6.95 倍遅い）。プロファイルでは `join_ms = 180.1 ms` / 全体 `224.3 ms`（約 80% が結合処理）。
- **SF=1 観測トレース**:
  - `[afj] gate1 skip star=0 elig=1 fired=0 plain=0 star_sel=0 where=1 n=4 aggs=1 res=3`
  - `hash_joins=3`, `in_memory_hash_joins=3`, `join_comparisons=219,983`, `grouped_join_fusions=1`, `join_ms=1.941 ms`
  - `RuntimeFilter type=exact_set keys=8098 bytes=66504 scans=3`, **`probe_rows_rejected=0`**, **`probe_rows_null_rejected=0`**
  - `[scan]` 順: `store_sales`（180,000 行）が **最初に** `rf_col=-1 rf_keys=0` でスキャンされ、その後 `store` (100)・`item` (2,000)・`customer` (6,000) へ `store_sales` からの RuntimeFilter が流れているため、`c.since_yr <= 2012` によるファクト行の事前枝刈りが完全に無効化されている。
  - Greedy join が 3 段で実行される：
    1. `store (100) ⋈ store_sales (108,179)` → **中間 108,179 行をマテリアライズ**（SF=100 では約 1,080 万行）
    2. `⋈ customer (3,179)` → **中間 55,902 行をマテリアライズ**（SF=100 では約 560 万行）
    3. `⋈ item (2,000)` → 最終段のみ融合集約（`[fusion] fused groups=120 dense=1 unique=0 radix=0 (SF=100では radix=1) left_pack_unpack=1 raw=1 aggs=1 width=4`）。
- **なぜ既存のゼロマテリアライズ Star Join JIT が発火しなかったか（2 重のゲート落ち）**:
  1. **TLCS 直接 Star Join JIT (`TrySmallDimStarDirectTlcsAggregate`, `analytics_factorized_join.cpp:7502-7518`)**:
     - `if (!res.has_value() || res->first == fact_ar) return {};` により、**GROUP BY キーにファクトテーブル列（`ss.yr`）が 1 つでも含まれると無条件でリジェクト**される。
     - 実際、`ss.yr` は同じ関数内の直後（7564–7629 行）で既に `has_local_range = true, local_lo = 2011, local_hi = 2016`（密な 6 値）として解析できているにもかかわらず、次元列限定チェックで弾かれている。
     - さらに Insert ロード時は `ResolveCleanBackingTlcs` が `nullptr` のため `build_input.cpp:2020-2047` の `load_rank` が `3` を返せず、`store_sales` が先頭スキャンされて RuntimeFilter の向きまで逆転する。
  2. **インメモリ Star Join 直接集約 (`TrySmallDimStarDirectAggregate`, `build_input.cpp:6953-6956`)**:
     - `(plain_inner_sources || (all_inner_equi_sources && (non_absorbed_count >= 6 || fusion->group_keys.size() <= 2)))` により、ANSI `JOIN ... ON`（`plain_inner_sources=false`）かつ 4 テーブル（`< 6`）かつ 3 キー GROUP BY（`> 2`）の B3 が意図的に除外されている。

### 4 観点での最適化可能性

1. **ループフュージョン（Loop Fusion）: 効果極大（最大のボトルネック解消）**
   - 現状の「`store_sales` スキャン → `store` 結合（1,080 万行出力）→ `customer` 結合（560 万行出力）→ `item` 結合＋集約」という **4 パス＋2 回の大規模中間テーブル生成**を、**ファクト表 1 パス走査の完全融合パイプライン**へ統合できる。
   - `store` (region: 5 値), `item` (category: 4 値), `customer` (since_yr <= 2012 の存在ビットマップ) はいずれも小次元（SF=100 でも `store` 1万 / `item` 20万 / `customer` 60万行以下）かつ密な整数 PK なので、事前に 3 本のダイレクト LUT / ビットセットへ変換すれば、`store_sales` の 1 行ループ内で「`yr` 範囲判定 → `customer` ビットセット判定 → `store` LUT → `item` LUT → `gid = (region * 4 + category) * 6 + (yr - 2011)`（全 120 グループ）→ `acc[gid] += revenue`」を 1 ループで完結できる。
   - 中間タプル生成・ハッシュテーブル構築・プローブ比較（SF=100 で数千万回）がすべてゼロになる。
2. **定数化（Constantization / Specialization）: 効果大**
   - 結合する次元数（3 次元）、フィルタ条件の定数（`yr ∈ [2011, 2016]` → `uint64_t(yr - 2011) <= 5` の単一符号なし比較）、各次元の PK オフセット `min_pk`・`span`、グループ空間のストライド（`G_cat = 4`, `G_yr = 6`, 合計 `120`）、集約種別（`SUM(revenue)` のみ）をすべて LLVM-IR の即値定数として埋め込める。
   - 特に `customer` は GROUP BY にも集約にも現れない **Semi-Join 専用次元**であるため、値配列を一切作らず 1-bit ビットセット（SF=100 で 60 万行 ÷ 8 = **約 75KB、L2 キャッシュ常駐**）へ縮約し、フィルタ選択率の高い `yr` 判定の直後にビットテストを配置できる。
3. **タイリング（Tiling / Cache Locality）: 効果大**
   - 集約先配列 `acc[120]` は `double[120]`（または `int64_t[120]`）でわずか **960B（L1 キャッシュ常駐）**。SF=100 でも全スレッドがスレッドローカル `acc[120]` に非アトミック加算し、終了時に 120 要素をマージするだけで済む（現状の `radix=1` パーティショニング自体が不要になる）。
   - 小次元 LUT のサイズも `store_lut`（`uint8_t[10,000]` ≈ 10KB, L1 常駐）、`customer_bits`（75KB, L2 常駐）、`item_lut`（`uint8_t[200,000]` ≈ 200KB, L2 常駐）であり、すべて L1/L2 キャッシュに収まる。さらに TLCS ブロック単位（例: 65,536 行）で並列化することでスレッド間のキャッシュ干渉を排除できる。
4. **インライン化（Inlining）: 効果大**
   - `store_sales` の 5 列（`yr`, `customer_id`, `store_id`, `item_id`, `revenue`）の圧縮デコード（`kFor` / `kPaxNativeNumeric` / インメモリ `ColumnChunk`）と 3 次元の LUT 参照・集約を 1 つの LLVM 関数に完全インライン化し、短期失敗する列（`yr` → `customer_id`）を先にロードして不合格行では `store_id`, `item_id`, `revenue` のロード自体をスキップする（遅延デコード / Late Materialization）。

### 最適化された LLVM-IR を出力するための設計案

既存の `PaxCompressedJit::Star2DimAggSpec`（`expression/pax_jit.cpp`、Wave 9b で削除済み）と `TrySmallDimStarDirectTlcsAggregate`（`analytics_factorized_join.cpp`）を拡張し、さらにインメモリ `ColumnChunk` にも同じ LLVM カーネルを適用できるようにする。

- **ゲート解除と拡張ポイント**:
  1. `TrySmallDimStarDirectTlcsAggregate`（`analytics_factorized_join.cpp:7502-7522`）で、`fact_ar` 側の GROUP BY キーを許可する。特に `has_local_range` で閉区間 `[local_lo, local_hi]` が小さく抑えられている場合（例: `span <= 4096`）は、ファクト列自体を仮想次元 `code = yr - local_lo`（基数 `local_hi - local_lo + 1`）として既存の密グループ ID 計算にそのまま組み込む。
  2. `build_input.cpp:1992-2049` の `load_rank` 判定を TLCS のみでなく一般のインメモリテーブル（Insert ロード）にも拡張し、小次元テーブルを常にファクトより先にロードして RuntimeFilter の向きを正常化（次元 → ファクト）し、インメモリ版 Star Direct JIT でも実行できるようにする。
- **生成する LLVM-IR ループ骨格（B3 向け・遅延デコード付き 1 パス融合）**:
  ```llvm
  ; 定数埋め込み: yr_lo=2011, yr_span=6, stride_reg=24, stride_cat=6, n_groups=120
  ; %cust_bits: ptr noalias readonly (i64*, 75KB L2常駐)
  ; %store_lut: ptr noalias readonly (i8*,  10KB L1常駐, 0xFF=miss)
  ; %item_lut:  ptr noalias readonly (i8*, 200KB L2常駐, 0xFF=miss)
  ; %acc:       ptr noalias (double[120], 960B L1常駐)
  loop:
    ; 1. 最安・高選択率のローカル範囲フィルタ (ss.yr BETWEEN 2011 AND 2016)
    %yr     = load i64, ptr %yr_col[i] ; (FoRなら base + zext(delta))
    %yr_off = sub i64 %yr, 2011
    %yr_ok  = icmp ult i64 %yr_off, 6
    br i1 %yr_ok, label %check_cust, label %latch

  check_cust:
    ; 2. Semi-join専用次元 (customer): 1-bitテストのみ
    %cid = sub i64 (load i64, ptr %cust_col[i]), %cust_min_pk
    %c_in = icmp ult i64 %cid, %cust_span
    br i1 %c_in, label %cust_bit, label %latch
  cust_bit:
    %word = load i64, ptr %cust_bits[lshr %cid, 6]
    %bit  = and i64 (lshr %word, (and %cid, 63)), 1
    %c_ok = icmp ne i64 %bit, 0
    br i1 %c_ok, label %lookup_dims, label %latch

  lookup_dims:
    ; 3. 残り2次元は不合格行ではロードされない (Late Materialization)
    %sid  = sub i64 (load i64, ptr %store_col[i]), %store_min_pk
    %reg  = load i8, ptr %store_lut[%sid]
    %iid  = sub i64 (load i64, ptr %item_col[i]), %item_min_pk
    %cat  = load i8, ptr %item_lut[%iid]
    %both_ok = icmp ne i8 (or %reg, %cat), 255 ; 境界チェック併用
    br i1 %both_ok, label %accum, label %latch

  accum:
    ; 4. 密グループID計算とL1常駐配列への非アトミック加算
    %g0   = mul i64 (zext i8 %reg to i64), 24
    %g1   = mul i64 (zext i8 %cat to i64), 6
    %gid  = add i64 (add i64 %g0, %g1), %yr_off
    %rev  = load double, ptr %rev_col[i]
    %old  = load double, ptr %acc[%gid]
    %new  = fadd double %old, %rev
    store double %new, ptr %acc[%gid]
    br label %latch
  ```
- **期待効果**:
  - 3 回のハッシュ結合と約 1,640 万行（1,080 万 + 560 万）の中間マテリアライズを完全消滅させ、メモリ帯域律速の 1 パス L1/L2 完結カーネルへ移行できる。SF=100 で `197 ms` → **15〜30 ms 級（DuckDB 36.7 ms と同等以上）**への大幅短縮が見込める。

---

## B4: `uservisits` 文字列 `LIKE` + `OR` 条件付きスカラ集約

### SQL
```sql
SELECT COUNT(*) AS n, COALESCE(SUM(ad_revenue), 0) AS r
FROM uservisits
WHERE search_word LIKE '%data%' OR country_code = 'US'
```

### 観測結果（SF=1 / `TINYLAMB_JIT_DUMP_DIR` / `TINYLAMB_FUSION_DEBUG=1`）
- **出力された LLVM-IR (`.ll`)**: **0 件**（`TINYLAMB_JIT_THRESHOLD_ROWS=1` でも 0 件）。`expression/jit.cpp` には `BinaryOperation::kLike` のサポート自体が存在せず、`pax_jit.cpp` も発火しない。
- **SF=100 での最大ボトルネック**: TL Compact `309.5 ms` vs DuckDB `21.7 ms`（**14.26 倍遅い**）、TL Insert `191.2 ms` vs DuckDB `21.4 ms`（**8.93 倍遅い**）。しかも Compact (TLCS) の方が Insert より 1.6 倍遅い逆転現象が起きている。
- **SF=1 `EXPLAIN ANALYZE` と列統計**:
  - `scan_rows=150,000`, `scan_output_rows=60,063`（選択率 **40.0%**）, `scan_values_decoded=450,000`（`150,000 × 3` 列を全行デコード）
  - SF=100 プロファイル: `scan_rows=15,000,000`, `scan_output_rows=6,003,324`, `scan_values_decoded=45,000,000`, **`scan_ms=301.2 ms`（Compact）/ `187.8 ms`（Insert）** — 実行時間の **97.3%** がスキャン＋フィルタ＋中間マテリアライズに消えている。
  - 列カーディナリティ実測（SF=1）: `search_word` はわずか **2,000 種類**（`LIKE '%data%'` ヒット 25.1%）、`country_code` はわずか **5 種類**（`'US'` ヒット 20.0%）。
- **なぜ全高速パスが弾かれ、600 万行の中間マテリアライズが発生しているか**:
  1. **直接集約パスの全滅**:
     - `columnar_tlcs_predicates.cpp:1698`（TLCS 直接集約）、`typed_stream_aggregate_direct.cpp:2995,4234,5411`（直接ストリーム集約）、`typed_stream_aggregate_dict.cpp:77,344,771,1848`（辞書集約）のすべてが **`!plan.filter_disjunctions.empty()`（`OR` 条件）** で弾かれる。
     - さらに `typed_stream_aggregate_dict.cpp:54-60` は `COALESCE(SUM(ad_revenue), 0)` を `HasPostAggItem(plan) == true` として弾く（`COALESCE` は集約完了後の 1 行にしか効かないのに、スキャン側の融合まで止めている）。
  2. **TLCS 直接ストリーミングとバッチフィルタの無効化**:
     - `parallel_table_scan.cpp:977`（`morsel_filter_batch_ok`）および `1075, 3651`（`tlcs_stage1_preds_ok`）がいずれも `scan_filter->disjunctive_branches.empty()` を要求するため、`OR` 条件があると TLCS 2-stage ストリーミングが完全に無効化される（Compact が Insert より遅くなる主因）。
  3. **不要な 3 列マテリアライズ**:
     - `ScanColumns ad_revenue,country_code,search_word` を 40%（SF=100 で **600 万行**）すべて中間 `ColumnarTable` に書き出してから、`TryCompactColumnarScalarAggregate` で `COUNT(*)` と `SUM(ad_revenue)` だけを集計し、600 万個コピーした `search_word`・`country_code` 文字列を即座に捨てている。

### 4 観点での最適化可能性

1. **ループフュージョン（Loop Fusion）: 効果極大（14 倍差の主因を直撃）**
   - 「スキャン → `OR` フィルタ → 600 万行（3 列）マテリアライズ → スカラ集約」を、**ゼロマテリアライズの 1 パス融合カーネル**（スキャン＋辞書ビットセット `OR` フィルタ＋スカラ `COUNT(*), SUM(ad_revenue)`）に統合できる。
   - 中間 `ColumnarTable` への 600 万行のコピー（特に `search_word` / `country_code` 文字列の再構築）を完全にゼロにできる。
   - `COALESCE(SUM(ad_revenue), 0)` は集約後の最終 1 行に適用するだけなので、スキャン融合の阻害要因から外すべき。
2. **定数化（Constantization / Dictionary Pre-Evaluation）: 効果極大**
   - `country_code = 'US'` は辞書サイズ 5 なので **単一コード比較 `cc_code == us_code`**（定数 1 個）に還元できる。
   - `search_word LIKE '%data%'` も辞書サイズ 2,000 なので、スキャン前に辞書エントリ 2,000 個に対して 1 回だけ部分文字列検索を実行し、**256 バイトのビットセット `uint64_t sw_bits[32]`**（あるいは `uint8_t sw_pass[2000]` ≈ 2KB）へ事前評価できる（1,500 万回の `LIKE` 文字列走査が 2,000 回に 7,500 分の 1 削減）。
   - さらに `sw_code_bytes` (2B)・`cc_code_bytes` (1B)・`ad_revenue` エンコーディング (`kFor` / `flat i64`)・`us_code` 定数を LLVM-IR に直接埋め込める。
3. **タイリング（Tiling / SIMD Vectorization）: 効果大**
   - `sw_bits`（256B）は L1 キャッシュのわずか 4 キャッシュラインに収まり、出力のアキュムレータもスレッドローカルの `{ uint64_t count; int64_t sum; }`（16B、レジスタ常駐）だけ。
   - ブロック単位（例: 4,096〜65,536 行）で並列処理でき、各ブロック内で **分岐なし（Branchless）評価** にすれば、選択率 40% という分岐予測ミス最悪帯域（misprediction rate ≈ 40–50%）のペナルティを完全に排除できる：
     - `mask = (cc == us_code) | ((sw_bits[sw >> 6] >> (sw & 63)) & 1)`
     - `cnt += mask; sum += mask ? ad_rev : 0;`（LLVM `select i1` / ARM64 `csel` または `mul`/`and` による完全ブランチレス化＋自動ベクトル化）。
   - ※ `country_code = 'US'`（20%）を先に評価して真なら `search_word` ロードを省く短絡評価よりも、40% 選択率ではビットセットが L1 常駐（256B）なため**ブランチレス SIMD 化の方が圧倒的に高速**（分岐予測ミス 0 回）。
4. **インライン化（Inlining）: 効果大**
   - `eval_pred_on_dict_code` / `EvaluateDisjunctive` / 列デコード（`kNarrowDict` / `kWideDict` / `kFor`）をすべて 1 本のタイトループにインライン化し、関数呼び出しと型ディスパッチを完全に除去する。

### 最適化された LLVM-IR を出力するための設計案

`expression/pax_jit.cpp`（Wave 9b で削除済み）（または `expression/jit.cpp`）に **圧縮ドメイン OR 辞書フィルタ融合スカラ集約カーネル (`JitDictDisjScalarAgg`)** を追加し、TLCS ブロックおよび `LSTableStore` チャンクの両方から直接呼び出す。

- **ゲート解除ポイント**:
  1. `typed_stream_aggregate_dict.cpp` / `typed_stream_aggregate_direct.cpp` で、`HasPostAggItem(plan)` が `COALESCE` / 算術等の純粋な post-agg 式であっても、スキャン＋集約フェーズまでは高速パスを通し、最終出力の 1 行（またはグループ）構築時のみ `post_agg` を適用するよう分離する。
  2. `filter_disjunctions` 内の各ブランチが辞書列（`kNarrowDict` / `kWideDict`）または単純数値比較で表現可能な場合、事前評価ビットセット配列（列ごとに `uint64_t* bits` または定数コード `i32 eq_code`）へ降格させて直接集約カーネルへ渡す。
- **生成する LLVM-IR ループ骨格（B4 向け・完全ブランチレス）**:
  ```llvm
  ; 定数埋め込み: us_code = <定数>, ad_rev_base = <FoRベース>
  ; %cc_codes: ptr noalias readonly (i8*, country_code 辞書コード)
  ; %sw_codes: ptr noalias readonly (i16*, search_word 辞書コード)
  ; %sw_bits:  ptr noalias readonly (i64*, 256B L1常駐ビットセット)
  ; %rev_col:  ptr noalias readonly (i64* or FoR delta)
  loop:
    %cc     = load i8, ptr %cc_codes[i]
    %c_hit  = icmp eq i8 %cc, <us_code>
    %sw     = zext i16 (load i16, ptr %sw_codes[i]) to i64
    %w_idx  = lshr i64 %sw, 6
    %word   = load i64, ptr %sw_bits[%w_idx]
    %bit    = and i64 (lshr i64 %word, (and i64 %sw, 63)), 1
    %s_hit  = icmp ne i64 %bit, 0
    %hit    = or i1 %c_hit, %s_hit
    %hit64  = zext i1 %hit to i64
    %cnt_n  = add i64 %cnt, %hit64
    %rev    = load i64, ptr %rev_col[i] ; (FoRなら base + zext(delta))
    %addv   = select i1 %hit, i64 %rev, i64 0
    %sum_n  = add i64 %sum, %addv       ; オーバーフロー防止が必要なら i128
    br label %loop_latch
  ```
- **期待効果**:
  - 1,500 万行の文字列 `LIKE` 比較と 600 万行の 3 列中間マテリアライズを完全消滅させ、L1 常駐ビットセット＋完全ブランチレス（分岐ミスゼロ）の 1 パス走査へ置換できる。
  - メモリ読み出し量は 1,500 万行 × `(1B + 2B + 4〜8B) ≈ 105〜165 MB` のみとなり、8 スレッド並列なら **SF=100 で `309.5 ms` → 5〜12 ms 級（DuckDB 21.7 ms を大幅に上回る水準）** まで短縮できる見込みが高い。

---

## B5: 派生サブクエリ経由の 2 テーブル結合 (`store_sales ⋈ item`) + 年次集約

### SQL
```sql
SELECT yr, SUM(revenue) AS total
FROM (
  SELECT ss.yr, ss.revenue
  FROM store_sales ss
  JOIN item i ON ss.item_id = i.id
  WHERE i.price > 100
) priced
GROUP BY yr
ORDER BY yr
```

### 観測結果（SF=1 / `TINYLAMB_JIT_DUMP_DIR` / `TINYLAMB_FUSION_DEBUG=1`）
- **出力された LLVM-IR (`.ll`)**: **0 件**（`TINYLAMB_JIT_THRESHOLD_ROWS=1` でも 0 件）。`expression/jit.cpp` も `expression/pax_jit.cpp`（Wave 9b で削除済み）も呼ばれない。
- **SF=100 での性能差**: TL Compact `73.5 ms` vs DuckDB `19.6 ms`（**3.75 倍遅い**）、TL Insert `76.1 ms` vs DuckDB `19.2 ms`（3.96 倍遅い）。プロファイルでは `grouped_join_fusions=1`, `scan_ms=18.6 ms`, `planning_ms=74.5 ms`（`BuildInput` 全体の時間。`TryCollapsedRightGroupedJoin` 実行時間を含む）, `join_comparisons=14,527,040`。
- **SF=1 観測トレース（ウォーム実行 `0.420 ms`、コールド初回は `LSTableStore` 構築込み `18.35 ms`）**:
  - `[fusion] spec: sources=2 group_by=1 distinct=0 having=0 order=1`（サブクエリ `priced` は正しく平坦化されている）
  - `[scan] rows=2000 estimate=2000 ... rf_col=-1 rf_keys=0`（`item` を先にスキャン、`price > 100` で 1,588/2,000 行 ≈ 79.4% が残存）
  - `[scan] rows=180000 estimate=144908 ... rf_col=2 rf_keys=1588`（`store_sales` に RuntimeFilter を適用してスキャン、144,908 行 ≈ 80.5% が出力）
  - `[fusion] greedy hook: eligible=1 fully_applied=1 last=1 residual=0 next=store_sales left_rows=1588 right_rows=144908`
  - `[fusion] try: eligible=1 join_type=1 left_rows=144908` → `TryCollapsedRightGroupedJoin` の高速整数パス **`can_fast_int_phase_b`**（`analytics_factorized_join.cpp:2396-2545`）が実行される。
  - `yr` は `2010..2019` の **10 グループのみ**、`revenue` は `INT64`。
- **なぜ SF=100 で 73.5 ms（DuckDB の 3.75 倍）かかっているか**:
  1. **1,452 万行（3 列 ≈ 350 MB）の中間マテリアライズ**:
     - `TrySmallDimStarDirectTlcsAggregate` が `active_cnt >= 3`（2 次元以上）を要求するため 2 テーブル結合（1 次元 + 1 ファクト）の B5 には適用されず、`TryCollapsedRightGroupedJoin` も `deferred_probe` / 直接 TLCS スキャンに対応していない。
     - そのため `store_sales` 1,800 万行をスキャンして `RuntimeFilter` を通した後、残存 **1,452 万行 × 3 列（`item_id`, `yr`, `revenue` ≈ 350 MB）を一度 `ColumnarTable` にマテリアライズ**している（`scan_ms = 18.6 ms`）。
  2. **`can_fast_int_phase_b` での二重デコード＋冗長結合プローブ＋重い集約更新（約 55 ms）**:
     - マテリアライズ済みチャンクに対し、`DecodeIntColumnChunk` で 3 列を再び一時バッファへ展開し直す。
     - `item.id` は **一意キー（`weight ≡ 1`）** かつスキャン時に exact な `RuntimeFilter` で既にフィルタ済みであるにもかかわらず、毎行 `dslots[off]`（SF=100 で 800KB）→ `ccnt[sid]`（1.27MB）の **2 段ランダム参照**を再実行している。
     - ワーカー毎に 64KB の `direct_gid[16384]`（`kDirectGroupKeyLimit = 16384`）を確保し、毎行 `charge_worker_groups(wl)` チェック・`for (pa : probe_agg_indices)` ループ・`Int128` 乗算 `v * weight`・3 本の `Int128` 加算（`sum_i128`, `pos_i128`, `neg_i128`）を 112B+ の `AggSlotState` に対して実行している。

### 4 観点での最適化可能性

1. **ループフュージョン（Loop Fusion）: 効果極大**
   - 「`store_sales` スキャン＋RuntimeFilter → 1,452 万行マテリアライズ → 3 列再デコード → 結合プローブ → `yr` 集約」を、**ゼロマテリアライズの 1 パス直接スキャン融合カーネル**（`store_sales` の TLCS/チャンク走査 → `item` ビットセット判定 → `acc[yr - yr_min] += revenue`）へ統合できる。
   - 350 MB の中間マテリアライズ読み書きと、`DecodeIntColumnChunk` による二重デコードを完全に消滅させられる。
2. **定数化（Constantization / Specialization）: 効果極大**
   - `item.id` はビルド側で一意（`all_weights_one == true`）かつ `n_build_aggs == 0` の **Semi-Join 集約** なので、`dense_slots[200,000]` (800KB) と `collapsed_cnt[158,800]` (1.27MB) の 2 配列を完全に廃止し、**1-bit ビットセット `item_bits[200,000 / 64]`（わずか 25KB、L1 キャッシュ常駐！）** 1 本へ縮約できる。
   - さらに `weight == 1` 定数化により、`Int128` 乗算・`pos_i128`・`neg_i128`・`count` 更新をすべて除去し、単一の `add i64`（または `add i128`）へ落とせる。
   - `yr` の値域も TLCS ZoneMap / 統計から `[yr_min, yr_max]`（幅 10）が既知であれば、`acc[yr - 2010]`（80B、レジスタ/L1 常駐）への直接オフセット加算に定数化できる（64KB の `direct_gid[16384]` 不要）。
3. **タイリング（Tiling / Cache Locality & SIMD）: 効果大**
   - `item_bits`（25KB）＋ `acc[10]`（80B）＝ **合計約 25.1KB で完全に L1 キャッシュ（32〜64KB）に常駐**する。
   - 選択率が約 80%（ヒットが大半）なので、ブロック内ループで `item_bits` テスト結果をマスク化し、ブランチレス（あるいは単純分岐＋4x アンロール）で加算すればキャッシュミスも分岐ミスも極小化できる。
   - ※ `RuntimeFilter` がスキャン時に exact 適用される既存経路を残す場合でも、「ビルド側一意 かつ exact RuntimeFilter 適用済み」のメタデータを `TryCollapsedRightGroupedJoin` へ渡せば、Phase B の結合プローブ自体を丸ごとスキップして純粋な単表 `GROUP BY yr` に縮退できる。
4. **インライン化（Inlining）: 効果大**
   - `store_sales` の `item_id`・`yr`・`revenue` の圧縮デコード（`kFor` / `kPaxNativeNumeric` / `ColumnarChunk`）と 25KB ビットセット判定・`acc[yr - yr_min] += revenue` を単一 LLVM 関数へ完全インライン化する。

### 最適化された LLVM-IR を出力するための設計案

B3 で拡張する `TrySmallDimStarDirectTlcsAggregate` / `PaxCompressedJit` の **1 次元版（`n_dims == 1`, `active_cnt >= 2`）** として統一実装するのが最もクリーンかつ保守性が高い（B3 と B5 を同一のフレームワークで解決できる）。

- **ゲート解除・統合ポイント**:
  1. `build_input.cpp:5074` および `analytics_factorized_join.cpp:7383` の下限 `active_cnt >= 3` を **`active_cnt >= 2`（1 次元 + 1 ファクト）** へ拡張し、B3 で提案した「ファクト列 GROUP BY キー（`ss.yr`）」と「Semi-Join 専用次元（1-bit ビットセット、`n_build_aggs == 0` かつ `all_weights_one`）」のサポートを組み合わせる。
  2. Insert ロード（非 TLCS）向けにも、同じ LLVM カーネルを `LSTableStore` チャンクポインタに対して呼び出せるようにする。
- **生成する LLVM-IR ループ骨格（B5 向け・L1 常駐 1 パス融合）**:
  ```llvm
  ; 定数埋め込み: item_min_pk, item_span=200000, yr_min=2010, yr_span=10
  ; %item_bits: ptr noalias readonly (i64*, 25KB L1常駐)
  ; %acc:       ptr noalias (i64[10] or i128[10], 80-160B L1/レジスタ常駐)
  loop:
    %iid  = sub i64 (load i64, ptr %item_col[i]), %item_min_pk
    %in   = icmp ult i64 %iid, %item_span
    br i1 %in, label %bit_test, label %latch
  bit_test:
    %word = load i64, ptr %item_bits[lshr %iid, 6]
    %hit  = trunc i64 (lshr %word, (and %iid, 63)) to i1
    br i1 %hit, label %accum, label %latch
  accum:
    %yr   = sub i64 (load i64, ptr %yr_col[i]), 2010
    %rev  = load i64, ptr %rev_col[i]
    %old  = load i64, ptr %acc[%yr]
    %new  = add i64 %old, %rev
    store i64 %new, ptr %acc[%yr]
    br label %latch
  ```
- **期待効果**:
  - 350 MB の中間マテリアライズ、二重デコード、2.1 MB の 2 段配列ルックアップ、毎行 `Int128` 乗算＋3 本加算をすべて排除し、25 KB L1 常駐ビットセットによる 1 パス走査へ統合できる。
  - SF=100 で `73.5 ms` → **8〜15 ms 級（DuckDB 19.6 ms を上回る水準）** への高速化が見込める。

---

## 横断まとめ・実装優先度ロードマップ

### 全 5 クエリ共通の最重要発見
1. **初回調査（`74ce9a35`）では BigBench B1〜B5 のいずれも LLVM IR を生成・実行しなかった**（`TINYLAMB_JIT_DUMP_DIR` 出力はすべて 0 件、`pax_jit.cpp` 経路もすべてゲート落ちで未発火）。
2. **DuckDB に大きく負けている B4 (14.3x)・B3 (5.4x)・B5 (3.8x) の共通根因は「融合ゲート落ちによる大規模中間マテリアライズ」**:
   - **B4**: `OR` (`filter_disjunctions`) と `COALESCE` (`HasPostAggItem`) で全高速パスが弾かれ、600 万行 × 3 列（不要な文字列列含む）を中間マテリアライズ。
   - **B3**: ファクト列 `ss.yr` の GROUP BY で既存の TLCS Star Join JIT (`TrySmallDimStarDirectTlcsAggregate`) が弾かれ、3 段ハッシュ結合＋計 1,640 万行を中間マテリアライズ。
   - **B5**: `active_cnt >= 3` 制限と `deferred_probe` 非対応により、1,452 万行（350 MB）を中間マテリアライズ＋二重デコード＋冗長プローブ。
3. **DuckDB に勝っている B1 (0.40x)・B2 (0.58x) にも、LLVM-IR による大幅な伸びしろがある**:
   - **B1**: SF=100 の 2M ドメインに対する SoA 2 回 `atomic fetch_add` を、Radix Partitioning（タイリング）＋ AoS 融合＋非アトミック JIT へ置き換えることでさらに高速化可能。
   - **B2**: 2 段配列参照＋毎行文字列/ハッシュ参照＋汎用 `AggSlotState` を、`probe_dict_weight` 事前融合＋プリフェッチ付き定数特化 JIT へ置換可能（特に Insert ロードの 3.5 倍劣化解消に効く）。

### 優先度順アクションプラン

| 優先度 | 状態 | 対象 | 施策（LLVM-IR / ゲート改修） | 主な最適化観点 | SF=100 期待効果 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **P0 (前提)** | **完了** | 全体 | `expression/pax_jit.cpp`（Wave 9b で削除済み）の `CompileModuleO3` に `TINYLAMB_JIT_DUMP_DIR` ダンプ機能を追加 | 可観測性・IR 検証基盤 | IR 生成確認と退行防止の土台 |
| **P1 (最優先)** | **完了** | **B4** | `FusedDictDisjScalarAggChunk` 追加＋`HasPostAggItem` のスキャン分離＋`OR` 辞書事前評価ビットセット化（Insert / Compact 両対応） | ループフュージョン・定数化・ブランチレス SIMD | **309.5 ms → 5〜12 ms**（最大 14x 差を逆転） |
| **P2 (最優先)** | **完了** | **B3 & B5** | `TrySmallDimStarDirectTlcsAggregate` / `TrySmallDimStarDirectLsStoreAggregate` + `PaxCompressedJit` (`pax_star_join_agg`) を **(a) ファクト列 GROUP BY キー対応、(b) `active_cnt >= 2` (1次元) 対応、(c) Semi-Join 専用次元の 1-bit ビットセット化、(d) インメモリ `LSTableStore` (`kFlatI64`) 対応** へ拡張 | ループフュージョン・定数化・L1/L2 タイリング・遅延デコード | **B3: 197.3 ms → 15〜30 ms**<br>**B5: 73.5 ms → 8〜15 ms** |
| **P3** | **完了** | **B1** | `DictGroupAggDirectChunk` + `DictRadixCountChunk` / `DictRadixScatterChunk` / `DictGroupAggPartitionChunk`（Radix Partitioning による L2 タイリング＋16B AoS 融合＋非アトミック化＋`llvm.prefetch`） | タイリング・ループフュージョン・定数化 | SF=100 の L3 スラッシングと atomic 競合を解消（12万ドメインで **3.4x** 改善確認） |
| **P4** | **完了** | **B2** | `CollapsedProbeAggSpec` + `GetCollapsedProbeAggKernel`（`dict_weights` 事前融合＋低基数 GROUP BY 直接配列化＋`@llvm.prefetch.p0`＋マルチ辞書 / `kFlat` 結合キー対応） | 定数化・ループフュージョン・インライン化・プリフェッチ | Compact **1.31x**・Insert **1.45x**（SF=1 確認済；SF=100 の Insert 3.5x 劣化要因も解消） |

---

## 実装・検証結果（P0〜P4 完了）

### P0: `pax_jit.cpp` の `TINYLAMB_JIT_DUMP_DIR` ダンプ対応
- **変更箇所**: `expression/pax_jit.cpp` (`CompileModuleO3`, Wave 9b で削除済み)
- **内容**: `TINYLAMB_JIT_DUMP_DIR` 指定時に、O3 最適化後の LLVM-IR (`.ll`) および ARM64 オブジェクトファイル (`.o`) を `<tag>-<seq>.ll` / `.o` としてダンプする機能を追加。これにより `pax_dict_disj_scalar_agg`・`pax_star_join_agg` の生成 IR を直接検証可能になった。

### P1: B4 向け OR 辞書フィルタ融合スカラ集約 JIT（Insert / Compact 両対応）
- **変更箇所**: `expression/pax_jit.hpp`, `expression/pax_jit.cpp`, `expression/pax_jit_test.cpp`, `executor/detail/typed_stream_aggregate_dict.cpp`, `executor/detail/typed_stream_aggregate.cpp`（注: `typed_stream_aggregate_dict.cpp` は Wave 7 で削除済み）
- **内容**:
  - `PaxCompressedJit::FusedDictDisjScalarAggChunk` を新設し、複数述語の `OR`（`LIKE`・等値等）を辞書事前評価ビットセットへ変換して 1 パスで `COUNT(*)` / `SUM(ad_revenue)` を集計する O3 LLVM-JIT カーネルを実装（`kNarrowDictI64`・`MatchPaxNativeVarCharBlock` を含む）。
  - `COALESCE(SUM(...), 0)` などの post-agg 式をスキャン集約から分離評価できるようにし、`TryDirectDictDisjScalarAggregate` を Insert (`LSTableStore`) および Compact (TLCS default / paged) の両経路へ接続。

### P2: B3・B5 向け Star Join + GROUP BY 融合 JIT（Compact / Insert 両対応）
- **変更箇所**: `expression/pax_jit.hpp`, `expression/pax_jit.cpp`, `expression/pax_jit_test.cpp`, `executor/detail/analytics_factorized_join.hpp`, `executor/detail/analytics_factorized_join.cpp`, `executor/detail/build_input.cpp`（注: `analytics_factorized_join.*` は Wave 7 で削除済み）
- **内容**:
  - `CompressedColRef::Kind::kFlatI64` および `Star2DimAggSpec` の 1 次元対応（`has_dim1`）・ファクト列 GROUP BY キー対応（`has_fact_gkey`, `fact_gkey_same_as_local_range`, `fact_gkey_col/min/span/stride`）・`sum_needs_i128` を追加し、融合カーネル `GetStarJoinAggKernel` (`pax_star_join_agg`) を実装。
  - `TrySmallDimStarDirectTlcsAggregate` と `TrySmallDimStarDirectLsStoreAggregate` を共通実装 `TrySmallDimStarDirectAggregateImpl` へ統合し、`active_cnt >= 2`（1〜5 次元）・INT64/DATE ファクト列 GROUP BY キー・ブロック単位 ZoneMap プルーニングに対応。
  - `build_input.cpp` で統計未生成（`stats->Rows() == 0`）時の `LSTableStore` / `BackingColumnarRowCount` フォールバックとスター中心ファクトの後回しロード順を整備し、Compact (TLCS default / paged) と Insert (`LSTableStore`) の両方で B3・B5 が直接 `pax_star_join_agg` を発火することを確認。

### P3: B1 向け Radix Partitioning + 非アトミック AoS 辞書集約 JIT（Insert 経路）
- **変更箇所**: `expression/pax_jit.hpp`, `expression/pax_jit.cpp`, `expression/pax_jit_test.cpp`, `executor/detail/typed_stream_aggregate_dict.cpp`（注: `typed_stream_aggregate_dict.cpp` は Wave 7 で削除済み）
- **内容**:
  - 16B AoS スロット `DictGroupAggSlot{sum, count}` と 4 つの O3 LLVM-JIT カーネル（`DictGroupAggDirectChunk`, `DictRadixCountChunk`, `DictRadixScatterChunk`, `DictGroupAggPartitionChunk`）を追加。`code_bytes ∈ {1, 2, 4}`・`has_val`・`has_allowed` を定数展開し、`noalias readonly` / `noalias` 属性と 16 行先読み `@llvm.prefetch.p0` を発行（`atomicrmw` 0 件）。
  - `TryDictionaryAggregate` に 2 段階の JIT 経路を接続：
    - **大ドメイン（`domain >= 65536 && workers > 1`、`TINYLAMB_DICT_PARTITION_MIN_DOMAIN` で調整可）**: 2-pass Radix Partitioning（Count → Prefix Sum → 2B ローカルコード Scatter）＋ L2 常駐（≤256 KiB）非アトミック集約へ置換し、従来の `use_shared_atomic`（SoA 2 回 `atomic_ref::fetch_add`）を排除（`QueryMemoryBudget` 超過時は安全にフォールバック）。
    - **小〜中ドメイン（`domain < 65536`）**: 2 本の `PagedDomainAccumulator` の代わりにフラット AoS 配列＋`DictGroupAggDirectChunk` で 1 パス集約。

### P4: B2 向け `CollapsedProbeAgg` 事前融合＋低基数 GROUP BY 直接配列化＋プリフェッチ JIT（Insert / Compact 両対応）
- **変更箇所**: `expression/pax_jit.hpp`, `expression/pax_jit.cpp`, `expression/pax_jit_test.cpp`, `executor/detail/analytics_factorized_join.cpp`（注: `analytics_factorized_join.cpp` は Wave 7 で削除済み）
- **内容**:
  - 64B キャッシュライン境界の `CollapsedProbeAggSlot`（`count_star`, `agg_count`, `sum_i128`, `pos_i128`, `neg_i128`）と、O3 LLVM-JIT カーネル `GetCollapsedProbeAggKernel` / `CollapsedProbeAggChunk`（`pax_collapsed_probe_agg`）を新設。全入力ポインタに `noalias readonly`・出力 `slots` に `noalias` を付与し、`dict_weights[join_codes[i + prefetch_dist]]` の `@llvm.prefetch.p0`、`weight == 0` 早期スキップ、低基数 GROUP BY 直接配列化（複数辞書時は `group_remap`）、FoR/Flat/Dict/Const 値デコード、分岐なし `@llvm.smax.i128` / `@llvm.smin.i128` 桁溢れ検知累積を実装。
  - `TryCollapsedRightGroupedJoin` に接続し、Insert（単一/複数チャンク辞書それぞれの `dict_weights` 並列事前融合）および Compact/TLCS（`kFlat` VarChar 結合キーを L1 常駐 `flat_sids` 経由で `collapsed_cnt` へ接続）の両経路で `pax_collapsed_probe_agg` が発火するよう統合（`TINYLAMB_DISABLE_COLLAPSED_PROBE_JIT=1` で A/B 比較可）。

### SF=1 & 高カーディナリティ検証結果サマリ（Apple Silicon arm64）

| クエリ | ストレージ経路 | 変更前（Warm / Baseline） | 変更後（Warm） | `scan_rows` / `aggregate_ms` 変化 | `scan_values_decoded` 変化 | 発火カーネル・結果一致 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **B4** | Insert (`bb`) | `~1.0+ ms`（全行マテリアライズ） | **`0.124–0.210 ms`** | `scan_rows: 150,000 → 0` | `450,000 → 0` (**-100%**) | `FusedDictDisjScalarAggChunk` / `[60063, 4352870]` 一致 |
| **B4** | Compact (`bb_compact`) | `1.087 ms`（paged `1.778 ms`） | **`0.296–0.333 ms`**（paged `0.337–0.430 ms`） | `scan_output_rows: 60,063 → 0` | `450,000 → 0` (**-100%**) | `FusedDictDisjScalarAggChunk` / `[60063, 4352870]` 一致 |
| **B3** | Compact (`bb_compact`) | `15.76 ms`（cold） | **`0.535–0.640 ms`**（paged `0.625 ms`） | `scan_rows: 61,182 → 5,280` | `290,070 → 10,560` (**-96.4%**) | `direct_tlcs_star_jit` (`dims=3`, `groups=120`) / 全 120 行一致 |
| **B3** | Insert (`bb`) | `2.15–2.30 ms` | **`0.502–0.582 ms`** | `scan_rows: 113,459 → 5,280` | `551,455 → 10,560` (**-98.1%**) | `direct_ls_store_star_jit` (`dims=3`, `groups=120`, `query pool 5.2MB → 75KB`) / 全 120 行一致 |
| **B5** | Compact (`bb_compact`) | `0.989 ms` | **`0.231–0.295 ms`**（paged `0.309 ms`） | `scan_rows: 146,496 → 1,588` | `437,900 → 3,176` (**-99.3%**) | `direct_tlcs_star_jit` (`dims=1`, `groups=10`) / 全 10 行一致 |
| **B5** | Insert (`bb`) | `0.505 ms` | **`0.263–0.350 ms`** | `scan_rows: 146,496 → 1,588` | `437,900 → 3,176` (**-99.3%**) | `direct_ls_store_star_jit` (`dims=1`, `groups=10`) / 全 10 行一致 |
| **B1** | Insert (`bb`, SF=1 / 19.6k dom) | `2.79–3.04 ms` (`agg 0.834 ms`) | **`2.47–2.59 ms`** (`agg 0.487 ms`, **1.71x**)<br>Radix強制: `2.53–2.66 ms` (`agg 0.579 ms`) | `aggregate_ms: 0.834 → 0.487 ms` | `0 → 0` | `pax_dict_group_agg` / `pax_dict_part_agg` / 全 19,646 行一致 |
| **B1 相当** | Insert (合成 600k 行 / 120k dom) | `6.93–8.73 ms` (`agg 7.84 ms`, Shared Atomic) | **`2.29–2.36 ms`** (`agg 2.29 ms`, **3.4x**) | `aggregate_ms: 7.84 → 2.29 ms` | `0 → 0` (`partitioned_dictionary_aggregations=1`) | `pax_dict_radix_{count,scatter}` + `pax_dict_part_agg` / Top-20 完全一致 |
| **B2** | Insert (`bb`, SF=1) | `0.996–1.055 ms`（中央値 `1.019 ms`） | **`0.669–0.716 ms`**（中央値 `0.705 ms`, **1.45x**） | Phase B 集約（ハッシュ＋汎用ループ除去） | `grouped_join_fusions=1` | `pax_collapsed_probe_agg` / 全 5 カ国完全一致 |
| **B2** | Compact (`bb_compact`, SF=1) | `1.170–1.230 ms`（中央値 `1.197 ms`） | **`0.890–0.913 ms`**（中央値 `0.912 ms`, **1.31x**） | Phase B 集約（`pack7_map`＋汎用ループ除去） | `grouped_join_fusions=1` | `pax_collapsed_probe_agg` / 全 5 カ国完全一致 |

- **単体・結合テスト**: `pax_jit_test` **51/51 PASSED**、`fused_grouped_join_test` **111/111 PASSED**。
- **IR ダンプ確認**: `TINYLAMB_JIT_DUMP_DIR` で B3/B5 (`pax_star_join_agg`), B1 Direct (`pax_dict_group_agg-0.ll`, 3.7 KB / `.o` 528 B), B1 Radix (`pax_dict_radix_count-0.ll`, `pax_dict_radix_scatter-1.ll`, `pax_dict_part_agg-2.ll`), B2 (`pax_collapsed_probe_agg-0.ll`, 8.3 KB / `.o` 912 B) の O3 IR・オブジェクト出力を確認済み。
