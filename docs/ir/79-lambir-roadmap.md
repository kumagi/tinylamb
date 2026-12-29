# 79. LambIR 実装ロードマップ

**現在地は統合改善プラン Phase 6 完了（`g6-base`、コード `9a97cd1ae`）および Round 7 ゲート通過（`opt/unified-v3` `1c44a2a1b`、CTest `8,948/8,949` 成功・1 スキップ・0 失敗、`check_wiring --phase 5 --strict-stale: 0`［21 ヘッダ / 1,199 シンボル］）を基準点とする Scale-Up Phase 0〜4 コード完了（`07317c5d1`、`0f7508bd` R1 レビュー待ち、§3.3）である。** 以下、先行 Phase 6 記録（`g5-base` = `3d7c9a8bb` から +200 コミット / `g4-base` = `84d18c6e0` から +218 コミット / `g3-base` = `141c48e7` から +319 コミット / `g2-base` = `3bbaa6cb` から +447 コミット / `g1-base` = `4b5f5a8f` から +537 コミット / `g0-base` = `52f57cf6` から +675 コミット / `wave-f-base` = `7c4cde52` から +789 コミット / `539194fc0` から +1,251 コミット、G6 cycle 3 最終 PASS — `check_wiring --phase 5: 0`［21 ヘッダ / 1,078 シンボル］・CTest デルタ `1,603/1,603` + `824/824`・ASan/UBSan/LSan 0 エラー・`optimizer_probes [G5]` `53/53`・`frontier_bench [G4+G5]` `14/14 ok|YES`・`p6_stress_bench` `37/37`・`bench_gate` 3/3 PASS 対 `base`/`wave-f`/`G5`［`0.7827x`/`0.8003x`/`0.9734x`］・`ooc_spill` plain `32M` `0/5 → 5/5`・`probe_s10 q7_tpch@8T` `9.25 → 2.71 ms`・`tpcds q6` 回復 `2.70/3.10 ms`・ファザー 5/5［30 分 `sql_ooc_fuzz` 395 セッション / 0 findings］＋C3 再ファザー 3/3 クリーン、§2.9）。 先行する Phase 5（`g5-base` = `3d7c9a8bb`、コード `2794c16b0`、§2.8）・Phase 4（`g4-base` = `84d18c6e0`、コード `86fe736b0`、§2.7）・Phase 3（`g3-base` = `141c48e7`、コード `e7f9b267`、§2.6）・Phase 2（`g2-base` = `3bbaa6cb`、コード `9294b6c9`、§2.5）・Phase 1（`f1a74574`、`g0-base` = `52f57cf6` から +133 コミット、G1 cycle 2 最終 PASS、§2.4）・Phase 0（`ea462b5f`、`wave-f-base` = `7c4cde52` から +109 コミット / `539194fc0` から +571 コミット、G0 cycle 2 最終 PASS、§2.3）・Wave F / F.2（`59ca58dc`、§2.2）では、TPC-DS `total@1T` **1,929.4 ms** を達成した一方、監査基準（`cc70ee27`）で本番 C++ が `328,832 → 381,910` 物理行へ増えた（`strict` 集計では `539194fc0` `309,932` → `wave-f-base` `367,707` 物理行）のに対し `bench_gate` 対 `539194fc0` は Wave E `0.9932x`・Wave F `0.9918x` に留まっていた。2026-12-22 の 3 領域合同監査（Cascades / LambIR / LLVM-JIT）を受け、[77](77-optimization-rules.md) を 127 原子規則へ改訂して **Phase 0〜5（自動ハードゲート `G0–G5` 駆動、§3.2）** を完了した。続く 2026-12-28 の Scale-Up Phase 0 改訂では、[77](77-optimization-rules.md) を **134 原子規則（既存 127＋新規 7［`E21, E22, K16, K17, L25, L26, M13`］、予約親 10 不変）・16 直交パス**へ拡張し、SF=10/30 常駐逆転解消と 2/4 GiB 代理 OOC 攻略の **Scale-Up Phase 0〜4（§3.3）** を追加した。`BytecodeProgram`（VM）は Phase 3（`3-J`、`W2.3`、`bfeb7a68`）で完全撤去済み（LLVM-OFF 第一級サポート維持、Q11=A）。`koguma` はオフラインかつ DuckDB/Lean/TLC/RE2/gRPC 未導入のため、該当検証は別ホスト（Thunder）残課題（§5）として明確に分離する。

実装順と進捗はこの文書で管理する。[73](73-execution-contract.md) は現行の実行契約、[74](74-lambir.md) は全体設計と P 番号別の受入条件、[75](75-distributed.md) は分散設計、[76](76-lambir-proposal.md) は単機 OOC・HTAP の提案記録。[77](77-optimization-rules.md) に適用条件、[78](78-verification.md) に検証方法を置く。旧四段階の順序は以下の六つの Wave に置き換える。

## 1. 完了の判定

- **性能**。同じ入力・スレッド数・予算でキャッシュを温め、純実行時間 `exec_ms` を主指標にする。初回の計画・JIT は別掲し、反復中に発生した再計画・再コンパイルの待ちは含める。1T と多スレッド、変更前後の A/B と DuckDB 比較を分ける。
- **規模**。SF=1 の 12 スイートを固定し、SF=10、100 と進める。固定サイズの負荷は別掲する。**SF=100 の比較対象全問で結果が一致し、その一問ごとに DuckDB より速くなるまで SF=300 は実行しない。** 欠測・未完走・同率は勝ちに数えない。SF=3000 はその後の容量・混載目標。小さな予算での強制退避・復旧試験は W0 から行う。
- **正しさ**。全経路で値・重複・要求された順序・NULL・エラー・可視性を比較する。行数一致だけで合格にしない。意味保存の証明が必要な規則には Lean、並行状態の変更には TLA+ と TLC、両方に触れる場合は両方を要求する。純粋な配置・先読みの変更は安全条件を確認して実測する。
- **採用**。表の各行が独立にレビューできる作業単位。依存先の契約と反例が揃った部分から並行着手できる。各行に差分試験、負荷試験、該当する証明・モデル、削除した旧処理、コミットと測定記録を追記して完了とする。効果が出なかった任意候補は棄却理由を残し、試作を撤去する。必須の意味・安全性・統合条件は棄却できない。

## 2. 出発点

[既存測定](../../BenchmarkHistory.md)の TPC-H SF=1、`1cf27d61`、DuckDB 1.5.5 との比較。22 問の値は許容差付き多重集合で一致。順序の検証は別途必要で、現 HEAD の成績としては扱わない。

| 並列度 | TinyLamb 合計 ms | DuckDB 合計 ms | TinyLamb 勝数 | 時間比の幾何平均（小さいほど速い） |
|---|---:|---:|---:|---:|
| 1T | 1680.45 | 1560.92 | 3/22 | 1.468 |
| 8T | 324.76 | 360.02 | 7/22 | 1.0577 |

8T は Q21 を除くと 292.75 対 245.64 ms。総和の逆転だけでは達成にならない。過去の 12 スイート 213 問の記録は版・条件が異なる。W0 で対象 SQL、入力、比較器、実行順、反復数、CPU、メモリ枠、両エンジンの版を固定し直す。

[74 §10](74-lambir.md) の P0a〜P6 の進捗を引き継ぐ。既存の入力検証・編集、順序伝播、状態公開、圧縮入力、ステージ JIT は再利用する。JIT ステージ数から式の完全対応は判定できない。`batch_expression.cpp` のコンパイル、述語・リテラルを含む通常実行の残存経路を W2 で追う。

### 2.1 Wave A（Step 0）実測記録（2026-12-21、`539194fc0` → `56b4afab`）

オフラインホスト `koguma`（48C Intel Xeon @ 2.60 GHz、JIT `target-cpu="icelake-server"`、117.91 GiB RAM）で、同一ツールチェーン（`RelWithDebInfo`、Ninja、`clang-23` 23.1.6、`LLVM 23.1.6`、`ld.bfd`、`TINYLAMB_ALLOCATOR=system`、`TINYLAMB_ENABLE_PAX_AVX2=ON`）により `539194fc0` と `56b4afab`（87 コミット）を静穏時にペア比較した。詳細ログは [BenchmarkHistory.md](../../BenchmarkHistory.md) の 2026-12-21 Wave A 記録と対になる。

#### 正しさ・静的ゲート

- **7 静的 lint（`56b4afab`）**: 7/7 終了コード 0 — `scripts/check_layering.py`（13/13）、`scripts/check_ooc_invariants.py --strict-stale`（10 箇所 / 6 エントリ）、`scripts/check_perf_antipatterns.py --strict-stale`（20 / 11）、`scripts/check_code_budget.py --strict-stale`（凍結 1 ファイル、17/17 行）、`scripts/check_docs_links.py`（322 ファイル、破損 0）、`scripts/check_lean_refs.py`（70 件、エラー 0）、`scripts/check_tlaplus.py`（16 モジュール、92 構成）。`scripts/` 配下の単体試験（`ac5be378`）は 117/117 成功。
- **LLVM 有効 非 scale CTest（`56b4afab`、`-LE scale -j32`、9 個の `TINYLAMB_*_REGRESSION_DIR` 未設定）**: **7,129 件中 7,128 件成功、1 件スキップ（`SqlSessionFuzzer.RepeatSeedForNondeterministicBugs`）、失敗 0 件**（351.12 秒、`scale` 3 件除外、リプレイ 133/133 成功）。
- **オフラインプローブ（`56b4afab`）**: OR 同値性 7/7、`EXPLAIN PIPELINE` 12/12（＋`sql_session` 6/6）、`CeFeedbackCache` 10/10（DML 後失効含む）、TPC-DS 94/94（ベース比の行数差 0、ステージ差分 27/94、`ac5be378` 比 0/94）、`scan_filter_agg` の `granted=0B`（`ac5be378` は `262,144 B`）、Cascades `step budget exhausted` 警告 13 → 8。
- **LLVM 無効ビルド（`ac5be378`、`-DTINYLAMB_ENABLE_LLVM_JIT=OFF`）**: 関連 9/9 テストバイナリ成功（1,014 件成功、100 件スキップ、失敗 0 件）。
- **オラクル・ファザー**:
  - `ooc_fuzz.py`（`ac5be378`、8 並列、`TINYLAMB_MAX_THREADS=4`、5 分）: 終了コード 0、検出 0（97 セッション / 320 秒、29,486 文、13,794 検査、差分クエリ 2,718 件 / 4,277 バリアント、`pure_pipeline_queries` 456/456、退避 392 件、`spill_bytes = 2,078,953,491 B`、疑似クラッシュ 196 / 再オープン 148）。
  - `sql_oracle_fuzzer_libfuzzer`（`ac5be378`、180 秒、UBSan+bounds、seed `20261221`）: 終了コード 0、13 回 / 192 秒、検出 0。
  - `expr_oracle_fuzzer_libfuzzer`（`ac5be378`、180 秒、UBSan+bounds、seed `20261221`）: 終了コード 0、453 回 / 185 秒、検出 0。
  - `rule_fuzzer`（`56b4afab`、120 秒、4 スレッド、`TINYLAMB_MAX_THREADS=2`、seed `20261221`）: 終了コード 0、123 秒、227 反復、失敗 0。

#### LLVM 23.1.6 JIT IR 構造比較（`539194fc0` vs `ac5be378`）

`TINYLAMB_JIT_DUMP_DIR` で `jit_test`＋`tinylamb_expression_jit_benchmark`＋`sql_session` から採取した（`539194fc0` は `default<O3>` で 825 組、`ac5be378` は `default<O2>` で 879 組）。`ac5be378..56b4afab` は `expression/` の JIT 実装を変更しておらず、`jit_test` バイナリはバイト同一（SHA-256 先頭 `2172d1a6ad51`）。`nocapture` 行は LLVM ≤20 の `nocapture` と LLVM 21+ の `captures(none)` の合算。

| モジュール種別 | 指標 | `539194fc0`（`.pre.ll` / `.ll`） | `ac5be378`（`.pre.ll` / `.ll`） | 変化・根拠となる規則 |
|---|---|---:|---:|---|
| `tinylamb_batch` | files | 21 / 21 | **0 / 0** | `M5` Tier C0（LLVM 生成・8 MiB キャッシュ撤去） |
| `tinylamb_scalar_stage` | files | 682 / 682 | 760 / 760 | `jit_test` 754 + `sql_session` 5 + `jit_bench` 1 |
| 〃 | `inttoptr`（うち `call`） | 780 (606) / 606 (606) | **0 (0) / 0 (0)** | `M2` + `M6`（ORC `absoluteSymbols`・レジスタ返却） |
| 〃 | `noalias` | 682 / 692 | **2,933 / 2,856** | `M2`（内側関数展開・出力 `noalias`） |
| 〃 | `readonly` | 2,434 / 2,434 | **6,163 / 6,158** | `M2`（入力 `readonly`・記述子外出し） |
| 〃 | `nocapture` / `captures(none)` | 0 / 2,877 | **8,929 / 8,903** | `M2`（版差は `expression/jit_runtime.hpp` に隔離） |
| 〃 | `!prof` | 0 / 22 | **1,304 / 827** | `M7`（LLVM 23 は `.ll` に合成するため `.pre.ll` で検査） |
| 〃 | `VectorType` / `vec_files`（合算） | 0 (0) / 910 (**8/682 = 1.2%**) | 0 (0) / **43,984 (199/760 = 26.2%)** | `M2` + `S6`（内訳: `jit_test` 8/676 → 197/754 = 26.1%［`ovf` 2/68→30/69、`noovf` 6/608→167/685］、`sql_session` 0/5 → 2/5［5/5 合法・3/5 コスト見送り］、`jit_bench` 0/1 → 0/1） |
| 〃 | `with.overflow`（`sdiv..urem`） | 466 (189) / 501 (169) | 468 (191) / 859 (329) | **残課題** → Step 2 `E2a–b`・`C8`+`E4` |
| 〃 | `fast_math_flags` | 0 / 0 | **0 / 0** | 厳密 FP 契約を維持 |
| `tinylamb_group_agg` | files | 18 / 18 | 17 / 17 | `jit_test` 13 + `sql_session` 4 |
| 〃 | `inttoptr`（うち `call`） | 14 (7) / 14 (7) | **0 (0) / 0 (0)** | `M2`（全体 `inttoptr` は 794 / 620 → 0 / 0） |
| 〃 | `noalias` / `readonly` / `captures(none)`（`.pre.ll`） | 0 / 54 / 0 | **67 / 172 / 246** | `M2` |
| 〃 | `!prof`（`.pre.ll`） / `vec_files`（`.ll`） | 0 / 0 | **31 / 0 (0/17)** | **残課題** → Step 2 `L9`+`K5a–b`+`M1` |
| `tinylamb_probe` | files | 12 / 12 | 10 / 10 | 未使用 `PackedBucket` 削除 |
| 〃 | `noalias` / `readonly` / `captures(none)`（`.pre.ll`） | 0 / 0 / 0 | **16 / 74 / 90** | `M2` |
| 〃 | `llvm.prefetch` / `!prof`（`.pre.ll`） | 0 / 0 | **20 / 32** | `L7`（Group Prefetch、4/4 `tinylamb_probe_batch`）+ `M7` |
| `tinylamb_branchless_bc` | `vec_files`（`.ll`） | 87/92 (94.6%) | 87/92 (94.6%) | 参考: LLVM 19.1.7 では `ovf` 0/32、LLVM 23.1.6 では 32/32。Step 2 で吸収後撤去 |

`opt-23` の remarks（`scalar_stage` 代表抽出: `539194fc0` は `default<O3>`・20/682、`ac5be378` は `default<O2>`・20/760）では `vectorized loop` が 1× → 13×（`4x4`×8、`4x1`×5）へ増えた一方、`ac5be378` の未ベクトル化の主因は `call instruction cannot be vectorized`（16×）、`Control flow cannot be substituted for a select`（12×）、`Cannot vectorize early exit loop with complex writes to memory`（12×）、`instruction cannot be vectorized`（12×）、`loop control flow is not understood`（10×）であり、Step 1（`U3`・脱 postorder）と Step 2（`M1`・`L1–L4`・`L9`・`K5b`）を前倒しする根拠となる。

#### 静穏時ペア A/B（`scripts/roadmap_bench.py`、`cand / base`、`< 1.000x` が高速）

全レーン完走、**行数・ダイジェスト差分 0 件**。

| レーン | 合計 ms（base → cand、比） | Geo | Med | p90 | 勝数 | Drop-1 geo | Peak RSS MiB |
|---|---|---:|---:|---:|---:|---:|---|
| `sql_session@1T`（500k） | 176.36 → 169.62（`0.962x`） | `0.977x` | `0.996x` | `1.022x` | 3/6 | `0.993x` | 169.7 → 170.0 |
| `sql_session@8T`（500k） | 37.53 → 35.38（`0.943x`） | `0.960x` | `0.977x` | `1.065x` | 3/6 | `0.986x` | 202.0 → 205.0 |
| `sql_micro@1T`（100k） | 1495.44 → 1419.15（`0.949x`） | `0.946x` | `0.937x` | `1.044x` | 5/6 | `0.958x` | — |
| `sql_micro@8T`（100k） | 1415.83 → 1408.79（`0.995x`） | `0.992x` | `0.980x` | `1.063x` | 5/6 | `0.998x` | — |
| `ooc_sql@512M`（100k, 8T） | 726.72 → 722.02（`0.994x`） | `0.988x` | `0.980x` | `1.056x` | 2/3 | `1.017x` | 129.0 → 128.4 |
| `ooc_sql@1G`（初回 5 回） | 726.33 → 891.32（`1.227x`） | `1.162x` | `0.984x` | `1.639x` | 2/3 | `1.270x` | 128.2 → 129.8 |
| `ooc_sql@1G`（再計測 7 回） | 731.68 → 705.72（`0.965x`） | `0.960x` | `0.945x` | `1.019x` | 2/3 | — | 128.7 → 129.7 |
| `ooc_spill@32M/8M`（500k） | 3976.80 → 3954.79（`0.995x`） | `0.996x` | `0.994x` | `1.006x` | 3/5 | `0.998x` | 195.5 → 200.7 |
| `ooc_spill@64M/8M`（500k） | 3965.56 → 3929.14（`0.991x`） | `0.993x` | `0.991x` | `1.020x` | 4/5 | `0.998x` | 197.9 → 199.9 |
| `tpcds@1T` exec（best/4） | 982.20 → 1037.90（`1.057x`） | `0.991x` | `0.974x` | `1.059x` | 53/94 | `0.998x` | 392.5 → 392.1 |
| `tpcds@1T` warm-med exec | 997.31 → 1051.60（`1.054x`） | `0.980x` | `0.965x` | `1.063x` | 63/94 | `0.987x` | — |
| `tpcds@8T` exec（best/4） | 814.20 → 781.20（`0.960x`） | `0.982x` | `0.978x` | `1.071x` | 51/94 | `0.986x` | 453.8 → 427.2 |
| `tpcds@8T` warm-med exec | 837.64 → 801.18（`0.957x`） | `0.989x` | `0.966x` | `1.069x` | 59/94 | `0.994x` | — |

- **1T→8T スケーリング（`sql_session`）**: geo `5.21x → 5.30x`（効率 `65.1% → 66.3%`）、合計 `4.70x → 4.79x`。
- **退避量・メモリ監査**: `ooc_spill` は `32M/8M` で `368,410,367 → 368,407,242 B`、`64M/8M` で `368,296,307 → 368,406,026 B`（ともに `1.00x`）。`ooc_measure`（`after_query`）は `total_peak` が両予算とも `54.28 → 43.98 MiB`、未追跡 RSS は `512M` `126.37 → 126.13 MiB`、`1G` `126.31 → 127.70 MiB`。
- **TPC-DS total / plan（best/4）**: total は 1T `2954.0 → 3176.2 ms`（`1.075x`、geo `1.050x`）、8T `2819.6 → 2951.3 ms`（`1.047x`、geo `1.038x`）。`plan_ms` は 1T `1971.6 → 2139.0 ms`（`1.085x`、geo `1.209x`）、8T `2004.9 → 2169.8 ms`（`1.082x`、geo `1.205x`）。
- **`scripts/bench_gate.py`（閾値 10%、初回計測）**: 集計は `rc=1`（11/12 合格、geo `0.9988x`、med `0.9893x`；唯一の不合格 `ooc_sql_1g_geomean_ms` は `join_star_4way` の二峰性ノイズで、7 回再計測では `274.39 → 279.53 ms` = `1.019x`、geo `0.960x` で解消）。クエリ別は `rc=1`（216/228 合格、geo `0.9869x`、med `0.9824x`；12 件不合格: `ooc_sql_1g_join_star_4way`、`tpcds_1t_exec_{q13,q27,q48,q84,q85,q86}`、`tpcds_8t_exec_{q13,q42,q48,q84,q93}`）。
- **オフライン OR 結合プローブ（`--scale 10`、200k `lineitem` / 20k `part`、全 4 問ダイジェスト一致）**: `q7_tpch` は 1T `11.27 → 4.09 ms`（`0.363x`、2.75 倍高速；`plan_ms` `89.60 → 45.14`）、8T `5.97 → 2.37 ms`（`0.397x`、2.52 倍高速；`plan_ms` `98.50 → 44.70`）と改善した一方、`q19` 系は下記 1 の通り退行した。

#### 検出された 3 件の実性能課題（未解消・後続修正へ引継ぎ）

1. **OR 包絡押し下げによる走査フィルタ `exec_ms` 退行**:
   - オフラインプローブで `q19_tpch` が 1T `15.96 → 54.57 ms`（`3.42x`）・8T `5.93 → 27.62 ms`（`4.66x`）、`q19_std_no_outer_eq` が 1T `15.71 → 54.51 ms`（`3.47x`）・8T `5.64 → 27.51 ms`（`4.88x`）、`or_join_mixed_ranges` が 1T `35.69 → 40.71 ms`（`1.14x`）・8T `10.50 → 19.29 ms`（`1.84x`）。結合行数は削減された（`build` `20,000 → 975`、`probe` `26,666 → 1,176`、`granted` `23.0 → 1.4 MB`、`lamb_select_jit_batches` `0 → 532`）が、押し下げた選言 `worker-filter` を RPT 構築と `HashBuildLeft` の両方で二重評価し、1 モーセルの `part`（20k 行）が 1T で `10.90 + 10.84 ms`（約 540 ns/行）かかり 8T でも直列化している。
   - TPC-DS（ともに `lamb_select_jit_batches=0`）でも `q13` が 1T `5.2 → 45.0 ms`（`8.65x`）・8T `2.4 → 8.0 ms`（`3.33x`）、`q48` が 1T `4.7 → 47.5 ms`（`10.11x`）・8T `2.3 → 8.2 ms`（`3.57x`）と退行した（初回 `plan_ms` は `q13` `502.9 → 340.0 ms`、`q48` `400.2 → 241.2 ms` に短縮）。`q13`・`q48` を除く `tpcds` `exec_ms` 合計は 1T `972.3 → 945.4 ms`（`0.972x`）、8T `809.5 → 765.0 ms`（`0.945x`）。小幅な 10% 超の退行として `q84`（1T `2.6→3.4`、8T `2.7→3.3`）、`q86`（1T `6.0→6.8`）、`q85`（1T `4.5→5.0`）、`q27`（1T `1.8→2.0`）、`q93`（8T `1.1→1.7`）、`q42`（8T `0.5→0.6`）も残る（主な改善は 1T `q23a` `23.0→11.8`、8T `q78` `30.5→19.9`）。
2. **TPC-DS `q4` / `q11` / `q74` の温間 `plan_ms` 退行（および `q18`）**: `year_total` `UNION ALL` CTE を持つ 3 問が 2〜4 回目でサブミリ秒のキャッシュ計画に当たらなくなり、1T で `q4` `0.8 → 127.2 ms`（`159x`）、`q11` `0.5 → 26.0 ms`（`52x`）、`q74` `0.5 → 27.1 ms`（`54x`）、8T でも `129.1` / `27.0` / `28.2 ms` へ増加した（8T `exec_ms` は 3 問とも改善）。`q18` も `483.9 → 644.2 ms`（`+160.3 ms`、`q72` の `303.5 → 144.7 ms` とほぼ相殺）。`q4`/`q11`/`q74` を除く `plan_ms` 合計は 1T `1969.8 → 1958.7 ms`（`0.994x`）、8T `2003.1 → 1985.5 ms`（`0.991x`）。
3. **`tinylamb_expression_jit_benchmark` の `warm_filter_ms` 増加**（CPU 0 固定、3 回交互実行の中央値）: `compile_ms` は 100k `23.87 → 13.85 ms`（`-42.0%`）・1M `23.84 → 13.78 ms`（`-42.2%`）へ短縮した一方、`warm_filter_ms` は 100k `0.2733 → 0.3044 ms`（`+11.4%`）・1M `2.7706 → 3.0313 ms`（`+9.4%`）増加した。後続の IR 切り分けにより主因は `O3 → O2` ではなく、`M2` の 10 引数 `tinylamb_scalar_stage_inner` に付けた `noinline`（4 引数がスタック渡しとなりフラットループで毎行のスタックリロードが増加）と判明し、`InnerArgBuilder::EmitTrampoline` の `NoInline` を `AlwaysInline` へ置き換え（Tier A 先頭に `always-inline` 追加、インライン化で `noalias` 引数を `!noalias` メタデータへ降格）して対処した。

### 2.2 Wave F / F.2 実測記録（2026-12-22、`59ca58dc`）

`opt/unified-v3` HEAD **`59ca58dc`**（`539194fc0` から 460 コミット、Wave E `d0c9c332` から 34 コミット、非 `c2y-extensions` 警告 8 件）のゲート結果。Phase 3 ファザー 5 種はすべて `rc=0`・検出 0 で完了した（`rule_fuzzer` 195 反復、`sql_oracle` `cov=83,150`、`expr_oracle` `cov=43,119`、`griffin` `cov=73,558`、30 分 `ooc_fuzz.py` 460 セッション / 182,977 文 / 9.92 GiB スピル / 969 クラッシュ / 709 再オープン）。

#### 正しさ・ゲート・パリティ

- **ビルド・テスト**: `clang-23` / LLVM 23.1.6 / `ccache` / `ld.bfd`（146 秒、8/8 バイナリをアーカイブ）。非 scale CTest（`-LE scale -j32`, 357.73 秒）**7,484 件成功、1 件スキップ（`RepeatSeedForNondeterministicBugs`）、0 件失敗、0 件タイムアウト / 7,485**。Tier A/D 成功（`138+8+32` / `+308`）。
- **LLVM 無効ビルド（`build-nollvm/`）**: **10/10 rc=0**（`NOLLVM_HAS_LLVM_COUNT=0`、`libLLVM` 非リンク）。内訳: `jit_test` 51、`stage_opt` 19、`tile_builtin` 6、`exact_sum` 8、`differential` 30、`bytecode` 69、`high_ir` 307、`p3a` 115、`p3b` 209、`data_chunk` 83。
- **`ce_bench`（`--rows 4000` vs Wave E）**: **42/42 不変、差分 0**（root q-error geo `1.34 → 1.34` (`1.000x`)、nodes `1.36 → 1.36` (`1.000x`)）。
- **静穏時 4 比較（`base` / `wave-d` / `wave-e` / `cand`、`loadavg 9.62 → 4.56`、全 4 バイナリ・6 レーン差分 0）**:
  - `bench_gate --threshold-pct 10`（12/12 集計）: **`vs_base` PASS**（`geo=0.9918x`, `med=1.0185x`）、**`vs_wave_d` PASS**（`geo=0.9872x`, `med=0.9957x`）、**`vs_wave_e` PASS**（`geo=1.0077x`, `med=1.0057x`）。`bench_gate_all`（228 指標）vs Wave E: `geo=0.9898x`, `med=1.0000x`。
  - **`tpcds_total@1T / 8T`**: **`1,929.4 / 1,931.3 ms`**（base 比 `0.6260x / 0.6570x`、Wave D 比 `0.9673x / 0.9938x`、Wave E 比 `0.9204x / 0.9238x` — **`@1T` 新記録**）。
  - **`tpcds_plan@1T / 8T`**: **`1,013.5 / 1,097.5 ms`**（base 比 `0.4929x / 0.5270x`、Wave D 比 `0.9447x / 0.9989x`、Wave E 比 `0.8626x / 0.8671x` — **新記録**）。
  - **`tpcds_exec@1T / 8T`**: **`915.9 / 834.1 ms`**（base 比 `0.8930x / 0.9742x`、`geo=0.9027x / 0.9459x`、`@1T` 63/94 勝）。`tpcds` RSS **`428.9 / 481.5 MiB`**（Wave D 比 `-41.3 / -50.9 MiB`）。
  - **`sql_session@1T / 8T`**: **`184.56 / 39.46 ms`**（Wave D 比 `0.8596x / 0.8944x`、Wave E 比 `0.9947x / 1.0101x`）。`ooc_spill`: `32M/8M` `4,291.6 ms`（`374.6 MB`）/ `64M/8M` `4,266.8 ms`（`368.2 MB`）、RSS `204.3 / 207.3 MiB`。`jit_bench`（CPU 0）: `100k` `0.1338 / 12.55 ms`、`1M` `1.5000 / 12.98 ms`。`probe_s10 q7_tpch`: `4.30 / 2.51 ms`。`Q6`: `1.168 / 0.356 ms`。
  - **K8 `CompactState` 退行回復（`c76f94bf` → `59ca58dc`）**: `q2@1T` `94.1 → 25.7 ms`（`@8T` `25.3 ms`）、`q43` `3.0 → 1.0 / 1.1 → 0.7 ms`、`q12` `1.4 / 1.2`、`q20` `1.4 / 1.2`、`q98` `1.5 / 1.3`、`q86` `8.4 → 6.9 / 4.9 → 4.1`、`q70` `11.5 → 9.1 / 4.8`、`q83` `4.8 → 4.0 / 5.1 → 4.2`。

#### Wave F / F.2 着地項目

| 項目 | コミット | 概要・既知の制限 |
|---|---|---|
| `R4a` 単一 `kReduce` | `71423d8f`, `ba1d1253` | `OocSingletonReduceSink` で `upper_bound <= 1` のグループ化・ハッシュを省略（EOF まで排出・`input_rows=` 出力） |
| `R8a` / `R8b` | `1ed89e4f`, `aeffc829` | 互換ソート・境界共有（Window）、整列済み `DISTINCT ON` 葉の grant 課金 Top1 ハッシュ縮約 |
| `C3–C5` PAX 接続 | `3087763d` | `pipeline_ops.cpp` に接続（`AllVisible` のみ、`kAlp` 整数和代用なし、`kFsst` は空文字判定のみ） |
| 拡張 RF/RPT | `07c0d7d3`, `98a45ab2`, `ec16b20c` | `est_ndv` Bloom サイズ決定＋`kDouble`/`kBytes`/`kTimestamp`/`kDatetime`/`kInterval`/`kTime` 対応（`kNumeric` 除外、`allow_extended_key_types = true`） |
| `EagerAggOverJoin` `SUM`/`AVG` | `7ee2c674`–`6df066e1` | `UINT64` 符号なし和、`Int128` 内部和、`ExactF64Sum::TryAddScaled` / `MergeScaled`、`PartialAggMode`（`CloneAggregate` は `f81323a3` で修正） |
| `VECTOR_SEARCH` 葉化 | `e47ad856`, `93ae7750`, `5328b46b` | `LIMIT 0` 保持＋汎用派生スキャン葉化（厳密 `ORDER BY COSINE_DISTANCE LIMIT k` を HNSW ANN へ自動置換しない） |
| `L12` `PartitionWiseStageChain` | `15a41ba5`, `f3e5b528` | IR・実行器・`R10` 解放・偏りフォールバックを実装（`PipelinePartitionChain` lowering 接続フックは未完） |
| `K8` `SurrogateDimId` | `1ec0eba3`–`15af0035`, `c76f94bf`, `59ca58dc` | 直接バッチ ID 副経路。`WillTryCompactMode()` で非 compact 集約のみに制限（`CompactState` 直接接続は将来課題） |
| `K11` `PhysicalGroupJoinFuse` | `f2b7548e`, `9b16a2bd` | `plan/` 無変更・`K8` ID 副経路再利用。外部結合の複数 `NULL` ビルドキーおよび `DOUBLE` キーは fail-closed |
| `tpcds_plan` 改善 | `ca5977c1`–`37fcb043`, `e916da7e` | 別名解決、`group_rows` 再利用、`TopN NULLS` 正規化、混合方向接頭辞保持、`DeriveLogicalProperties` 高速化 |

### 2.3 Phase 0（G0）記録（2026-12-22、`wave-f-base` `7c4cde52` → `ea462b5f`）

- **判定（cycle 2、`ea462b5f`）**: **G0 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS、閾値緩和・免除 0、行/ダイジェスト差分 0）**。Stage 3（アーカイブ済み `ea462b5f` `fuzz_bin/`）は **5/5 クリーン・0 findings**: `rule_fuzzer` `132` iters / `144 s`（0 fail）、`sql_oracle` `11` runs / `184 s`（`cov=81,266, ft=163,053`）、`expr_oracle` `287` runs / `182 s`（`cov=43,492, ft=102,516`）、`griffin` `257` runs / `181 s`（`cov=73,356, ft=225,325`）、本走 30 分 `ooc_fuzz`（6 jobs, `TINYLAMB_MAX_THREADS=2`, `--minimize`）**`443` セッション / `1,813.3 s` / `no findings`**（`164,941` 文、`85,584` checks、`12,589` diff queries、`pure_pipeline=2,017/2,017`、`spilled=1,548`、`10,658,923,013 B`［約 9.93 GiB］spill、`crashes=928`、`reopens=670`、`ignored_findings=0`）。（先行 cycle 1 `4fe2849a` の Stage 3 スモークも 5/5 クリーン: `ooc_fuzz` 10 分 156 セッション / 64,345 文 / 3.80 GiB spill。）
- **LOC 増減（`wave-f-base` → `ea462b5f`、Q5=A）**: `strict`（`tools/`・`cloud/`・`fuzz`・テスト/ベンチ除外）495 ファイル `367,707 → 371,861` 物理行（`+4,154`、非空 `351,370 → 355,464`、`+4,094`；`539194fc0` は 484 ファイル `309,932` 物理行）。`broad`（`tools/`・`cloud/`・`fuzz` 含む）596 ファイル `415,245 → 419,399` 物理行（`+4,154`）。`git diff --shortstat`: 169 ファイル `+26,996 / -4,652`（大半はテスト・新設ゲート/ベンチ）。
- **Stage 1（10/10 ゲート・テスト・オフライン強化レーン）**:
  - **静的 lint 8/8 PASS**: `layering` 13/13、`ooc_invariants` 10/6、`perf_antipatterns` 20/11、`code_budget` 1/17、`docs_links` 322/0、`lean_refs` 68/0、`tlaplus` 16/92、`check_wiring --strict-stale --phase 0` OK（`191 → 174`、**`due G0 = 0`**、`G1=45, G2=40, G3=84, G4=5`、17 ヘッダ / 801 シンボル）。Python 単体テスト: `scripts/*_test.py` **166/166**、`benchmark/comparison/*_test.py` **189 OK（28 skip）**。
  - **ビルド・CTest**: LLVM-ON 非 scale CTest **7,591 成功 / 1 スキップ / 0 失敗（7,592 件、362.60 s）**（Wave F `7,484/1/0`）。Tier A **186**（`145+8+33`）・Tier D **506**（`145+8+33+320`）PASS。LLVM-OFF（`NOLLVM_HAS_LLVM_COUNT=0`, `LIBLLVM_LDD_COUNT=0`）`tinylamb` + 10/10 テストバイナリ **923 成功 / 99 スキップ / 0 失敗（1,022 件）**。
  - **`check_rule_reachability.py --strict-stale --phase 0 --baseline wave-f-base` PASS**: `mode=analyze_ir`、46/46（`high_ir=46`、`errors=0`、`downgrades=0`）、発火 `cbo=6, rbo=11, phys=5, expr=0, lamb=7`（`R1=8, R2=8, R3=6, R4a=1, R5=1, R7a=4, R11=1`；`R7b` はスイート内 0 件のため [77](77-optimization-rules.md) で `部分（スイート未発火）`、`expr=0` は `ExpressionRewriter` に発火カウンタ出力口が未実装のため）。`EXPECTED_SHADOWED_RULES` 抑止 2 件（`cbo:join_associativity_{left,right}` `1→0`、`due G3`）。本 `0-D` 改訂で [77](77-optimization-rules.md)（127 原子規則・`実態` 列付き）に対する `--check-doc` も一致確認済み。
  - **`check_jit_ir_gate.py --gate G0 --baseline wave-f-base --mca` PASS**: `MemoryEffects::unknown` `17 → 8`。全 4 コーパスで **`fmf=0`、`inttoptr=0/0`、`bm_scan=0`、`null_rmw=0`**。
    - `jit_test`（1,205 mods）: `ss_vec` `1.7% (19/1128) → 33.1% (382/1153)`、`ga_simd` `2/29 → 3/32`、`inttoptr` `0/6 → 0/0`、`bm_scan` `1,719 → 0`、`null_rmw` `4,554 → 0`、`deref` `5,060 → 235`、`ltext=1,205`、`movabs_reloc=6,762`、`rsp` `15.5% → 14.6%`、`idiv=35`（変数除算のみ）、`dead=438/1,205`（コンパイル専用単体テスト注記）、`compile_ms` p50 `14.36` / p90 `30.02 ms`。
    - `sql`（20 mods）: `ss_vec` `40.0% → 77.8% (7/9)`、`ga_simd=0/9`、`dead=0/20`、`deref` `132 → 0`、`rsp` `19.0% → 14.9%`、`idiv` `114 → 0`、`compile_ms` p50 `14.38` / p90 `54.87 ms`。
    - `const_div`（3 mods）: `ss_vec=66.7% (2/3)`、`dead=0/3`、`deref` `70 → 0`、`rsp` `19.6% → 11.7%`、`idiv` `114 → 0`、`compile_ms` p50 `50.68` / p90 `63.76 ms`。
    - `tpcds`（70 mods）: `ss_vec` `41.2% → 67.4% (29/43)`、`ga_simd` `0/24 → 3/26`、`dead=0/70`、`inttoptr` `0/14 → 0/0`、`deref` `748 → 0`、`rsp` `17.7% → 15.3%`、`idiv=0`、`compile_ms` p50 `19.93` / p90 `43.83 ms`。
  - **`optimizer_probes.py --gate G0` PASS**: 53/53、`errors=0`（旧 1）、`wrong=0`（旧 1）、`spilled=0`（旧 2）、`q_geo=1.9051`（旧 `3.2134`）、`q_max=666.6`、**`max_granted=39,040,000 B`（37.2 MiB、旧 1,028 MiB）**、`stages=90`（旧 93）、`obs=41.76% (109/261)`（旧 `40.47%`）。
  - **TPC-DS `--scale 1 --runs 1 --audit --reopen`**: **94/94 OK**、`missing_pipeline=0`、`total_stages=1,111`、`max_stages=61`（`q18`、旧 76）、**`max_granted_bytes=186,256,256`（177.6 MiB、`q94`）**、`total_spill_bytes=0`（`q18` `7,504 → 136.0 MiB`、`q31` `4,176 → 44.0 MiB`、`q4` `130.2`、`q11`/`q74` `87.2`、`q78` `52.2`、`q85` `32.0`、`q13` `20.0`、`q44` `18.3 MiB`）。`--numeric --audit` は 93/94 OK（既知の `q5` 集合演算型統一は Phase 1 で修正）。
  - **`join_star_4way` / `ce_bench` / `cardinality_oracle`**: `join_star_4way` は `11 → 6` ステージ（`RptTransferBuild` 0、`fact` 1 回・各 `dim` 1 回走査）。`ce_bench` 5 レーン PASS（対 `wave-f-base` 全 `1.000x`: `4k` `1.33`、`40k` `1.52`、`200k` `1.71`、`reopen` `1.33`、`oor_append` `89.79`）。`cardinality_oracle` 6/6 OK（`row_diffs=0`, `hits=50/misses=0`, `gm_ce=2.069`, `gm_search=1.000`, `gm_cost=1.777`, `gm_total=3.676`, `gm_qerr=9.31`）。
- **Stage 2（静穏 3-way ペア A/B、行/ダイジェスト差分 0）**: `bench_gate.py --threshold-pct 10` **2/2 PASS（各 12/12）** — 対 `wave-f-base` **`geo=0.9220x` / `med=0.9512x`**（全 228 指標 `geo=0.8401x` / `med=0.9214x`）、対 `539194fc0` **`geo=0.9407x` / `med=1.0089x`**（全 228 指標 `geo=0.8242x` / `med=0.9249x`）。
  - `sql_session`（500k）: 1T `174.64 ms`（対 F `0.869x` / geo `0.792x`、6/6；対 base `0.961x`）、8T `34.56 ms`（対 F `0.892x` / geo `0.918x`、3/6；対 base `0.908x`、RSS `206.1 → 197.1 MiB`）。compacted（w=1 r=5、対 F）: 1T `170.43 ms`（`0.91x`、6/6）、8T `33.98 ms`（`0.82x` / geo `0.88x`、4/6、RSS `206.3 → 197.5 MiB`）。
  - `tpcds`（`scale=1`、best/4）: 1T `total` **`1,692.20 ms`**（対 F `0.858x` / 対 base `0.548x`、RSS `429.2 → 298.1 MiB`）、`exec` **`779.90 ms`**（対 F `0.831x` / geo `0.823x`、60/94；warm-med `800.37 ms` `0.827x`、66/94；対 base `0.760x`）、`plan` **`913.50 ms`**（対 F `0.883x` / 対 base `0.443x`）。8T `total` **`1,713.80 ms`**（対 F `0.859x` / 対 base `0.591x`、RSS `494.9 → 354.9 MiB`）、`exec` **`750.30 ms`**（対 F `0.861x` / geo `0.810x`、69/94；warm-med `783.52 ms` `0.864x`、70/94；対 base `0.910x`）、`plan` **`963.50 ms`**（対 F `0.857x` / 対 base `0.464x`）。主な改善（対 F）: `q18` plan `334.8→171.6`（1T）/ `375.0→194.7 ms`（8T）、`q25` plan `0.6→0.4`・exec `9.3→2.9 ms`（1T）、`q29` exec `13.7→3.1 ms`（1T）、`q76` `14.4→8.1 ms`（1T）；残余の `plan_ms` 差は `q31` `68.8→123.9 ms`（cycle 1 `299.4 ms` から改善、exec `6.2→5.0 ms`）。
  - `ooc_spill`（500k、対 F）: `32M/8M` `4,304.80 ms`（`1.018x`、spill `368,198,128 → 367,856,859 B`）、`64M/8M` `4,268.06 ms`（`0.990x`、spill `368,180,386 → 368,184,548 B`）。`ooc_sql`（100k 8T、対 F）: `1G` `1.024x` / `512M` `1.025x`。`sql_micro`（100k、対 F）: 1T `1.020x` / 8T `1.005x`。`ooc_measure` `after_query` RSS: `1G` `148.73 → 148.07 MiB`、`512M` `148.78 → 148.39 MiB`。
  - `expression_jit_benchmark`（CPU 0、中央値 `warm_filter_ms`）: 100k `0.2726 / 0.1334 → 0.0861 ms`（`0.645x/F`, `0.316x/b`）、1M `3.0045 / 1.5025 → 1.0014 ms`（`0.666x/F`, `0.333x/b`）。`Q6`（100k、厳密値一致）: 1T `1.135 ms`（`0.935x/F`）、8T `0.389 ms`（`0.999x/F`）。`probe_s10`（7/7 `shas=1`）: 1T 全問高速化（`q7` `4.55→3.65`、`q19` `2.37→1.98`、`q19_std` `2.31→2.00`、`or_join_mixed` `6.46→3.99 ms`）、8T 回復（`q7` `2.43→2.11`、`q19` `1.20→1.31`、`q19_std` `1.12→1.25`、`or_join_mixed` `1.72→1.94 ms`）。

- **着地済みスライス（+109 コミット = 初回 +95［`4fe2849a`］＋修復 cycle 1 +14［`fcba82a3..ea462b5f`］）**: `0-G`（3 新設ゲート＋`verify_all.sh`＋49+4 プローブ＋`ce_bench` 強化レーン＋`tpcds` `--numeric`/`--reopen`/`--audit`＋`cardinality_oracle` 3 分解）、`0-C1`/`0-C2`（P0 誤結果・CE・再オープン過剰予約/不要スピル・ADR-0011 ① 永続 `layout_epoch`+`committed_mutations`［WAL v10→v11、`TLSMCKP1` v6→v7］・照合・外部結合 `NOT NULL`/`PK` 除去・`search_index` 保存・`EXPLAIN (IR)`・死コード削除）、`0-J1`/`0-J2`（`FreqScope = TemporalRank × IndexFiber`・`FactStrength`・`ExactF64Sum::RoundWith`・`lean_stage`・`C9`/`L17` 最小版・`kDivMagicI64`・`HelperMemoryEffects` `none()` 起点化・`CompilerPool`・`jit_stats-<pid>.json` 6 段内訳・LLVM 下限 21 化・`RptGraph*` `est_ndv` 接続＋`R7a` ROI ゲート・`check_wiring.py` 同期 `191 → 174` / `due G0 = 0`）。
- **G0 修復 cycle 1（`4fe2849a` → `ea462b5f`、5 スライス 14 コミット、閾値緩和 0）**: `fcba82a3`（`check_rule_reachability.py` に `EXPECTED_SHADOWED_RULES`［`cbo:join_associativity_{left,right}`、`due G3`］と `--strict-stale`/`--phase` 追加）、`67a38206..e9ecdc63`（`semi_join_inner_join_reorder` ピンポン停止・`push_projection_through_join` 派生グループ重複排除・`kTopN` 非整列 `limit_hint` 解除とインラインソート `startup_cost`・`PartialAggMode != kNone` の行ベース実行コスト計上）、`19c11ac8..b29e3bcb`（同一 txn 新規表 `ANALYZE` 後の `LayoutGeneration` 維持・`pattern_match_truncated` のセッション内厳密 SQL プラン再利用）、`f19de8da..0e890369`（`R2`/`R11` での `planned_rows`/`access_rows`/`filter_inputs` 保持と `kSet`/`kJoin` の `access_rows` 伝播）、`749adf48..ea462b5f`（`kSliceHeader8` の `i64`/`ptr` 混在 `alloca` 解消・`<W x i64>` `EmitSignedMulHi64Vec`・`internal noinline` `_warm`/`_gen`/`_tail_cold`/`_weighted_cold` 先行分離［`L18` 一部］・`ResolveFnSB` での `__bit_and`/`__bit_or`/`__bit_xor` 無例外化）。
- **Q12b `CodeModel::Small` + `Reloc::PIC_` 試験（Phase 0 で実測、既定は `Large` 維持）**: LLVM 23.1.6 / x86-64 ELF PIE で `jit_test` 144/144（1,202 モジュール）・`high_ir_test` 308/308・`differential_test` 33/33 がリンクエラー 0（`ltext` `1,202 → 0`、`movabs_reloc` `5,268 → 0`、`compile_ms` p50 `13.23 → 12.59 ms`）。Phase 1 `M10` で明示 `ObjectLinkingLayer` + 2 GiB スラブ `JITLinkMemoryManager`（実ページ課金）として本導入する。
- **Q13b `verifyModule` 基準**: G0 cycle 2 実測で全 4 コーパスとも `compile_ms` の **1%**（p50: `jit_test` `0.15 ms` / `sql` `0.19 ms` / `tpcds` `0.26 ms` / `const_div` `0.45 ms`；支配項は `backend` 53–64%・`middle_end` 33–45%）であり、緩和閾値（`>20%` **かつ** `>0.3 ms`）を満たさないため最適化前後の 2 回実行を維持する（Phase 1 `L18` 後に再確認）。

### 2.4 Phase 1（G1）記録（2026-12-22、`g0-base` `52f57cf6` → `f1a74574`）

- **判定（cycle 2、`64139cd1` + test-only `f1a74574`）**: **G1 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS）**。Stage 3（アーカイブ済み `64139cd1` `fuzz_bin/`）は **5/5 クリーン・0 findings**（`rule_fuzzer` 0 fail、`sql_oracle` 16 runs、`expr_oracle` 454 runs、`griffin` 337 runs、本走 30 分 `ooc_fuzz` **465 セッション / `1,840.2 s` / `no findings`**、`182,164` 文、`pure_pipeline=2,323/2,323`、約 9.92 GiB spill、`crashes=990`、`reopens=712`）。`10/10` ゲート PASS、非 `c2y-extensions` 警告 **0**（cycle 1: 33）、CTest **7,717 成功 / 1 スキップ / 0 失敗**（`f1a74574` で `ExecutorTest.SelectionUsesJitForLargeIntegerBatches` のハードコード `1024` を `0` へ修正し `ExecutorTest.*` 157/157 再確認済み）、Tier A/D PASS、LLVM-OFF **12/12**、**ASan/UBSan 8/8 クリーン**。
- **静的・到達率・IR ゲート（G1）**:
  - `check_wiring.py --strict-stale --phase 1 --forbid-pipeline-datachunk --baseline g0-base/lints/wiring.json`: **PASS**（`174 → 153`、23 ヘッダ / 1,047 シンボル、`due G1 = 0`、`executor/detail/pipeline/` 内部 `DataChunk` 0 違反、監査済み `BaselineExemption` 25 件: `unmasked_preexisting` 10 + `new_header` 15［うち `tier_c0.hpp` 4 件は P1→P2 繰越］）。
  - `check_rule_reachability.py --phase 1 --check-doc --strict-stale`: **PASS**（59/59 問、`lamb=8`［`R7b=3` を含む］、`mismatches=0`、`downgrades=0`）。
  - `check_jit_ir_gate.py --gate G1`: **PASS** — 全 4 コーパスで **`(%rsp) < 5%`**（`const_div` 4.8% / `jit_test` 4.4% / `sql` 4.6% / `tpcds` 4.8%）、`ss_vec` 100 / 82.4 / 73.3 / 66.9%、`dead=0`（SQL 3 コーパス）、`MemoryEffects::unknown=0`、`fmf=inttoptr=bm_scan=null_rmw=deref_drop=ltext=movabs_reloc=idiv=0`、`vpcompress` 2 / 264 / 15 / 46。
- **オフライン強化レーン**: `optimizer_probes.py --gate G1` **PASS**（53/53、`scale_joins=2/2`［15 表スター・`N=100`］、`q_geo=1.905`、`max_granted=37.2 MiB`）。TPC-DS `--audit --reopen` **94/94**（`total_stages=1,071`, `max_stages=33`, `max_granted=181.9 MiB`, `spill=0`）、**`--numeric --audit` 94/94**（`q5` 修正済み）。`ce_bench` 5 レーン ≈`1.000x` 対 `g0-base`。`cardinality_oracle` 6/6（`row_diffs=0`, `gm_qerr=11.90`［G0 `9.31`］, `gm_total=3.509`［G0 `3.676`］）。
- **静穏 4-way A/B（`64139cd1`、行/ダイジェスト差分 0）**: **`bench_gate --threshold-pct 10` 12/12 PASS 対全 3 ベースライン** — `539194fc0` `geo=0.9110x`（`med=0.9600x`）、`wave-f-base` `geo=0.9148x`（`med=0.9286x`）、`g0-base` `geo=0.9797x`（`med=0.9725x`）；all-228 対 `g0-base` `0.9931x`。`q18` 1T `185.7 → 35.1 ms`（`<100 ms` 達成）。`tpcds@1T` total `1,657.6 → 1,490.4 ms`（`0.899x`）、exec `775.7 → 747.8 ms`（`0.964x`）、plan `882.2 → 742.4 ms`（`0.842x`）；`@8T` exec `730.8 → 677.5 ms`（`0.927x`）。`ooc_spill` `spill_hash_join_large` `1.00x`（cycle 1 退行解消）、`Q6` warm 1T `0.86x`、`sql_micro` `0.91–0.98x`、`ooc_sql` ≈`0.93x`。
- **確定方針（P5・Q13b・Q14b・R4b）**:
  - **P5 `expression_jit_benchmark`（roofline 確認・クローズ）**: `warm_filter_ms` 100k `0.0781 ms`（`33.8 GB/s`、対 `wave-f-base` `1.72x` / 対 `539194fc0` **`3.53x`**）、1M `0.8359 ms`（`31.5 GB/s`、対 `wave-f-base` `1.74x` / 対 `539194fc0` **`3.48x`**, `3.67x` 計測あり）。18 命令・分岐 0・スピル 0 の AVX-512 ループで単一コア帯域上限近傍に達しており、対 `wave-f-base` `3x`（約 `57 GB/s`）目標は非現実的としてクローズ。Tier A `compile_ms` p50 `4.07–4.21 ms`（G0 比 `3.2x` 高速、約 78–79% が LLVM X86 backend `cg=3.22 ms`）の `<2 ms` 実効レイテンシ目標は Phase 4 `M12` 非同期 Tier-up へ再スコープ。
  - **Q13b `verifyModule`**: G1 でも `compile_ms` の **2%** に留まるため最適化前後 2 回実行を維持。
  - **Q14b AVX-512 `prefer-vector-width`**: 256 vs 512 はノイズ域（cycle 1 は 512 が 10–14% 高速、cycle 2 は混在）のため既定 **`512`** を維持。
  - **R4b 昇格閾値**: `64139cd1` で `JitDefaultThresholdRows` / `JitEarlyPromotionRows` の既定値をそれぞれ `65,536` / `16,384` から **`1,024`** へ引下げ済み。
- **Phase 2 への監視引継ぎ（非ブロッキング）**: `sql_session` compacted 1T/8T `1.09x`（`scan_filter_agg` 8T `1.43x`、`join_star_4way`/`sort_window_topk`/`groupby_low_card` 約 `1.2x`）、`probe_s10` `q7`/`q19` `1.24–1.50x`、`cardinality_oracle` `q5_cyclic3` q-error（`127 → 538`）、`ExecuteStageTierC0`（P1→P2 繰越 4 件）。

### 2.5 Phase 2（G2）記録（2026-12-22、`g1-base` `4b5f5a8f` → `3bbaa6cb`）

- **判定（cycle 2、`9294b6c9` + docs `3bbaa6cb`）**: **G2 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS）**。`+90` over `g1-base`、`+228` over `g0-base`、`+342` over `wave-f-base`、`+804` over `539194fc0`。`non_c2y_warnings=0`、CTest **`7,815/7,815`（1 スキップ・0 失敗、`356 s`）**、Tier A/D PASS、LLVM-OFF **12/12**、ASan/UBSan **8/8**。
- **LOC（`strict`、`g1-base → g2-base`）**: `509 → 512` ファイル、`397,110 → 425,537` 物理行（`+28,427`、非空 `379,786 → 407,572`、`+27,786`）。
- **静的・到達率・IR ゲート（G2）**:
  - `check_wiring.py --strict-stale --phase 2 --forbid-pipeline-datachunk --baseline g1-base/lints/wiring.json`: **PASS**（`153 → 105`、23 ヘッダ / 1,049 シンボル、**`due <= G2 = 0`**、`due: G3=100, G4=5`、承認済み `TileDictMeta::gen` 1 件のみ `BaselineExemption`、内部 `DataChunk` 0 違反）。
  - `check_rule_reachability.py --phase 2 --check-doc --strict-stale`: **PASS**（59/59 問、`127` 原子規則、`fired=8`、`mismatches=0`、`downgrades=0`）。
  - `check_jit_ir_gate.py --gate G2`: **PASS** — `MemoryEffects::unknown=0`、`fmf=inttoptr=bm_scan=null_rmw=deref_drop=ltext=movabs_reloc=0`、`const_div` `rsp=4.8%` / `ss_vec=100.0% (4/4)` / `dead=0/4`、`jit_test` `rsp=4.1%`（`Tier D` 除外）/ `ss_vec=82.4% (333/404)` / `ga_simd=3/40` / `compile_ms` p50 `4.23 ms`、`sql` `rsp=4.4%` / `ss_vec=75.9% (22/29)` / `dead=0/42`、`tpcds` `rsp=3.5%` / `ss_vec=66.9% (83/124)` / **`ga_simd=3/16`** / `dead=0/160`（`vpcompress` 2 / 264 / 15 / 48）。
- **オフライン強化レーン**: `optimizer_probes.py --gate G2` **PASS**（53/53、`errors=0`、`wrong=0`、**`obs=96.12% (248/258)`**、`q_geo=1.1992`、`q_max=9.9891`、`spilled=0`、`max_granted=39,040,000 B`、`stages=93`、`scale_joins=2/2`）。TPC-DS `--audit --reopen` **94/94**、`--numeric --audit` **94/94**。`ce_bench`: `oor_append` `89.8 → 14.4`、`200k` p99 `764.6 → 374.0`・max `1,036 → 374`。
- **静穏 5-way A/B（`e90da458`、非スピル同一ホットパス；`9294b6c9` は `ooc_spill` サニティ `1.01x/G1`・RSS `0.97–0.99x`、行/ダイジェスト差分 0）**: **`bench_gate` agg 4/4 PASS（各 12/12）** — `vs_base 0.8689x`、`vs_wavef 0.8188x`、`vs_g0 0.8807x`、`vs_g1 0.9527x`。主な改善: `join_star_4way` `1T 0.33x/F`（`0.34x/G1`）・`8T 0.27x/F`（`0.38x/G1`）、`groupby_low_card` `0.67x/G1`（`0.83x/F`）、`scan_filter_agg` `0.81x/G1`（`0.74x/F`）、`tpcds_exec 1T 697.5 ms`（`0.683x/b`、`0.937x/G1`、**`q22 23.0 → 7.8 ms`**）、`probe_s10 q7_tpch 0.82x/G1`、`expr_jit 1M 0.8232 ms`（`3.57x/b`）、`ooc_spill 0.956x/F`。
- **Stage 3（`9294b6c9` `fuzz_bin/`）**: **5/5 クリーン・0 findings** — `seed 200` `minimized.test` + full `seed-200.test` リプレイ OK、4 種短時間ファザー（`rule_fuzzer` 131 s、`sql_oracle` 189 s、`expr_oracle` 181 s、`griffin` 182 s）、30 分 `sql_ooc_fuzz` **458 セッション / `181,037` 文 / `pure_pipeline=2,066/2,066` / `10.23 GiB spill` / 972 クラッシュ / 707 再オープン / `ignored_findings=0`**。
- **Phase 3 への監視引継ぎ（非ブロッキング）**: `tpcds_plan +24–28%` 対 G1（`3-C` 前）、`K8` compact 結合（`q83`/`q98`/`q12`/`q20`/`q2`）、コールド JIT コンパイル時間（`Q6 first 23.6 → 48.3 ms`、`M12` 前）、`scan_filter_agg`/`groupby_low_card`/`Q6` ストレッチ目標（`3-J` FastLanes 前）。

### 2.6 Phase 3（G3）記録（2026-12-23、`g2-base` `3bbaa6cb` → `141c48e7`）

- **判定（cycle 3、コード `e7f9b267` + テスト `0fb5237c` + 履歴 `141c48e7`）**: **G3 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS）**。`+127` over `g2-base`、`+217` over `g1-base`、`+355` over `g0-base`、`+469` over `wave-f-base`。`non_c2y_warnings=0`、CTest **`7,840/7,840`（1 スキップ・0 失敗）**、Tier A/D PASS、LLVM-OFF **14/14**（`NOLLVM_HAS_LLVM_COUNT=0`・`libLLVM` 非リンク；`bfeb7a68` で全量 `7,830/7,830`）、ASan/UBSan **12/12**、`bytecode_code_refs=0`（`W2.3` `bfeb7a68` `-8,950` net LOC）。
- **LOC（`strict`、`g2-base → 0fb5237c`）**: `513 → 516` ファイル、`425,687 → 445,240` 物理行（`+19,553`、非空 `407,707 → 426,712`、`+19,005`；`W2.3` `-8,950` および `3-C.7` `-238` を含む）。
- **静的・到達率・IR ゲート（G3）**:
  - `check_wiring.py --strict-stale --phase 3 --forbid-pipeline-datachunk --baseline g2-base/lints/wiring.json`: **PASS**（`105 → 5`、21 ヘッダ / 1,048 シンボル、**`due: G3=0, G4=5`**）。
  - `check_rule_reachability.py --phase 3 --check-doc`: **PASS**（`MOVED_RULES` 検証済: `cbo:right_to_left_outer_join (1→0) → rbo:normalize_right_outer_join (1x)`；`EXPECTED_SHADOWED_RULES` 空、`127` 原子規則、`mismatches=0`）。
  - `check_jit_ir_gate.py --gate G3 --require-vpcompress`: **PASS** — `MemoryEffects::unknown=0`、`const_div` `ss_vec=100.0% (6/6)` / `rsp=4.5%` / `idiv=0` / `vpcompress=4`、`jit_test` `ss_vec=87.3% (371/425)` / `rsp=3.5%`（`Tier D` 除外）/ `vpcompress=315`、`sql` `ss_vec=84.2% (32/38)` / `rsp=4.7%` / `idiv=0` / `vpcompress=24`、`tpcds` `ss_vec=68.5% (87/127)` / `ga_simd=3/16` / `rsp=3.4%` / `idiv=0` / `vpcompress=54`。
- **オフライン強化レーン**: TPC-DS `--dump --audit --reopen` **94/94**、`--numeric --audit` **94/94**（Stage 1 `1T: 2175.90 → 2062.00 ms = 0.948x`）。`ce_bench` vs `g2-base` 全 5 レーン `1.000x`、`join_star_4way` `47.81 → 47.67 ms`、`optimizer_probes --gate G3 --include-scale-joins`: `53/53`、`errors=0`、`wrong=0`、**`obs=96.23% (255/265)`**、`q_geo=1.1933`、`q_max=9.9891`、`spilled=0`、`scale_joins=2/2`（10 件は `4-C` 繰越）。
- **静穏 4-way A/B（`e7f9b267`、`26cba578` で `roadmap_bench.py` `fact` に `ORDER BY n` を固定し 4 バイナリ全再計測、行/ダイジェスト差分 0）**: **`bench_gate` agg 3/3 PASS（各 12/12）** — `vs_base 0.8422x`（med `0.8537x`）、`vs_wavef 0.8417x`（med `0.8542x`）、**`vs_g2 0.9726x`**（med `0.9766x`）。主な結果: `sql_session@8T` geo `0.976x/G2`（`scan_filter_agg 0.800x`、`groupby_high_card_topk 0.931x`、`join_star_4way 0.919x`）、`sql_micro@8T 0.947x/G2`（6/6）、`ooc_sql` `0.976x / 0.979x/G2`（各 3/3）、`ooc_spill` `0.960x / 0.946x/G2`（`spill_distinct_wide 0.624x / 0.628x/G2`）、`tpcds@1T` total `0.896x/G2`（exec `0.967x`、plan `0.841x`）、`tpcds@8T` total `0.884x/G2`（exec `0.972x`、plan `0.824x`）、`tpcds --numeric` `1T 0.975x / 8T 0.977x`（`q1/q30/q65/q94@8T` 解消）、`expr_jit` `100k 0.0738 ms`（`3.76x/b`）・`1M 0.7212 ms`（`4.07x/b`）、`cardinality_oracle` `6/6`（`gm_total=4.101`）。
- **Stage 3（`e7f9b267`、seed `20261223`）**: **5/5 クリーン・0 findings** — `rule_fuzzer` 137 s、`sql_oracle` 200 s（cov `93782`）、`expr_oracle` 184 s（cov `43926`）、`griffin` 182 s（cov `81214`）、30 分 `sql_ooc_fuzz` **1,984.6 s / 449 セッション / `173,822` 文 / `pure_pipeline=2,294/2,294` / `10.23 GB spill` / 955 クラッシュ / 690 再オープン / `ignored_findings=0`**。
- **承認済み `G3 → 4-C` 繰越（`#811`/`#815`/`#834`）**: `optimizer_probes [G3]` 10 項目（`Q12/19/20/21/23/28/45/47/48`）、`plan/search/cte_dag.hpp`＋ベンチ寄り `query/` AST 書換え 5 件＋`LogicalPlanBuilder` 外の残余 5 入口、`kReduce` 並列部分表マージ余白（`high_program.cpp:2048`）、`ResetForTest` 第 4 引数型強化（`#819`）、旧 bytecode 世代 Lean モデル 4 件（`#787`）。

### 2.7 Phase 4（G4）記録（2026-12-23、`g3-base` `141c48e7` → `84d18c6e0`）

- **判定（cycle 3、コード `86fe736b0` + テスト `b35fef5a7`/`76864898c` + 履歴 `84d18c6e0`）**: **G4 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS）**。`+100` over `g3-base`、`+228` over `g2-base`、`+318` over `g1-base`、`+456` over `g0-base`、`+570` over `wave-f-base`。`non_c2y_warnings=14`（本番 `0`・全件テスト/ファザー）、CTest **`7,921/7,921`（1 スキップ・0 失敗）**、Tier A/D PASS、LLVM-OFF・ASan/UBSan 合格（`TopNK15SkipsSyncCompileBelowMinRows` の単一ワーカー仮定を `76864898c` `+1` 行で修正し default/`4T`/`DISABLE_STAGE_JIT=1` PASS）。
- **LOC（`strict`、`g3-base → 86fe736b0`）**: `515 → 516` ファイル、`445,090 → 461,813` 物理行（`+16,723`、非空 `426,577 → 442,872`、`+16,295`；本番 `.hpp`/`.cpp` `88 files, +22,418 / -5,695`）。
- **静的・到達率・IR ゲート（G4）**:
  - `check_wiring.py --strict-stale --phase 4`: **PASS**（**`0` allowlisted** across 21 ヘッダ / 1,060 シンボル、`by_cat: none; due: none`）。
  - `check_rule_reachability.py --strict-stale --phase 4 --check-doc`: **PASS**（59/59 問、`errors=0`、`fired(cbo=7 rbo=17 phys=7 expr=0 lamb=8)`、`downgrades=0`、`unexpected_dg=0`）。
  - `check_jit_ir_gate.py [G4]`: **PASS** — `MemoryEffects::unknown=0`、`const_div` `ss_vec=100.0% (6/6)` / `rsp=3.7%` / `idiv=0` / `vpcompress=4`、`jit_test` `ss_vec=87.3% (371/425)` / `ga_simd=3/40` / `rsp=3.4%`（`tier_d=41.0%` 除外）、`sql` `ss_vec=85.0% (34/40)` / `rsp=4.3%` / `idiv=0` / `vpcompress=28`、`tpcds` `ss_vec=67.2% (84/125)` / `ga_simd=3/16` / `rsp=4.0%` / `idiv=0` / `vpcompress=53`。
- **オフライン強化レーン**:
  - `optimizer_probes.py --gate G4`: **PASS**（**`53/53`**、`errors=0`、`wrong=0`、`q_geo=1.1129`、`q_max=5.48`、`spilled=0`、`max_granted=39,040,000 B`、`stages=116`、`obs=96.94% (348/359)`、`scale_joins=2/2`）。
  - `frontier_bench.py [G4]`: **`7/7 ok|YES`**（`errors=0`、`mismatches=0`、`unsupported=0`、`exec_geo=1.044 ms`、`spill=223,554 B`；`skip_scan_q32 0.149 ms`、`iejoin_q46 2.017 ms`、`vector_search_{pre 0.926, post 0.100, exact 1.270} ms`、`merge_forced_spill 35.089 ms spill=223554B`、`async_tier_up_parity 1.083 ms cold=14.44/41.63ms submits=2/0`）。
  - TPC-DS `--audit --reopen` **`94/94`**（`stages=1059`、`spill=0`、`materialized=0`、`15,937.1 ms`）、`--numeric --audit` **`94/94`**（`spill=2,542,147 B`、`16,543.3 ms`）。
  - `ce_bench` vs `g3-base`（`actual_rows` 差分 0）: `4k`/`reopen` `1.24→1.16 (0.934x)`（p90 `0.739x`）、`40k` `1.35→1.26 (0.933x)`、`200k` `1.47→1.37 (0.930x)`、`oor_append` `14.36 (1.000x)`。`join_star_4way` `50.81→41.00 ms`（`stages=6`）。
  - `cardinality_oracle`（`6/6`, `row_diffs=0`, `hits=50/misses=0`）: `gm_ce=2.168`, `gm_search=1.000`, `gm_cost=1.835`, `gm_total=3.979`, **`gm_qerr=4.45`**（G3 `14.92` から改善）。
- **静穏 4-way A/B（`86fe736b0`、行/ダイジェスト差分 0）**: **`bench_gate --threshold-pct 10` 3/3 PASS（各 12/12）** — `vs_base 0.8295x`（med `0.8603x`）、`vs_wavef 0.8422x`（med `0.8814x`）、**`vs_g3 0.9989x`**（med `0.9969x`）。`tpcds` 対 G3: `1T total 0.855x`（`exec 0.962x`, `plan 0.762x`）、`8T total 0.893x`（`exec 1.009x`, `plan 0.802x`）；`tpcds --numeric`: `1T 1.012x`（plan `774.2→622.0 ms`）、`8T 1.009x`（plan `819.9→681.4 ms`）。`sql_session@1T 0.991x` / `@8T 0.839x`（`scan_filter_agg` は `warmup=1` の M12 非同期コンパイル中測定 `#1131`）、`sql_micro` `1.003x / 0.998x`、`ooc_sql` `0.987x / 1.000x`、`ooc_spill` `0.995x / 0.989x`（`spill_window_full 1.004x/0.987x`）、`expr_jit` `100k 0.0779 ms` / `1M 0.8234 ms`、`Q6@8T cold 47.68→17.90 ms`。
- **Stage 3（`86fe736b0`、seed `20261224`）**: **5/5 クリーン・0 findings** — `rule_fuzzer` 131 s、`sql_oracle` 182 s（cov `99562`）、`expr_oracle` 182 s（cov `43827`）、`griffin` 182 s（cov `82632`）、30 分 `sql_ooc_fuzz` **`1,822.5 s` / 461 セッション / `177,542` 文 / `pure_pipeline=2,176` / `spilled=1,669` / `10.23 GB spill` / `depth=8` / `43,139` fault injections / 989 クラッシュ / 714 再オープン / `ignored_findings=0`**。
- **引継ぎ（Phase 5 / 追跡項目）**: Option (C) Step 2.5 例外方針（`plan/ir/cte_registry.hpp:30-38`・`issues_log.md`）、保留 LGTM `f19809f98`（`p4/plan-decorrelate-cte` C1）、`p4/pipe-r17-prefix-chain-wip`（`e2e679298`）、`q35/q10` `kMark build_left`、`q41` `Aggregate` 越え DF、`q33/q60/q56` `plan_ms`、`kNumeric` `CompactState`、`ctx.tables_` 防御、`BypassDisjointUnionGroupBy` / `LiftArraySubqueries` / `ResolveOffset`、`sql_session` 非同期 JIT warmup 方針（`#1131`）。

### 2.8 Phase 5（G5）記録（2026-12-24、`g4-base` `84d18c6e0` → `3d7c9a8bb`）

- **判定（cycle 2、コード `2794c16b0` + 履歴 `3d7c9a8bb`）**: **G5 最終 PASS（Stage 1 + Stage 2 + Stage 3 全 PASS）**。`+17` over `g4-base`、`+118` over `g3-base`、`+246` over `g2-base`、`+336` over `g1-base`、`+474` over `g0-base`、`+588` over `wave-f-base`。Cycle 1 `3e782a47c` で `ComputeStageDop` が過小推定 `estimated_input_rows` を `dop=1` にクランプしていた問題を検出し `2794c16b0`（`+75/-1`）で修正。`non_c2y_warnings=57`（Phase 6 で追跡）、CTest **`7,963/7,963`（100%、0 失敗、`3e782a47c`）＋ 443/443（`2794c16b0`）**、Tier A/D・LLVM-OFF・ASan/UBSan 全 0。
- **LOC（`strict`、`g4-base → 3e782a47c`）**: `516 → 524` ファイル、`461,813 → 471,991` 物理行（`+10,178`、非空 `442,872 → 452,652`、`+9,780`；本番 `.hpp`/`.cpp` `g4-base..2794c16b0`: `46 files, +10,432 / -253`）。
- **静的・到達率・IR ゲート（G5）**:
  - `check_wiring.py --strict-stale --phase 5`: **PASS**（**`0` allowlisted** across 21 ヘッダ / 1,065 シンボル、`by_cat: none; due: none`）。
  - `check_rule_reachability.py --strict-stale --phase 5`: **PASS**（59/59 問、`errors=0`、`fired(cbo=7 rbo=17 phys=7 expr=0 lamb=8)`、`downgrades=0`、`unexpected_dg=0`）。
  - `check_jit_ir_gate.py [G5]`: **PASS**（`MemoryEffects::unknown=0`）— `const_div` `ss_vec=100.0% / rsp=3.7%`、`jit_test` `ss_vec=87.3% / rsp=3.4%`、`sql` `ss_vec=85.0% / rsp=4.3%`、`tpcds` `ss_vec=67.2% / ga_simd=3/16 / rsp=4.0%`。
- **オフライン強化レーン**:
  - `optimizer_probes.py --gate G5`: **PASS**（**`53/53`**、`errors=0`、`wrong=0`、`q_geo=1.1129`、`q_max=5.48`、`spilled=0`、`max_granted=39,040,000 B`、`stages=116`、`obs=96.94% (348/359)`、`scale_joins=2/2`）。
  - `frontier_bench.py [G4]`（`s=1`）: **`7/7 ok|YES`**（`exec_geo=0.998 ms`, `spill=223,554 B`）。**`frontier_bench.py [G5]`**（`2794c16b0`、各正規スケール）: **`7/7 ok|YES`**（`errors=0`, `mismatches=0`, `unsupported=0`, `spill=0 B`；`s=1`: `parachute_fk 0.452 ms`, `l1a_skew 3.568 ms`, `mv_spjg 0.131 ms`；`s=4, 4T`: `dhj_diamond 2.847 ms`, `free_join_triangle 1.268 ms`, `free_join_4clique 1.302 ms`；`s=16`: `yannakakis_acyclic 3.493 ms`）。
  - TPC-DS `--audit --reopen` **`94/94`**（`spill=0`, `15,331.0 ms`）、`--numeric --audit` **`94/94`**（`spill=2,542,147 B`, `15,569.7 ms`）。`ce_bench` vs `g4-base`: 全 5 レーン **`1.000x`**（差分 0）。
- **静穏 4-way A/B（`2794c16b0`、行/ダイジェスト差分 0）**: **`bench_gate --threshold-pct 10` 3/3 PASS（各 12/12）** — **`vs_base 0.8028x`**（med `0.7945x`）、**`vs_wavef 0.8324x`**（med `0.8486x`）、**`vs_g4 0.9875x`**（med `0.9882x`）。`sql_session@1T/8T` `0.980x / 0.978x`（geo `0.966x / 0.954x`；compact `0.99x / 0.96x`）、`sql_micro` `1.002x / 0.987x`、`ooc_sql` `1.018x / 0.976x`（未追跡 RSS `-0.6 / -3.1 MiB`）、`ooc_spill` `1.006x / 1.008x`、`tpcds` 対 G4: `1T total 0.911x`（`exec 0.988x`, `plan 0.825x`）、`8T total 0.907x`（`exec 0.988x`, `plan 0.826x`）；`tpcds --numeric`: `1T 1.003x`（plan `620.4→516.2 ms`）、**`8T 0.983x`**（plan `664.7→552.7 ms`）。`expr_jit` `100k 0.0844 ms` / `1M 0.8957 ms`、`Q6@8T cold 19.22 ms`。
- **Stage 3（`2794c16b0`、seed `20261225`）**: **5/5 クリーン・0 findings** — `rule_fuzzer` 135 s、`sql_oracle` 193 s（cov `97415`）、`expr_oracle` 191 s（cov `44527`）、`griffin` 182 s（cov `82802`）、30 分 `sql_ooc_fuzz` **`1,853.4 s` / 458 セッション / `177,427` 文 / `pure_pipeline=2,168` / `spilled=1,662` / `10.23 GB spill` / `depth=8` / `43,068` fault injections / 975 クラッシュ / 708 再オープン / `ignored_findings=0`**。
- **Phase 6 引継ぎ**: `probe_s10 q7_tpch@8T`（`2.80 → 8.99 ms`, 0 SHA 差分）、Phase 6-A 読取専用監査 6 本（`audit_subq.md`, `audit_joins.md`, `audit_mem_agg.md`, `audit_dict_ir.md`, `audit_xcheck.md`, `membudget_findings.md`）で検出された **P0-soundness 13 件** を Phase 6 へ引き継ぎ（§2.9 で完了）。

### 2.9 Phase 6（G6）記録（2026-12-24、`g5-base` `3d7c9a8bb` → `9a97cd1ae`）

- **判定（cycle 3、コード `9a97cd1ae`）**: **G6 最終 PASS（Stage 1 + Stage 2 + Stage 3 + C3 デルタ / 再ファザー全 PASS）**。`+200` over `g5-base`、`+218` over `g4-base`、`+319` over `g3-base`、`+447` over `g2-base`、`+537` over `g1-base`、`+675` over `g0-base`、`+789` over `wave-f-base`、`+1,251` over `539194fc0`。Cycle 1 `4303273ff` の 9 ブロッカーを Cycle 2 `49b71b94b` で全修正し、Stage 2 で顕在化した `tpcds q6`（`2.60 → 24.30 ms`）を Cycle 3 `9a97cd1ae`（`p6c/plan-q6-q58-fix`、`deferred_unsafe_where` 非投機事前フィルタの葉結合）で回復。`non_c2y_warnings`: `57 → 31`。CTest デルタ **`1,603/1,603`（`49b71b94b`）＋ `824/824`（`9a97cd1ae`）**、Tier A/D・LLVM-OFF（16/16）・ASan/UBSan/LSan **0 サニタイザエラー**（`sql_engine_extra_test` 単一プロセス実行時の既知分離負債 183/199 を除く）。
- **LOC（`strict`、`g5-base → 4303273ff`）**: `524 → 524` ファイル、`471,992 → 484,725` 物理行（`+12,733`、非空 `452,653 → 465,142`、`+12,489`；本番 `.hpp`/`.cpp` `g5-base..9a97cd1ae`: `92 files, +16,969 / -3,898`）。
- **静的・到達率・IR ゲート（G6）**:
  - `check_wiring.py --strict-stale --phase 5`: **PASS**（**`0` allowlisted** across 21 ヘッダ / 1,078 シンボル、`by_cat: none; due: none`）。
  - `check_rule_reachability.py --strict-stale --phase 5`: **PASS**（72/72 問、`high_ir=72`、`errors=0`、`fired(cbo=7 rbo=18 phys=7 expr=7 lamb=8)`、`downgrades=0`、`mismatches=0`）。
  - `check_jit_ir_gate.py [G5]`: **PASS**（`MemoryEffects::unknown=0`、`fmf=0`、`inttoptr=0/0`）— `const_div` `ss_vec=100.0% / rsp=3.7%`、`jit_test` `ss_vec=88.2% / rsp=2.1%`、`sql` `ss_vec=95.2% / rsp=4.9%`、`tpcds` `ss_vec=83.3% / ga_single_simd=1/1 / rsp=3.4%`。
- **オフライン強化レーン**:
  - `optimizer_probes.py --gate G5`: **PASS**（**`53/53`**、`errors=0`、`wrong=0`、`q_geo=1.1129`、`q_max=5.48`、`spilled=0`、`obs=96.93% (347/358)`、`scale_joins=2/2`）。
  - `frontier_bench.py [G4+G5]`（`4303273ff`）: **`14/14 ok|YES`**。`p6_stress_bench`（`9a97cd1ae`）: **`37/37 ok`**（`exec_geo=0.9855 ms`, `spill=470,386 B`, `max_unacc=113.8 MB`, `subq_s9 granted=25.2 MB`）。`join_star_4way`: `42.03 → 21.47 ms`。
  - `ce_bench` vs `g5-base`（`4303273ff`）: `4k`/`40k`/`200k`/`reopen` 差分 0（`200k max 374 → 49`）。`cardinality_oracle`（`49b71b94b`）: `6/6`、`row_diffs=0`、`gm_ce=2.132`、`gm_qerr=2.08`（`q5_cyclic3_triangle` `47.99 → 2.59 ms`）。
- **静穏 4-way A/B（`49b71b94b` 6-lane ＋ `9a97cd1ae` TPC-DS、差分 0）**: **`bench_gate --threshold-pct 10` 3/3 PASS（各 11/11）** — **`vs_base 0.7827x`**（med `0.7977x`）、**`vs_wavef 0.8003x`**（med `0.8178x`）、**`vs_g5 0.9734x`**（med `0.9857x`）。`ooc_spill` plain `32M`（MB-9） **`0/5 → 5/5`**（`140.9 MB`, `883.0 ms`）、`64M` `0.986x`（`-25.5%` spill）、`ooc_sql` `0.903x / 0.936x`、`sql_micro` `0.937x / 0.915x`、`sql_session` `1.010x / 0.894x`（compact `1.06x / 0.96x`）、`probe_s10 q7_tpch@8T` **`9.25 → 2.71 ms`（`3.41x`）**、`TPCDS_NUMERIC`（`9a97cd1ae`） **`1T 0.774x / 8T 0.873x`**。`tpcds`（`9a97cd1ae`, `94/94`, 差分 0）対 G5: **`q6` `1T 2.60 → 2.70 ms` / `8T 3.10 → 3.10 ms`**、`total_s` `1T 1.130 → 1.041 s (-7.9%)` / `8T 1.170 → 1.097 s (-6.2%)`、`exec_sum` `1T 641.4 → 648.8 ms` / `8T 645.2 → 660.2 ms`（`q58` `23.1→33.0 / 24.0→34.1 ms`）。
- **ファザー検証**: Stage 3（`49b71b94b`、seed `20261226`）**5/5 クリーン・0 findings** — 30 分 `sql_ooc_fuzz` **`1,814.8 s` / 395 セッション / `143,236` 文 / `pure_pipeline=2,133/2,133` / `spilled=1,474` / `26.61 GB spill` / `depth=8` / `36,061` injections / 838 クラッシュ / 602 再オープン / `ignored_findings=0`**。C3 再ファザー（`9a97cd1ae`、seed `20261227`）**3/3 クリーン・0 findings** — `rule_fuzzer` 101 s（144 iters）、`sql_oracle` 137 s（cov `96288`）、`ooc_fuzz` 166.9 s（36 セッション / `16,190` 文 / 408 spilled / `6.14 GB spill` / `456/456` `pure_pipeline`）。
- **残課題・追跡項目**: `sql_engine_extra_test` 単一プロセス `ClearSessionRegistries()` 分離（`StructArrayAggCastDateStarPreservesArrayDateType:2546`, `InsertSelect...:434`）、`tpcds q58` / `q6 --numeric`、`oor_append`、`IC-04`、`R-5` P2、`R6-DI-05` 混合直接マップ、`BuildDictCodeJoinIndex` `str_to_code` 再構築省略、`R6-DI-04` wide `u16`/`u32`、`DI-19`、相関 `* REPLACE (10/x)` `HighIR` `origin=1.1` vs `1.2`。

## 3. 六つの Wave

次表は規則の主な導入先と検証の対応を示す。規則の接頭辞 L はループなどの規則を表し、実行時の再計画レベル L0・L1a とは区別する。複数の Wave にまたがる条件は、最初に利用する変更で検証する。

| Wave | [77 の規則](77-optimization-rules.md) | [78 の主な検証項目](78-verification.md) |
|---|---|---|
| 0 | U3 の既存不具合、M1〜M5 の現状測定 | LG・TG、LN-02・14、TL-00 |
| 1 | U1〜U3、R1〜R7 | LN-01、03〜07 |
| 2 | C2、E1〜E7、S1〜S5 | LN-01、08〜10、12 |
| 3 | R9〜R10、K1〜K7 | LN-02、05、11、14、TL-01・05・07 |
| 4 | C1・C3〜C6、L1〜L7、M1〜M5 | LN-09〜13、15〜17、TL-05・07 |
| 5 | R8、L8、R10 の並列適用 | LN-18、TL-00〜04・07。分散移行時に TL-06 |

*(上表の `R4, R6, R7, R8, E2, E7, K1, K5, L5, L8` は [77 §4.0](77-optimization-rules.md) で分割・永久予約された旧親 ID を指す。)*

### 3.1 優先順の再編（2026-12-21: 旧 `W0–W5` ↔ `Step 0–4` / 統合 `Wave A–E`）

[77](77-optimization-rules.md) の 86 原子規則化と §2.1 の IR 実測に基づき、**W2.2 の残余 152 組込み関数の個別移植を一時停止し、Step 0–2（IR 品質・脱 postorder・融合/明示 SIMD）を前倒しする**。旧 `W0–W5` の作業 ID と検証履歴は維持しつつ、実行順は下表の統合 `Wave A–E`（`Step 0–4`）で管理する。

| 統合 Wave / Step | 主な旧 Wave | 対象規則（[77](77-optimization-rules.md)・86 原子規則） | 主な置換・削除対象 | 状態 |
|---|---|---|---|---|
| **Wave A / Step 0**（即効の足枷解除＋Cascades P0） | W0.4、W4.1 先行 | `M2, M6, S6, M7, L7`(GP), `M4`(8 B 比較), `M5`(C0/`O2`), `M8`(一部), `R4b`, `L8a`(一部), `R5`(6 演算子) | `inttoptr` 呼出 13 箇所、共有 `call_result` `alloca`、`JitBatchKernel` LLVM 生成、未使用 `PackedBucket`、毎バッチ `make_unique`、`ZigZagJoin`、`SortAggregatePlan` | 完了（`56b4afab`、§2.1 の 3 課題は後続修正中） |
| **Wave B / Step 1**（IR/型基盤＋Stats v8/CE） | W1.1–1.2、W2.1、W4.1 | `U3`, `E8`（`kImm`/`kFrameSlot(eq_group)`）, `C8`（`kDerivedFrame`: `kLikeDesc`/`kInSetDesc`/`kSliceHeader8`）, `M5`（Tier A/B/D）, `G1–G6`, 明示マスク SSA（`kMask`/`extra_operands`）, 最小 `StageProgram`（`kErrorBarrier`）, `R1`/`R4a`（最小接続） | `NeedsPostorder`/`kInProbe`/`third_operands`、旧 `kLiteral`・毎バッチ `BindLike`/`BindIn`、`PlainStringComparable`/`LooksLikeTimestampText`、`TinylambNumericLeaf` 毎行確保、`TLSTATS v7` | 進行中（B.3/B.2c 完了待ち） |
| **Wave C / Step 2**（垂直融合・明示 SIMD＋RBO/CBO 分離） | W2.1、W4.1、W4.3 | `E1, E2a–b, E3, E4, E6, L1–L4, L5a–b, L6, L9, L10, L13, K5a–b, M1, M3` | 旧 `JitBranchlessProgram`、`FilterOp::TrySelectProject` 1 ペア特例、`StageResult` 二重コピー、`uint8_t` NULL 再パック | 完了（`31199e87`） |
| **Wave D / Step 3**（結合/集約/文字列＋単一 Memo/非相関化） | W2.2–2.3、W3.1–3.3 | `R11, R6a–b, K1a–b, K2–K3, K7–K11, L11, L7`(AMAC), `S1–S5, E5, E7a–b, E9–E13, M4`(タイル ABI) | 単一行 `JitProbe` 呼出（廃止済）、`JitGroupAggSlot`（`K4` `ef62c5bc` で廃止済）、`BytecodeProgram`（W2.3 進行中） | 完了（`5666c2d3`、最終ゲート 5/5 clean） |
| **Wave E / Step 4**（圧縮/OOC/並列/共有＋Memo 刷新/DPhyp） | W1.3、W4.2、W5.1–5.3 | `E.1`: Memo/Search/DPhyp/CD-C/PSP/`stats_epoch`/RPT+/`K6`/`L8b`/`R7c`; `E.2`: `C1–C7, L14`(`PlanCodecStage`), `R2`, `R3`(拡張), `R7c`(scan fence), `R7d`, `R8d`, `R10`, `R12`, `SearchIndex` CBO, `limit_count` `optional<size_t>`, `MJ/HJ` 対称コスト, `EmitGroupAgg` prefetch, `kCallTile` 実行 | `RunPackedSelection` RLE 行ループ（均等 subrun 評価化）、`search_rows_` 一括物質化、`TINYLAMB_GROUPED_ROUTE`、`BytecodeColumnView`/`TryEvaluateColumnarBatch`（`-1,456` LOC） | 完了（`974ff207`、最終ゲート `d0c9c332`） |
| **Wave F / F.2**（残余結合・集約・PAX・拡張 RF/RPT・`tpcds_plan`） | W1.3、W3、W4.2 | `R4a`, `R8a`, `R8b`, `C3–C5`（`pipeline_ops.cpp`）, 拡張 RF/RPT（`kDouble`/`kBytes`/`kTimestamp`/`kDatetime`/`kInterval`/`kTime`）, `EagerAggOverJoin` `SUM`/`AVG`, `VECTOR_SEARCH` 葉化, `L12`（lowering フック未完）, `K8`（非 compact 限定）, `K11`（`plan/` 無変更）, `tpcds_plan` 改善 | 未使用 `MaybeBuildSurrogateDimTable`（compact 集約時）、`OocTransferFilterBuildSink` バイト数→`est_ndv` 誤渡、`LIMIT 0` 欠落 | 完了（`59ca58dc`、7,484/1/0、LLVM-OFF 10/10） |

**再編に伴う確定仕様（A3・A4・A6・A7）**:

- **A3（W2.2 個別移植の一時停止と汎用タイル ABI）**: `LambScalar` の postorder 制約と旧 ABI を残したまま残余 152 ID を個別移植する手戻りを避ける。残余 152 ID は Step 3（Wave D）で汎用タイル ABI `call_builtin`（`M4`）に一括収容してステージ分断を解消し、ホットな関数のみプロファイル根拠付きで順次インライン化する。
- **A4（`U3` 独立型化と D1/D2・ADR-0011）**: `TIMESTAMP`/`DATETIME`/`TIME`/`INTERVAL` を `VARCHAR` から分離し（`ValueType`: `kTimestamp=9, kDatetime=10, kTime=11, kInterval=12`、memcomparable 接頭辞 `12/13/14`、`Interval` は既存 `7` 維持）、`VARCHAR`（`Collation::kNone`・非 JSON）比較の直接 IR 化を解禁する。
  - **D1（9 桁 ns 必須）**: 既存の `kExtractNanosecond`・12 桁 ps → 9 桁 ns 切捨て契約のため 8 B µs へ縮小しない。`kTimestamp`/`kDatetime` は 16 B `{int64_t seconds, int32_t nanos}`（`nanos ∈ [0, 999'999'999]`、非負正規化、`ValueStorage` 16 B union 収容）、`kTime` は 8 B `int64_t` ns（`[0, 86'400'000'000'000)`）。PGWire binary（OID `1114/1184/1083`）は境界で `÷ 1000`（µs）、text（`format=0`）は 9 桁 ns を保持する。
  - **D2（24 B `IntervalValue` 維持）**: `INT64_MAX`/`INT64_MIN` 日・月および広域 `YEAR` 契約のため 16 B へ縮小せず、24 B `IntervalValue` を `OwnedValuePayload`（`Kind::kInterval = 3`）で保持して `sizeof(Value) <= 32` を維持する。
  - **`StringSlice`・`Decimal64/128`**: `StringSlice` は全構築点のゼロ埋め監査後に 2×`u64` 比較を解禁する。`ValueType::kNumeric` は単一論理タグのまま、`ColumnVector` 物理格納に `kDec64`（`p ≤ 18`、8 B）/ `kDec128`（`19 ≤ p ≤ 38`、16 B）を追加する（混在スケール・`BIGNUMERIC` は一般格納へ戻す）。
  - **ADR-0011 版上げ**: `<db>.db` v5→v6、WAL v9→v10、TLCS v3→v4（`kTlcsMagic="TLCS0001"` は版不一致検知のため不変）、統計 `TLSTMET7`→`TLSTMET8` のみ更新し、`TLBK`/`TUPO`/`TLR2`/`TLRB` は据え置く。`RowPage::IsColumnarStub()` を含む表やチェーン走査未完時は、版不一致 `.tlcs` を削除せず `kCorrupt` で fail-closed とする（一致する `.bak.*` のみ復元）。
- **A6（数値集約の優先順）**: `K5b`（`DOUBLE` / `ExactF64Sum` 3-limb SIMD レジスタ窓、ビット厳密）を Step 2（Wave C）で先行し、`E10`（`Decimal64/128` スケール代数）を Step 3（Wave D）に置く（`Decimal64/128` の物理格納・直接ロードのみ Step 1 で先行）。`ExactF64Sum`/`TwoSum` に対する `fast`/`reassoc`/`contract` は禁止する。
- **A7（セッション内 `CeFeedbackCache`）**: 同一セッション（`SqlEngine` と計画用子 `SqlEngine`）内の有界 LRU に `kComplete` 観測のみを保持し、次回計画時の `local_cost` 計算前に反映する（[74 §4.12](74-lambir.md)）。共有カタログ `TableStatistics`・キャッシュ済み `LambProgram`・別起動 `ExecutionFrame` への書戻しは禁止する。

### 3.2 統合改善ロードマップ Phase 0〜5（2026-12-22 改訂・現行の実行順）

Wave F 完了（`wave-f-base` = `7c4cde52`）以降は、旧 `W0–W5` / `Wave A–F` の履歴を保持しつつ、**Cascades（C）と LambIR/JIT（J）の 2 トラック並列**と自動ハードゲート `G0–G5`（[78 §5.1・§6.1](78-verification.md)）で Phase 0〜5 を実行する。主指標は**ウォーム OLAP 純 `exec_ms`（1T・8T）**、次点は `plan_ms`・`compile_ms`（OOC/RSS 退行禁止）。すべて **default-ON の単一正規経路**とし、各スライスは縦割り E2E（実 SQL 発火・4 者差分・旧経路の同一 Phase 削除）で完了する。

| Phase | トラック / 主な作業 | 主な同時削除 | 完了ゲート（[78](78-verification.md)） |
|:---:|---|---|---|
| **0** | **合同（`0-G`/`0-C1`/`0-C2`/`0-J1`/`0-J2`/`0-D`）**: 3 新設ゲート＋オフライン強化レーン、P0 誤結果/CE/過剰予約/不要スピル修正、**ADR-0011 ①**（永続 `layout_epoch`+`committed_mutations`）、`FreqScope` 直積格子・`FactStrength`、JIT 自爆解除（`C9`/`L17` 最小版・`kDivMagicI64`・`CompilerPool`・6 段 `compile_ms`）、**LLVM ≥ 21**、`Small+PIC` 試験、`EXPLAIN (IR)`、77/78/79/`expression/AGENTS.md` 改訂 | 重複 `SkipScanDistinct`、旧 `DpHypSolver`/`LinearizeGoo/Ikkbz`、未使用 `parallel_thresholds`/`PreferHybridHashJoin`/`PhysicalProperties::distinct`/`EstimateFactorJoin`、重複 `IntRange`、`JitProbe(kBytes)`、`CompileCallTile`、`bm.scan`、ダミー `PlanCodecStage`、LLVM `<21` 分岐 | **`G0`**: 49+4 プローブ誤結果/エラー 0、Q07/35/42/48 q-error `≤ 2`、再オープン過剰予約＆Q16/Q31 不要スピル解消、`vec_files ≥ 30%`、死にコンパイル 0、`null_rmw=bm.scan=0`、`check_wiring --phase 0`（`due G0=0`）、全 CTest（ON/OFF）＋10 検査＋ファザー＋静穏 A/B |
| **1** | **`1-S`（先行）**: 単一 `constexpr OpTraits`+`EffectSummary`、`cost_model.hpp` 全成分共有、`ImportHigh` 共有 `CanLower*`、`PartialAggMode` `NUMERIC`。<br>**`1-C`**: DPhyp CE/`cost_fn`・11〜32 表スター崖・`ikkbz_lindp`・63/64 表上限撤廃、`GroupCardinality` 決定性・B&B・`Memo` 課金、`ScoreForLimitProps` 一本化・Sort/Join/LMJ コスト統一、`trust_not_null=true`、`PredicateRank`、`ROLLUP` ラティス（`PartialAggMode`）、`R7a` `HashBuild` 相乗り。<br>**`1-J`**: 独立 **`TileView` 一括刷新**（6 正規表現・`L22`・整数スロット束縛・境界 2 アダプタ）、`U4a–d`（18 族 `StageProgram`・`PhysType`・`StageEditor`・単一 `EmitRegion<W>`・`Tier C0` コア）、`C13/C14/C8` 拡張、`E14/15/16/19/20`、`C9` 完全版、`S7/S8`、`L17/L18`（版別関数・遅延生成）、`M9–M12`（`Small`+2 GiB スラブ `JITLink`）、AVX-512 256 vs 512 A/B、Q13b 再判定 | 重複 `NoThrow`/純粋性/DSU、`ApplyLimitHint`、重複 Sort コスト/行バイト推定器、`LiftedCtes::cells`、`evaluate`/`eval_vec` 二重実装、`SsaLane` `i64` 詰込、全 `*Hint` サイドテーブル、64 引数ラッパ、パイプライン内部 `DataChunk`、単独 `JitProbe` LLVM 生成 | **`G1`**: `q18` 76 ステージ＆`plan_ms` 大幅削減（`<100 ms` 目標）、15 表スター/`N=100` 計画成功、`expression_jit_benchmark` 3×+、`(%rsp) < 5%`（`Tier D` 除く）、`.ltext=movabs_reloc=inttoptr=deref_drop=const_div_idiv=0`、`vpcompress` 発行、内部 `DataChunk` 0、`check_wiring --phase 1` |
| **2** | **`2-J`**: パイプライン平坦化、`P1` 縮小不動点、`Scan→RF→Filter→Map→Agg(ng==0)` 1 ループ（`K13`/`L9`/`L20`）、`GroupAgg` 1 パス（`K1b/K2/K3/K4/K9/E7b/K13/L6/L11/L16/R16`）、`Join` 刷新（`K2/K12/K14/K7/R6a–b/R13–15/L15/L7`、Wave F `K8`/`K11` 吸収）、ROF（`L19→L3→L14→L8a`、`S1–S5/S9/S10`）。<br>**`2-C`**: `EXPLAIN ANALYZE` 観測率 90%+、**ADR-0011 ② Stats v9**、CE/派生統計・`SargSet`・例外保存 2 レンジ包絡、`CREATE/DROP STATISTICS`、`ANALYZE` 列/サンプル率、自動 FD（32 列制限撤廃）、複合/`NOT ENFORCED` FK（`Estimate` 限定）、全入口無飢餓 Auto-Analyze、シンク単位 `kComplete` `CeFeedbackCache`、複数表/GB/`BETWEEN` PSP | `CompileFusedSumDouble`、単独 `EmitGroupAgg`、`LowerBatch` 2-op 特例、分裂 Join HT/ハッシュ（`Fnv1a64`）、Wave F 個別 `K8`/`K11` 側道、Stats v8 読書き、`kBigramDomain=1024` 固定推定 | **`G2`**: `scan_filter_agg`/`Q6`/`groupby_low_card`/`join_star_4way` 2.5〜5×+、`tpcds` `group_agg` SIMD `> 0`、観測率 `≥ 90%`、`ce_bench` 40k/200k 大幅改善、Stats v9 往復、Auto-Analyze 無飢餓、30 分 `sql_ooc_fuzz`、`check_wiring --phase 2` |
| **3** | **`3-C`**: 5 入口単一 `Memo` 化（`SELECT`/`WITH`/SetOp/全 `GROUP BY`/`GB+WINDOW`/`UNNEST`/`UPDATE`/`DELETE`）、ネイティブ `GROUPING SETS`/`ROLLUP`/`CUBE`（`R8c`）、構造ハッシュ `MExpr`＋`ColumnId` 完全移行＋`MergeGroups`＋単一タスクスタック Cascades＋`CTEProducer`/`CTEConsumer`＋順序 DFSA、CD-C＋非 inner `RelDpHypSolver`、1 パス・トップダウン D-Join 非相関化（`kMark`/`kSingle`＋Magic Sets）、ルール統合（物理 44→~24、式 62→~49、CBO 21→~15）。<br>**`3-J`**: **ADR-0011 ③ `TlcsFile` v4→v5**（FastLanes 1024 値 LE `kForBp`＋任意補助セクション枠）、`C1–C7` 完全接続＋`C2/C6` GCM＋`C10–C12`＋`L21`、`E10` `Dec64/128`・`E17` Temporal・`E18` `StringSlice` SIMD・`E9/E11–E13`・`UINT64`、型付き `tile_builtin` で `Tier C0` 完成 → **`BytecodeProgram` 完全撤去（W2.3）** | 孤立 sub-Memo 群、旧 3 重非相関化、`relations+tag` 文字列キー、重複・ベンチ寄り AST 書換え 5 件（A/B 同等後）、`join_associativity_*`、`BytecodeProgram`/VM（`TINYLAMB_DISABLE_BYTECODE` 含む）、旧 BE FOR、`JitPackedInput` `uint8_t*` NULL | **`G3`**: Q12/14/15/17/19–23/28/45/47/48 単一 Memo・非相関化、`tpcds` `plan_ms < exec_ms`、死にルール 0、`tpcds --numeric` 大幅短縮、`BytecodeProgram` 参照 0（LLVM-OFF 全合格）、`.tlcs` スタブ保護、**LOC 純減**、`check_wiring --phase 3` |
| **4** | **`4-J`**: `K15` JIT Sort/TopN・RadixSort、`K6` SIMD 境界/Two-Stack/Segment Tree、`R17` `Distinct`/`SetOp` 物理正規化、`K10`、`L23` `ColumnarOocSpill`＋`L8b`、`L24` `PartitionOwnedParallelBuild`、`R18`、`L12`（`K14`/`TileView` 統合）、`R8d` 共有走査、`R9`/`R10`/`R7c–d`、`M12` **非同期 Tier-up**＋`PlanCache` ハンドル保持。<br>**`4-C`**: 本格 `LpBound`、`IBJS`/`CS2`/決定論的 `FactorJoin`（単一 CE 優先順位）、`IndexSkipScan`/`IndexJoin` 拡張/`IEJoin`/並列 `MergeJoin`/ソート `SetOp`、`RPT+`、HNSW CBO（暗黙 ANN 置換禁止）、`MERGE` パイプライン化、コストモデル仕上げ | `OocDistinct`/`OocSetOp`/`OocSort` の `RowAt` 経路、`RecursivePartitioner::AddRow`・`ExternalSorter` `vector<Row>` 主経路、1B NULL `chunk_codec`、`MERGE` 非スピル `vector<Row>`、旧 `LpBound` 16K スタブ | **`G4`**: Q32/Q46 解消、`sort_window_topk`/`gbhc_*`/`ooc_spill`/1T→8T/コールド改善、非同期昇格タイミング切替ファズ 0 差分、`MERGE` 強制スピル完走、**`check_wiring.py` 一時 allowlist 0 件** |
| **5** | **先端結合・適応・MV・分散（すべて default-ON コスト選択）**: `5-1` `L1a` 適応再最適化（`L1b`/`L2` 凍結維持）、`5-2a` `Diamond Hardened Joins`（N:M）、`5-2b` `Yannakakis+`（非巡回）、`5-2c` `Parachute`（TLCS v5 補助セクション・`ENFORCED` FK のみ厳密棄却）、`5-2d` `Free Join`（巡回/多項）、`5-3` マテリアライズドビュー（`REFRESH`＋stale 追跡＋SPJG マッチング）、`5-4` `plan/distribution.cpp` 本 `Memo` 統合（単機ゼロオーバーヘッド） | `distribution.cpp` 独立ミニ Memo、MV 二重 `Prepare` | **`G5`**: 各専用合成ベンチで 0 差分＋発火＋A/B 勝利、既存全レーン退行 0、MV stale/回復合格、`distribution` 単体全合格、全 CTest＋10 検査＋30 分 `sql_ooc_fuzz`＋全規範文書同期 |

**ADR-0011 オンディスク形式版上げ（全 3 回に集約、旧版 fail-closed）**:

| 回 | Phase | 対象・版 | 主な変更 | 状態 |
|:-:|:---:|---|---|---|
| ① | 0 | `<db>.db`（`TLSMCKP1` v6→v7）、WAL（v10→v11） | 永続 `layout_epoch`（起動毎再シード廃止）＋`committed_mutations`（[page_format.md](../page_format.md)・[wal_format.md](../wal_format.md) 同期済み） | 着地済（`9fb31cb4`..`54796708`） |
| ② | 2 | 統計 v8→v9（`TLSTMET9`/`TLSTCOL9`/`TLSTFD09`/`TLSTSMP9`/`TLSTEXT9`/`TLCSST09`） | gap-aware hist、厳密 `min/max` 分離、`is_unsigned_`/`is_json_`、`>64B` MCV、`>16K` `L_p` ノルム、`CS2` 枠、索引/物理/bigram DF/複合型/多列統計、遅延デコード | 着地済（`1be52606` / `3fd34063`） |
| ③ | 3 | `TlcsFile` v4→v5（`PaxChunk` `kForBp`） | FastLanes 1024 値 LE 配置（`kPaxSchemeCount == 11` 維持）＋`Parachute` 用任意タグ付き補助セクション枠。**`RowPage::IsColumnarStub()` 表の版不一致 `.tlcs` は絶対削除せず `kCorrupt`** | 着地済（`29eba9bf`、JIT 有効化 `10373784`） |

### 3.3 後継トラック: Scale-Up Phase 0〜4（SF=10/30 常駐逆転解消 ＋ 2/4 GiB 代理 OOC）

Phase 6 完了後の `opt/unified-v3` **`1c44a2a1b`** を Scale-Up Phase 0 ベースライン SHA とし、SF=100 直接反復に代えて **SF=10 / SF=30 常駐（Lane R1）＋ 2 GiB / 4 GiB 制限代理 OOC（Lane O1 / O2）** で常駐性能逆転と OOC スピル増幅を解消する。AMAC（`L7`）と L1 Micro-Buffer（`L3`）はエミッタ手書きではなく、`LambSSA` の単一汎用変換パス **`L25`**（[74 §6.9](74-lambir.md)）として自動化する。

#### 公式受入ベンチマークレーン（TL / DD 対称）

| レーン | SF × メモリ制限設定 | `storage / RAM` 比（TPC-H / TPC-DS） | 対応する負荷 | 目標・合格ライン |
| :--- | :--- | :--- | :--- | :--- |
| **Lane R0**（回帰ガード） | **SF=1**, RAM 無制限（既定） | L3/RAM 完全常駐 | 小 SF 優位性の保全 | SF=1 既存勝率を維持（悪化 `≤ 2%`） |
| **Lane R1**（常駐 L3 超過） | **SF=10 / SF=30**, RAM 16–24 GiB（常駐） | L3 超過・DRAM 遅延支配 | SF=10〜30 速度逆転の直接再現 | **TPC-H SF10/30 `≤ 0.90×`**、**TPC-DS SF10 `≤ 1.00×` / SF30 `≤ 1.15×`**、**BigBench SF10/30 `≤ 1.00×`**、**StatsCEB C2/C3 個別 `≤ 1.00×`** |
| **Lane O1**（高速代理 OOC） | **SF=10**, `TINYLAMB_MEMORY_LIMIT_BYTES=2147483648`（**2 GiB**） / DuckDB `2GB` | **1.66× / 1.34×**（SF100 @ 24 GiB の `1.40× / 1.01×` に対応） | SF=100 @ 24 GiB の代理再現 | 全クエリ完走、`spill_bytes` 50% 以上削減、DuckDB 比 `≤ 1.5×` |
| **Lane O2**（ハード代理 OOC） | **SF=30**, `TINYLAMB_MEMORY_LIMIT_BYTES=4294967296`（**4 GiB**） / DuckDB `4GB` | **2.51× / 1.86×**（SF150〜200 @ 24 GiB 相当） | SF=100〜300 多段 Grace スピル・完走率検証 | TPC-H 22/22 & TPC-DS 99/99 完走、Grace 再パーティション回数削減、DuckDB 比 `≤ 1.8×` |

- BigBench / StatsCEB の High-NDV OOC 検証では同レーンに `TINYLAMB_MEMORY_LIMIT_BYTES=1073741824`（1 GiB）または `TINYLAMB_QUERY_MEMORY_BYTES` キャップを併用する。
- StatsCEB は合計値で劣化が隠れるため、個別クエリ（C2/C3、TPC-H Q1/Q3/Q6/Q7/Q8/Q9/Q10/Q13、BigBench B1/B3/B5、TPC-DS p90/worst）を追跡する（[summary_12suites_5db_sf300.json](../../benchmark/comparison/reports/sf300-5db/summary_12suites_5db_sf300.json)・[per_query_sf100_32t.json](../../benchmark/comparison/reports/lakeserve/per_query_sf100_32t.json) 参照）。

#### 段階的実装フェーズ（Scale-Up Phase 0〜4）

各 Phase はビルド・テスト・4-way パリティ（[78 §5.2](78-verification.md)）・Lane R0/R1/O1/O2 比較を完了してから次へ進む。

| Phase | 対象規則（[77](77-optimization-rules.md)） | 主な作業内容 | 主な対象ベンチマーク / 完了条件 | 状態 |
|:---:|---|---|---|---|
| **0** | 仕様先行（`E21, E22, K16, K17, L25, L26, M13` 登録） | `77`/`74`/`78`/`79` 改訂。ベースライン **`1c44a2a1b`** で Lane R0/R1/O1/O2 基準計測と `check_jit_ir_gate.py` 拡張項目（レポートモード）を記録 | 4 文書同期、ベースライン数値と拡張レポート記録完了 | 完了（`b3323ae68`, 4 コミット, `P0:0 P1:0`） |
| **1** | `M13`, `E22`, **`L25`**, `K17`, `K7`, `L26` | 契約ベース `RunLicmPass`・`is_volatile=true`/`deref_bytes=0` 撤廃・`.bc` 全面接続・`L6` ループ役割タグ、構造化 Unswitch/デッド領域除去/`O(1)` RAUW、汎用自動 AMAC＋N 段 Micro-Buffer パス `L25` 導入（`enable_micro_buffer = false` 撤廃）、Composite/StarStep モノモーフィズム、演算子横断ハッシュ再利用、L3 閾値動的切替 | SF=10/30 TPC-H Q3/Q7/Q8/Q9、BigBench B3、StatsCEB C3、TPC-DS 多キー結合の逆転。手書き特殊化を削減しつつ汎用パスで達成 | 完了（`9db873cbf`, 25 コミット, `P0:0 P1:0`） |
| **2** | `L1`/`L16`, `E21`, `E7a`, `L9`, `K16`, `K5b`+`L6`+`L11`, `R12`+`L24`+`L8b` | `Scan→Filter→Map→Reduce/GroupAgg` 単一 `StageProgram` 融合、ZoneMap+`DoubleRange`+`KnownBits` 配線、`kConstSliceLut`、Tiny-NDV レジスタ私有化＋単一 `gids[]` パス、Mid-NDV 疎コミット、多鎖 ILP・SIMD `TwoSum` 非離脱昇格・`miss_idx[64]` 一括挿入、High-NDV 2 段 Radix-Partitioned Local Agg＋JIT SWC 散布 | SF=10/30 TPC-H Q6/Q1/Q10/Q13、BigBench B1/B5、StatsCEB C2。**Lane R1 全 4 スイートの逆転解消** | 完了（`63fdc2dd8`, 13 コミット, `P0:0 P1:0`） |
| **3** | `L12`（`kJoin`）, `R9`（Hash Join）, `R7a`, `L8b`/`L23` | `BindPartitionChains` の `HighOp::kJoin` 除外解除（`Join→Join` / `Join→GroupAgg/Distinct/Window`）、Join 通過 `RowRef` 遅延実体化＋最終段 `L25` AMAC Gather、複数 Join RF の選択率順融合、Grace Hash Join の `kRadixScatter` JIT SWC 化 | **Lane O1（SF=10 @ 2 GiB）/ Lane O2（SF=30 @ 4 GiB）** で `spill_bytes` 半減・完走率 100% | 完了（`9c3702ed3`, 25 コミット, `P0:0 P1:0`） |
| **4** | `C10`/`A2-4`, `C3`/`C4`/`C5`/`C7`/`C11`, `L2`, 拡張 `G5` | `kLoopRun` 本番接続（`7c2c33f7a`）＋`kDouble` RLE 集約（`72d4c1818`）、`EvalPaxSubRegionIntBetween`（`284b0e8b2`/`bc8bea2ba`）、`L2` 既存 `WireMultiConsumerFanout` 正規化、`kFlatPairs` `512 MiB`/`256` 行ゲート（`8714a3410`）、`ga.chk.fp` 畳み込み（`07317c5d1`）、拡張 `G5` `--aggregate-scale-up --strict-scale-up`（`43c24edc9`） | `aggregate_strict_fu` 6/6 追跡規則稼働（`rc=1` は既存 `sql_g5` 2 障壁のみ）、CTest `9,027/9,028`、4-way パリティ `25/25`、O2 `tpcds_sf30_4g_32t` `94/94`（`spill=0B`） | コード完了（`07317c5d1`, 8 コードコミット + 文書同期、`0f7508bd` R1 レビュー待ち） |

#### 延期したフォローアップ・検証範囲注記（Phase 4 時点）

- **`R12`/`L24`**: 厳密 JIT ベースの取り込み時 2 相 Radix 局所集約（純 C++ 試作 `28181472c` は Phase 2 A/B 後に破棄）。
- **`R9`**: 退避安全な Grace 広幅ペイロード側セグメント分割（常駐多段 DHJ + 退避フォールバックは着地済み）。
- **`OpKind::kRfApply`**: `expression/` 側降格。
- **`CompileFusedGroupedAggStage`**: `ng > 0` 向けインラインフィルタ。
- **`expression/jit_probe.cpp`**: 残り未移行カーネル（`kTupleMultiInt64` / `kTupleComposite` / `kStarStepDirect` / `kFlatHeads` / `kFlatFirstHit` / `kSwiss16`）。
- **`LowerWhileChainToAmacRing`**: 1 段支配のハッシュ探索における約 22 ns/行のリングオーバーヘッド。
- **`GroupAgg` `%rsp` 改善**: 構造的 `%rsp < 5%`（現状 `rsp=6.60%`、worst `tinylamb_group_agg_exec$tl33=13.16%`、`compile_max=41.19ms`、`dom_latch=0`）。
- **`expression/jit_scalar.cpp:pin_defer`**: 広ループ分割（現状 `hot_loop_load_volatile=2` を実測残置；無効化時 `20.05%` `%rsp`）。
- **計測範囲注記**: オフライン A/B は L0 ベースライン `1c44a2a1b` との比較のみ（外部 DuckDB 実行なし、SF=100 スポット検証は未実施）。

*(各 Phase 共通の必須ゲート: 4-way 差分パリティ［AST / `Tier C0` / `Tier D` / `Tier A-B`、`ExactF64Sum` ビット完全一致］、`differential_test` / `lamb_ssa_test` / `stage_opt_test` / `jit_test` / `sql_ooc_fuzzer`、全常設リント＋`check_jit_ir_gate.py`、`roadmap_bench.py`＋`bench_gate.py` による pure `exec_ms`・1T→32T スケーリング・peak RSS・`spill_bytes`・行件数差分 0 確認。)*

### Wave 0　意味の統一、検証と計測（P0a〜P1a、P3a、P5a）

| ID | 着手条件と作業 | 完了条件・置換対象 |
|---|---|---|
| W0.1 | 現行経路の反例を固定。計算キー・先行引数があっても厳しい順序要求を優先し、分割走査設定をセッション・共有プランキーに反映 | 引数順と設定切替の回帰試験。弱い要求による上書きと古いプランの再利用を排除 |
| W0.2 | `AVG(INT64)` の分子を Int128、分母を非 NULL 件数とする。正確な商を最後に一度だけ DOUBLE に丸める。共通の確定関数から通常・compact・重み・並列・退避・DISTINCT・Window・JIT へ展開 | 空は NULL、2^53 境界、相殺、INT64_MAX の反復、除外・逆更新・再読込を検査。整数の逐次 DOUBLE 変換を撤去。SUM の最終 INT64 検査を AVG に課さない。`AVG(CAST(x AS DOUBLE))` は従来の浮動小数点契約 |
| W0.3 | [78](78-verification.md) の Lean 検査と TLC 構成を修復。既存定理の仮定、実行される検査、未接続の資産を区別 | 意図的な欠落と誤った前提で検査が失敗する。既存の不十分な検査を置換し、基準のログを保存 |
| W0.4 | 無負荷時に上記比較を実施。`EmitStage`・`EmitGroupAgg` の最適化前後の IR、行数推定と実測、列幅、読書量、最大区画、退避、RSS、停止理由を採取 | EXPLAIN と実行を対応付け、失敗も記録。重複計測を統合。32 bit 境界、ファイル単位のマップ拒否、一行更新との混載を小規模で再現 |

**W0.1 の回帰修正済み**。分割走査設定は `42d9e617`、順序要求は `0954df07`。LLVM 有効の非 scale CTest は 6,902 件中 3 件スキップ、失敗 0 件。

**統合後の意味検査**。`431c6408` と `43c6cba5` で Cascades v2 を取り込んだ。スキーマなしの簡約で、ゼロ除算を含む同一式の IS DISTINCT FROM と IS NOT DISTINCT FROM がそれぞれ 0 と 1 に化ける反例を [DistinctSelfComparisonKeepsOperandErrors](../../expression/rewrite_test.cpp) に固定した。`db913121` で両辺が同じ対応型の列と確認できる場合に限定した。LLVM 有効・無効で式書き換えと差分試験各 156 件を実施し、無効時の 2 件スキップを除き成功。

**統合検証**。`636283c3` と同じ実装で LLVM 有効の非 scale 全体 7,050 件中 7,047 件成功、3 件スキップ。SQL・式・退避オラクルは 31・718・5 回完走した。統計形式 v7 で再構築した [TPC-H SF1](../../BenchmarkHistory.md) は 1T・8T とも DuckDB と 22 問一致し、選択・射影の JIT 実行を確認した。リベース後の `64485261` でも全問一致。LLVM 有効の非 scale 全体は 7,047 件成功・3 件スキップ、無効の関連試験は 1,100 件成功・2 件スキップ。SQL・式・退避オラクルは 88・2,936・13 回完走した。共有ホストでの結果のため、W0.4 の無負荷時の比較は残る。

| 項目 | 実装・検証記録 | 残る確認 |
|---|---|---|
| W0.2 | `b33f69fc` で共通の整数 AVG 確定処理を導入。相殺、同距離の丸め、明示 CAST、DISTINCT、2 worker の部分和、退避した窓、JIT のバッチ境界を検査。`c4321939` で退避後の移動窓と EXCLUDE CURRENT ROW を追加。`3faed917` で通常の ROWS 窓の INT64_MIN 逆更新を検証 | [78](78-verification.md) の LN-14 と C++ の対応、全呼出元の前提 |
| W0.3 | Lean `9fd73730`・`44320b78`、参照検査 `962250e0`、TLC `9a476d39`・`edf829e7`。[TLC 92/92 構成](78-verification.md) が期待と一致。`fixed_2pages` はチェックポイントから再開し、異なる 798,753,908 状態、未探索 0 で終了 | 未解決の Goal と C++ 側の前提、有限モデルと実装との対応 |
| W0.4 | `82a2b6d1` で同じコンパイルから `.pre.ll`・`.ll`・`.o` を取得。スカラーと集約の前後計 6 モジュールを LLVM 21 の opt でも検証。[TPC-H SF1 の記録](../../BenchmarkHistory.md) は共有ホスト上の暫定値 | 負荷を分離した 12 スイートの計測と混載・資源の追跡は後続の検収時に行う |

### Wave 1　関係 DAG と解析（P0b〜P2b、P3a）

| ID | 依存と作業 | 完了条件・置換対象 |
|---|---|---|
| W1.1 | W0.3。既存の編集・検証に G1 頻度、G2 値域、G3 物理特性と要求、G4 効果とエラー、G5 表現と別名、G6 演算特性を接続 | 共有入力の要求は集合で合流し、全順序の最大値で潰さない。編集後の部分再解析と全再解析が一致。重複した局所判定を撤去 |
| W1.2 | W1.1。U1〜U3 は上流で扱う。LambIR では正規化、縮小の不動点、予算付き展開、再検証を分離し、[77](77-optimization-rules.md) の 86 原子規則（旧 48 規則から改訂）を各 Wave の利用者と一緒に接続 | 規則別に採否と失効を追跡。循環、共有枝の片側編集、未知、拒否で元の有効な計画を保持。移した lowering の判定を削除。結合順探索は Cascades に残す |
| W1.3 | W0.4 と W1.2。列需要、順序を利用する DISTINCT、重複度、完全な runtime filter の転送、集約前の削減を優先 | 外部結合・空・NULL・未完の区画・退避で誤棄却ゼロ。不要な payload と再ハッシュを削減。削除する側のエラーと副作用も保存 |

**W1.1 の進捗**。G1 は `226b1ad9` で直接の入力とクエリスロットを区別し、フィルタと各出力の束縛を JIT 呼出前に確認する。W2.1 の [InstMeta](../../expression/lamb_scalar.hpp) で値と制御の依存を含む Static / Query / Row を伝播する。[短絡と回復の検査](../../expression/jit_test.cpp) を追加した。より細かい実行単位の識別と、エラーや副作用を伴う式の移動可能性の判定は残る。G3・G4 は `4ae86e15` で行数上限の由来を命令に結び、RPT と lowering で束縛済みの評価条件を共有する。G6 は `7b0609ee` で集約の状態共有、重み、グループ省略を別々に判定する。`fe95c4e7` で共有列への値・NULL・バイト長の要求を集合和で伝播し、物理列数と最終利用は列ごとに判定する。列参照のない集約は行の存在、単純な COUNT(列) は NULL の有無を要求する。[CountSeparatesRowNullAndValueDemand](../../executor/high_ir_test.cpp) で DISTINCT と計算式の値要求も検査する。辞書コードとハッシュの要求、物理表現と別名、全演算の特性は引き続き必要。

行数解析では、変更した命令とその利用先だけを再計算する。複数回の編集で重なる失効範囲を統合し、共有する利用先の再計算数と全件解析との一致を検査する。述語・順序・列要求などの部分再解析は残る。

`ccda71a4` で G2 の行数上限は集合演算の多重度と左入力を複製しない二入力結合に対応した。共有する生成元の使用回数を保持し、合計の桁あふれでは未知に戻す。値域・既知ビット・NULL・同値類の一般の伝播は残る。

G2 の二入力結合では、両側の上限から [内部・外部結合の最大行数](73-execution-contract.md) を求める。片側の空が証明された場合は、保存側の正確な件数と走査元を引き継げる。[Lean と実行試験](78-verification.md) で NULL 拡張、入力が空の場合と固定幅の境界を分けて確認した。

**W1.2 の進捗**。`f102db1c` で R3 の重複述語と R7（現 R7b。以下の履歴記録中の R7 も同様）のソート上限を同一版で前後から解析し、検査後に一度だけ版を更新する。R3 の判定で残余条件が空になる場合は、同じ版の R7 がそのフィルタを越えて行数要求を伝える。全出力の評価を省略できる射影も、R3 と同じ束縛・効果の検査で通過する。上限を縮めても残る行に対する R3 の根拠は変わらない。再編集では削減前の述語を復元し、付け替えた入力で再証明できた場合だけ削減と上限の伝播を行う。R3 の重複述語と R7 のソート上限について、命令ごとの採否と停止理由を EXPLAIN に表示する。一般の規則間の不動点、展開予算、他の規則への記録の拡大、版をまたぐ失効履歴は未完了。

R7 は DAG 内で同じソート出力を読むすべての利用者から有限の要求が届くと、各枝の OFFSET を含めた最大の要求で上限を決める。連結順の UNION ALL は列要求と同じ検査で各入力へ同じ上限を渡す。共有 CTE は引き続き境界とする。全件を読む辺が追加された場合の復元と、最小値では結果を失う反例を [78](78-verification.md) で検査する。

**検証記録**。`3faed917` で LLVM 有効の非 scale CTest は 6,925 件中 6,922 件成功、3 件スキップ、失敗なし。LLVM 無効では共有列変更後の HighProgram 172 件と、逆更新変更後の窓・集約 8 件が成功した。整数 AVG の移行中に実行した 30 分の退避ファジングは 194 セッション、49,873 回の照合で不一致なし。最終変更後にも SQL オラクル 50 回、退避オラクル 6 回を別途実行した。

**最初の検証例**は TPC-H Q20 相当の集約越しのフィルタ転送。`SUM(l_quantity)` は DOUBLE。除外される群も含めて、入力の有限性、積算の安全性、確定処理を含む全評価の省略可能性を証明する。行数上限には保証された境界を使う。推定だけなら変換を見送る。入力行数と群数の前後差を実測し、SQL 名による分岐は設けない。

**W1.2 の R3**。[整数の範囲条件](73-execution-contract.md) から後続フィルタの含意と矛盾を判定する。入力変更時は削減前の述語から再解析する。[証明と機械整数の検査範囲](78-verification.md) を参照。[BoundFollowsOnlyDirectMapOutputsAndGroupKeys](../../executor/high_ir_test.cpp) で射影と集約キーを通過する直接列と計算列を区別し、エラーを隠す簡約と同一 AND 内の循環した根拠を拒否する。[OnlyEnforcedIndexPredicatesEstablishRanges](../../executor/high_ir_test.cpp) で通常・被覆インデックスの残余条件を照合した。一般の式の値域、走査時の圧縮列の保証については引き続き検証する。

**W1.1 の G2・G3**。集合演算の [範囲の合流](73-execution-contract.md) と列要求、実行時フィルタの転送で型の一致を同じ規則で検査する。[SetBoundsRespectAllBranchesAndOperandOrder](../../executor/high_ir_test.cpp) は 6 演算で共有入力、未知の枝、左右の非対称性、異なる整数幅を確認する。

**W1.2 の R4（現 R4a）**。最大 1 行の入力で ORDER BY、TopN、DISTINCT を省く。[上限と入力消費の条件](73-execution-contract.md) を編集後に再検査し、[Lean の恒等性](78-verification.md) と [SingletonBlockersForwardRowsAndLoseTheirCompletion](../../executor/high_ir_test.cpp) で空、1 行、再束縛、完了通知を検査する。一般の空枝の簡約、外部結合の NULL 補完と JIT 費用の抑制は残る。

**W1.3 の列要求**。G3 の要求と R7 の式を省略できる条件を混合射影でも共有する。不要な安全な式を削除し、失敗し得る式と評価順を保持する。[実行契約](73-execution-contract.md) と [Lean の前提と反例](78-verification.md) を参照。固定幅の境界と領域を含む混合射影は全列を保持する。

**W1.1・W1.3 の式内部の要求**。G3 が分岐と演算の引数をたどり、列ごとに NULL、バイト長、値の和集合を取る。[NestedColumnDemandsDistinguishLengthsFromValues](../../executor/high_ir_test.cpp) では STRING の文字数と BYTES の長さ、複数の読み手、計算結果に対する NULL 判定を検査する。辞書 ID・ハッシュの要求、要求に応じた格納表現の選択は残る。

**W1.1・W1.3 の増分ソート**。G3 と R5 で入力の接頭辞を再検証する。入力の付け替えで順序保証を失うと [全キーのソートに戻す](73-execution-contract.md)。[RebindingLostIncrementalPrefixRestoresTheWholeSort](../../executor/high_ir_test.cpp) は直接および Slice 越しの付け替えで、離れた同一キーを集め、後続の DISTINCT ON が各キーで正しい先頭行を返すことを検査する。

`2b4de838` は LLVM 有効の非 scale CTest 7,026 件中 7,023 件成功・3 件スキップ。対象試験は有効で 650 件成功、無効で 557 件成功・93 件スキップ。SQL・式・OOC の各ファザーは 72・2,190・15 回で異常終了なし。

**W1.3 の隣接 DISTINCT**。物理プランの SortDistinctPlan も [同じ順序解析](73-execution-contract.md) に統合した。以前の計画で隣接処理を選んだという情報を廃止し、取り込みと編集のたびに入力の順序から導出する。[PhysicalSortDistinctRechecksContiguityAfterEditing](../../executor/high_ir_test.cpp) はソートを迂回する入力変更、古い証明の拒否、離れた重複と NULL の排除を確認する。

**W1.3 の退避後の順序**。順序を復元する OOC DISTINCT でも G3 に入力順を残す。[OrderedDistinctKeepsItsPrefixAcrossSpill](../../executor/high_ir_test.cpp) で全列の重複排除から次の DISTINCT ON に渡す接頭辞、強制退避とメモリ内の両方で 64 キーの出力順を検査する。

| 順序解析の変更 | LLVM 有効・非 scale 総数（各 3 件スキップ、失敗なし） | 対象試験の成功数（有効 / 無効、無効時は別に 93 件スキップ） | SQL / 式 / OOC ファザー実行回数 |
|---|---:|---:|---:|
| `fc4a5d3b` 隣接 DISTINCT の導出 | 7,027 | 651 / 558 | 87 / 3,099 / 11 |
| `5330aa29` 退避後の順序伝播 | 7,028 | 652 / 559 | 84 / 2,674 / 12 |

**W1.3 の順序伝播**。R5 と集約への TopN 要求が、混合射影の直接参照を同じ規則でたどる。計算列があっても順序の接頭辞を保持し、[DISTINCT ON の実行試験](../../executor/high_ir_test.cpp) で先頭行の選択と後続行のエラーを検査する。[projected_run_head](../../lean/TinylambOpt/Execution/DistinctOnTop1.lean) でキーが連続する入力について、直前行との比較と最初の出現の同値性を示した。

**W1.3 の列需要**。SEMI・ANTI と右ビルドの NULL 対応 ANTI は条件を満たせば右の比較キーだけを要求する。[左ビルドの試験](../../executor/high_ir_test.cpp) は右のキーの前に不要列を置き、左の重複行と NULL、異なる左右の列数、1 行ずつの再開と退避を検査する。[ExistenceJoinBindsOnlyBuildKeysAndKeepsProbeLayout](../../executor/high_ir_test.cpp) でルートと射影下、複合キー、重複、NULL、空のビルド、残余述語による抑止を検査する。[project_build_keys](../../lean/TinylambOpt/Optimizer/SetJoinAndScalarRewrites.lean) はキーの再束縛が正しければ三値の比較列全体が保たれることを示す。

### Wave 2　複数出力 SSA と式の一本化（P3c、P4a、P5a・P5d・P5e）

| ID | 依存と作業 | 完了条件・置換対象 |
|---|---|---|
| W2.1 | W1.1。既存の 16 B `LambScalar::Inst` を核に、付加情報を `InstMeta` に分離。選択・投影・キー・状態更新を複数出力 DAG に束縛 | 通常実行と CodegenBuilder が同じ命令を読む。マスクと評価順を保つ範囲でロード共有、CSE、ループ不変式の移動。出力別の重複評価を撤去 |
| W2.2 | W2.1。短絡、相関呼出し、SAFE、可変長、時刻・期間、数値型、複合型を移行。全組込みを棚卸しし、安全なものからインライン化 | 非選択行を評価せず最初のエラーが一致。未インラインの関数は同じ命令から共通 ABI を呼ぶ。ベンチ外も差分試験し、重複 JIT と型判定を削除 |
| W2.3 | W2.2。全呼出元、非 LLVM ビルド、短命クエリ、キャッシュ再利用を確認 | AST オラクルとの全式差分と通常実行の非退行が揃ってから BytecodeProgram、VM、専用キャッシュとビルド参照を撤去。AST は維持 |

> **W2.2 個別移植の完了と W2.3 達成（`BytecodeProgram` 完全撤去）**: [78](78-verification.md) の全 286 ID（`kUnknown` 除く）のうち、`kCallBuiltin` 127 ID（325 シグネチャ）＋専用命令 7 ID は移行済み。残り **152 ID** は汎用タイル ABI（`TileBuiltinRegistry` 279/279 非制御 ID）へ `LambProjectionStage::tile_calls`（`cd3c1eb9`）および `ProjectOp` の `TinylambCallBuiltinTileWithSpec` 実行（`974ff207`）として接続済み。`dcd23751` で 0 呼出元の `BytecodeColumnView` / `BytecodeColumnSink` / `TryEvaluateColumnarBatch` / `EvaluateRow` / `HasSubstr` を先行撤去（**-1,456 LOC**）したのち、**W2.3** で純 AST ユーティリティ（`ScalarExpressionCacheKey`・`FreezeScalarBindings`・`AuditIsErrorFreePredicateForOrdering`）と `StageEvalEnabled()` / `SetStageEvalDisabledForProcess()`（`TINYLAMB_JIT_TIER=ast`、`query/plan_cache.hpp` bit 8 連動）を `expression/scalar_utils.{hpp,cpp}` へ移設（`5b9c563a..2d2cb1d0`）、全呼出元（`executor/`・`query/`・`scripts/`・`benchmark/`・`expression/`）を移行の上、`bytecode.{hpp,cpp}`・`bytecode_test.cpp` および `TINYLAMB_DISABLE_BYTECODE`（ならびに `RECIPROCAL_DIVMOD` / `ROW_IN_MASK` / `SIMD_IN_RANGE`）を完全撤去した。

**W2.1 の制御情報**。通常評価と LLVM で `InstMeta` の短絡条件・回復範囲を共有。EXPLAIN は値と制御の依存を含む Static / Query / Row の件数とメタデータ量を表示する。Block / SubRegion / Tile の識別、異なるマスク間の共有と一般の不変式の移動は未完。

**W2.1 の先行作業**。`eb08a740` で行の入力スロットを持たない演算式も、行ドメインの件数と選択に従って通常評価・JIT 実行できる。空入力時のエラー抑制、重複行、フレームの再束縛を検査した。

`11e8dfc7` と `1f2b9997` で数値の四則演算の複数出力 DAG を保持する。共有対象を符号反転、ビット反転、INT64 と DOUBLE 間の CAST・SAFE_CAST、数値の 1〜2 引数の組込み関数に拡張した。関数 ID と引数の個数、順序を共有の判定に含める。数値比較、NULL・真偽判定、XOR、剰余、シフトも同じ DAG に束縛する。検証・射影統合・通過行の再利用で同一マスク上の演算の判定を統一した。通常評価と CodegenBuilder が同じ命令列を読み、共通の入力と演算を共有する。定数の独立した再束縛、出力 ID の重複と並べ替え、直接参照列との混在、失敗時の列順は [73](73-execution-contract.md) と [78](78-verification.md) に記録した。`b7be421b` で LN-08 のうち列順のエラー再生を証明した。

**W2.1 の NULLIF**。数値・DATE の NULLIF は左右を評価する二入力命令として射影間とフィルタ通過行で共有できる。[Lean の共有条件](78-verification.md) に決定性とエラー伝播の前提を記録した。[SharedNullIf の試験](../../executor/high_ir_test.cpp) では左右の入れ替え、混合型の比較、符号付きゼロ、NULL の左辺と失敗する右辺を検査する。

**W2.1 の NUMERIC 中間値**。複数の固定幅出力が同じ行の NUMERIC の入力と計算結果を共有する。射影と集約の入力式を同じ DAG で束縛し、出力先は独立に保つ。[定数の再束縛とエラー順](78-verification.md) と [整数と浮動小数への集約](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) を検査対象にした。`1e9d1847` 以降はフィルタと射影でも、通過行で成功し同じ呼び出し中に寿命が保証される NUMERIC を共有する。

**W2.1 の可変長入力**。STRING・BYTES から固定幅の結果を作る複数の式で、入力列と同じ演算を共有する。[通過行とリテラルの再束縛](../../executor/high_ir_test.cpp) は文字数・バイト長・部分文字列の位置を一つの DAG で検査する。[LLVM のフレーム変更試験](../../expression/jit_test.cpp) は同じコードでリテラルの格納位置と内容を変える。

**W2.1 の可変長出力**。同じ入力から作る STRING・BYTES の中間値と結果を共有する。NULLIF の左辺と出力に同じ定義を使う場合の表現を [実行契約](73-execution-contract.md) に定め、[通常評価と LLVM の比較](78-verification.md) で後続の行と固定幅の出力を処理した後の値を照合する。異なる評価マスクにまたがる共有は残る。

**W2.1 の 3 引数の組込み**。16 B の命令を維持し、複数出力の SUBSTR・SUBSTRING・BYTE_SUBSTR の長さを [先行定義への参照](73-execution-contract.md) にした。長さが同じ場合だけ式を共有する。[第 3 引数だけを交換する検査](78-verification.md) で通常評価と LLVM の対応を確認する。

**W2.2 の REPLACE**。第 3 引数がテキストの呼出しを可変長結果の共通 ABI に追加。AST と同じ置換処理を使い、BYTES の戻り型推論も修正した。[混在型と出力長の検証](78-verification.md) を追加した。

**W2.2 の LPAD・RPAD**。通常ステージの第 2 引数を命令の型で判定する。整数の長さと任意の文字列パターンを LLVM と同じ可変長結果の呼出規約で渡す。[意味と上限](73-execution-contract.md) を AST と共有する。

**W2.2 の固定幅結果**。文字列入力専用の LLVM 呼出しを統合し、[最大 3 引数と型情報](73-execution-contract.md) を渡す。DATE_DIFF、DATE_TRUNC、NEXT_DAY、2 引数の LAST_DAY の評価で AST の日付処理を共有する。

**W2.2 の棚卸し**。[286 ID の分類](78-verification.md) を記録した。127 ID の 325 シグネチャで LambScalar 検証と LLVM コンパイルを確認し、専用命令の 7 ID と分けた。残り 152 ID の導線と、対応済み ID の未対応型・引数数を追跡する。

**W2.2 の正規表現**。照合・抽出・位置検索の 8 ID、20 通りの引数型を [共通呼出規約](73-execution-contract.md) に移行した。[通常評価と LLVM の差分](78-verification.md) は抽出の NULL と空文字列を区別する。置換の 2 ID、3 通りは出力長を先に求め、[割当済みの領域に直接書く](73-execution-contract.md)。配列を返す 3 ID は未移行。

**W2.2 の NUMERIC**。[実行契約](73-execution-contract.md) に 128 ビット係数と小数桁を保持する列・リテラルの束縛、選択された枝の変換と結果の寿命を追加した。[検証項目](78-verification.md) は混合演算、比較、CAST、条件式、NULLIF、エラー回復を含む。精度・小数桁を指定した CAST・SAFE_CAST、文字列からの変換、NUMERIC の再スケールを通常評価と LLVM に接続した。[NUMERIC を含む複数出力](../../executor/high_ir_test.cpp) から、射影と [グループなしの SUM・AVG・MIN・MAX・COUNT](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) に値を渡す。グループ付き集約の compact 状態と圧縮列の直接入力は残る。

**W2.2 の可変長結果**。[UPPER・LOWER](../../executor/high_ir_test.cpp) で Unicode の長さ変化、無効な UTF-8、BYTES、入れ子と grant 拒否を照合し、[戻り型](../../expression/function_call_test.cpp) を単一・二入力とも引数に合わせる。CONCAT、TRIM 系、REPEAT、部分列と左右の切り出しを共通の結果生成処理に移した。LLVM の `TinylambTextPair` を撤去し、引数の有無とエラー区分を `TinylambTextResult` に統一した。[TextResultAbiSeparatesCutsetsCountsAndLengths](../../executor/high_ir_test.cpp) は四つの処理を入れ子にし、空の切り取り集合、NULL、重複選択、負の回数と回復を AST と比較する。対応 ID の増減はない。

**W2.2 の NULL 定数**。比較と NULLIF の左右を共通の手順で束縛し、[型なし NULL の左右入れ替え](../../executor/high_ir_test.cpp) で数値・DATE・STRING、DISTINCT 判定、選択された剰余演算の失敗を照合する。

**W2.2 の動的 IN**。[動的な左辺を一度評価](73-execution-contract.md)し、定数集合の索引を使えない列や計算式の候補を、既存の等値比較と短絡 OR に変換する。通常評価と LLVM が同じ定義を参照する。照合指定のない STRING にも適用し、[長さの異なるリテラルの再束縛](78-verification.md) を検査する。BYTES 同士は比較・NULLIF・動的 IN に共通のバイト単位の比較を使い、LLVM でも長さと内容で判定する。照合指定のある比較の LLVM 化は残る。

**W2.2 の DATE**。日付の分岐とエラー回復を既存の制御命令に接続した。[DateBranchesKeepDaysAndRecoverOnlySelectedErrors](../../executor/high_ir_test.cpp) は日付の上下限、型付き NULL、未選択時のエラー抑止、選択時の失敗と回復を AST に照合する。専用命令を使うため組込み ID の増減はない。

**W2.2 の固定幅結果**。数値・文字列からの数値取得・数値への CAST が [共通の戻り値規約](73-execution-contract.md) を使う。位置や文字コードの結果にエラー用の負数を予約する処理を撤去した。[FixedWidthCallsSeparateNegativeWordsFromErrorsAndNulls](../../executor/high_ir_test.cpp) で負数、NULL、失敗、回復の混在を検査する。

**W2.2 の日付関数**。固定幅の呼び出し規約を数値と日付で共有した。[DateBuiltinsPreserveMonthEndsAndMaskRangeErrors](../../executor/high_ir_test.cpp) で日数との往復、月末、月加算と月差を AST に照合する。[型推論と範囲の検査](../../expression/function_call_test.cpp) は入れ子、時刻付き文字列、INT64 の両端を含む。文字列・時刻入力、日付単位を指定する LAST_DAY はこの移行の対象外。

**W2.2 のエラー境界**。文字列から数値への SAFE_CAST と IFERROR 系では、変換失敗と資源不足・キャンセルを区別する。[共通の判定](../expression_evaluation.md) を通常評価と JIT に適用し、JIT の資源エラーを再実行前に返す。全組込みの移行は継続中。

**検証記録**。`cc585ab9`・`085c3ac3`・`b898107c` を含む LLVM 有効の非 scale CTest は 6,932 件中 6,929 件成功、3 件スキップ。LLVM 無効の HighProgram・JIT・式差分・式テストは 448 件中 357 件成功、91 件スキップ。両構成とも失敗なし。続く `bb5681d3` の棚卸しを含む JIT 123 件も両構成で失敗なし。式オラクル 1,067 回、SQL オラクル 47 回、退避オラクル 6 回で不一致なし。`3e69cc9f`・`2c48676e` で LN-08 の初出共有と失敗行からの再実行を合成し、Lean の 16,151 宣言を監査した。

`f1920f22` の数値組込みの共有では、LLVM 有効の非 scale CTest は 6,934 件中 6,931 件成功、3 件スキップ。LLVM 無効の対象 450 件中 359 件成功、91 件スキップ。両構成で失敗なし。追加の `SharedBuiltinCacheDistinguishesZeroOperandFromAbsentArgument` は LLVM 有効でキャッシュ再利用、無効で命令の検証に成功した。式 1,949 回、SQL 81 回、退避 9 回のオラクルで不一致なし。

**W2.1 のフィルタと射影の共有**。隣接する JIT ステージの融合時に、LambScalar が通過行で使える数値定義を対応付ける。値と NULL 配列の再束縛、独立した定数、フィルタ内のエラー捕捉を検査した。適用条件は [73](73-execution-contract.md)、証明と生成 IR の照合は [78](78-verification.md) を参照。

`1dd26435` の LLVM 有効の非 scale CTest は 6,937 件中 6,934 件成功、3 件スキップ。追加の `FilterProductFeedsSharedProjectionRootsOnPassingRows` を含む関連テストは LLVM 有効で 455 件成功、無効で 362 件成功・92 件スキップ。失敗なし。式 2,449 回、SQL 85 回、退避 6 回のオラクルで不一致なし。Lean は 16,174 宣言を監査した。

通常実行も数値の選択・射影で同じ定義対応を使い、JIT と同じ仮出力から結果を確定する。この段階では短絡を含むフィルタと可変長の式を通常実行で別々に評価した。LLVM 有効の非 scale CTest は 6,938 件中 6,935 件成功、3 件スキップ。無効の関連テストは 454 件中 363 件成功、91 件スキップ。追加のエラー順のテストも両構成で成功した。式 1,405 回、SQL 74 回、退避 9 回のオラクルで不一致なし。Lean の 16,182 宣言を監査した。

計算した GROUP BY キーと単純集約の引数が式全体で一致する場合、コンパクト集約で正規化前の列を共有する。候補は LambIR で検証し、実行ごとに列と定数を照合する。LN-08 では生値の一致を前提とした状態遷移の保存を証明した。

複数の集約引数の束縛に射影の DAG 構築を適用した。全引数が対応する即時評価の数値式なら共通の部分式を通常評価と LLVM で共有する。[ReductionSharesSelectedChildrenWithinOneBatch](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) で定義数、重複する選択行、NULL、予約不能、フィルタで抑止されるオーバーフロー、JIT 試行数を検査する。

短絡・回復のない式で、INT64・DOUBLE・DATE の定数・NULL から決まる単項・二項演算を呼出し単位で共有する。入力列の読み込みより後でも、行に依存しない定義だけを選択する。LLVM は失敗情報もループ外で計算して要求時に検査し、通常のバッチ評価は先頭行の成功後に値を再利用する。空の要求でのエラー抑止は LN-08 で検証した。

複数出力と通過行の定義共有に DATE を加えた。[SharedDateDefinitionsKeepDayAndNumericResultsDistinct](../../executor/high_ir_test.cpp) は月加算を一度だけ定義し、その結果を日付、日数、月差、月末の 4 出力に使う。選択行と NULL を含む通常評価・LLVM の出力と、フィルタから射影への定義の対応を検査する。

フィルタ内の短絡と回復を命令ごとに解析し、通過時の評価が保証された固定幅の値、NUMERIC と計算済み STRING・BYTES を通常実行と LLVM で射影に渡す。第 3 引数まで定義の一致を要求する。[73 の通過条件](73-execution-contract.md) と [78 の真偽伝播の検証](78-verification.md) を参照。複数出力の内部で異なる分岐同士を統合する処理は残る。

残る W2.1 は共有 DAG 上の支配マスク、キーと状態更新をまたぐ部分式共有、組込み呼出しやアリーナを使う値への不変式移動の拡張。

**W2.3 の計測経路**。[式ベンチ](../../benchmark/expression_jit_benchmark.cpp) は選択を `LambProjectionStage::Match` で束縛し、`CompileStage`、`BindStageInputs`、`RunStage` を通す。初回と再束縛の所要時間を区別する。キャッシュヒット時も `cached_compile_ms` は常駐モジュールを作成したときの時間を示す。定数の違う束縛を同時に保持し、選択位置と順序を AST と比較する。1・1,024・4,097・100,000 行で一致。VM の比較測定と未移行式の旧 JIT は残る。

**W2.2 の NUMERIC 組込み**。[通常評価と LLVM の共通処理](73-execution-contract.md) に第 2 引数を渡し、DIV の型推論を十進商と一致させた。[組込みの棚卸し](78-verification.md) に 43 通りの型の組合せを追加した。

**W2.2 の BOOL 変換**。符号付き INT64・DOUBLE・NUMERIC・STRING・静的 NULL からの変換を [同じ SSA 命令と結果属性](73-execution-contract.md) に束縛する。[選択・射影の差分試験](78-verification.md) は短絡の有無と UNKNOWN によって必要な行が変わる場合も対象とする。

**W2.2 の DATE 演算**。日数の加減算と日付同士の差を既存の二項演算で表現する。通常評価では AST の演算を呼び、LLVM では整数演算と格納範囲の検査を生成する。[CAST と組み合わせた差分試験](78-verification.md) で、日付演算の有効範囲と整数から DATE への変換範囲を区別する。

**W2.2 の DATE 変換**。[実行契約](73-execution-contract.md) に従い、STRING から DATE は AST と共有する日時パーサーを呼び、符号付き INT64 と DATE の相互変換は LLVM で日数を直接扱う。DATE の同一型変換は子の定義を再利用する。[境界値の差分試験](78-verification.md) で両方向の有効範囲を区別する。

**DATE の統合検証**。変換 `d1a8cf5d` と演算 `78838c3b` を含む非 scale CTest は LLVM 有効で 7,059 件中 7,056 件成功、3 件スキップ。対象 880 件は LLVM 有効で全件成功、無効で 787 件成功、93 件スキップ。SQL・式・退避オラクルは 136・4,787・15 回で不一致なし。[TPC-H SF1](../../BenchmarkHistory.md) は 1T と 8T の両方で全 22 問一致。選択と射影の JIT 実行を確認し、各 DATE 演算の到達は個別のカーネル試験で確認した。

**W2.3 の同一型 CAST**。`9b8b446c` で符号付き INT64 と DOUBLE の同一型 CAST・SAFE_CAST を子の命令に束縛した。[FullWidthIdentityCastsKeepTheOperandAndItsErrors](../../executor/high_ir_test.cpp) で選択と重複、NULL、NaN、無限大、整数のオーバーフロー、対象外の型を検査する。

**W2.3 の述語から数値への変換**。比較や BOOL 列からの明示的な数値変換を [LambIR の変換命令](73-execution-contract.md) に束縛し、旧 JIT へのフォールバックを減らした。[直接実行とワーカー複製](78-verification.md) で回復境界を検査する。

**W2.3 の述語を返す分岐**。CASE・IF と NULL・エラー回復の合流で、述語の結果と整数値を区別した。[PredicateBranchesKeepUnknownAndMaskCheckedErrors](../../executor/high_ir_test.cpp) は UNKNOWN、FALSE、除算系のエラー、非選択枝を照合し、合流時に述語の印を失った命令を拒否する。

[BooleanColumnArmsKeepTheirDomainAcrossRecovery](../../executor/high_ir_test.cpp) では、BOOL 列を返す枝と比較結果を同じ述語として束縛し、FALSE・NULL・評価失敗を区別する。両実行方式で選択順と同じ行の再訪を検査する。通常の整数と混在する場合は束縛せず、BOOL の値域が壊れている場合は JIT に渡さない。

**W2.3 の論理演算**。XOR では両辺の評価後に値を検査する。AND・OR に直接渡す符号付き整数列を [厳密な真偽値検査](73-execution-contract.md) に束縛する。[通常評価とワーカー複製](../../executor/executor_extra_test.cpp) で左右 25 組の選択と回復を照合し、[LLVM カーネル](../../expression/jit_test.cpp) で不正値を持つ非選択枝と有効な失敗を区別する。

**W2.3 の単独列**。[単一の入力命令](../../expression/lamb_scalar.hpp) を独立したバッチ式の出力にできるようにした。[SingleInputRootsFollowTheSelectedRowDomain と InputStagePromotionStaysLocalAndReadsSelectedRows](../../executor/high_ir_test.cpp) で INT64・DOUBLE・DATE・STRING・BYTES・NUMERIC の選択順と、ワーカーごとの LLVM 昇格を検査する。

**W2.3 の型付き NULL**。静的な NULL を単独の射影と固定幅の複数出力 DAG で受け付ける。[射影の試験](../../executor/high_ir_test.cpp) で入力選択・重複・型・パラメータを、[LLVM の試験](../../expression/jit_test.cpp) で先行する検査付き演算の到達性とエラーを確認する。型が確定していない NULL と、日時などの意味を持つ文字列は対象外。

**W2.3 の移行状況**。HighProgram と BatchExpression のフィルタ束縛を [同じ判定](../../executor/detail/high_program.cpp) に統一した。CASE・IF とフィルタの条件を共通化し、既存の比較と NULL 判定で数値・日付・文字列の真偽を判定する。[CaseIfAndFilterUseTheSameValueTruthiness](../../executor/high_ir_test.cpp) で NaN、符号付きゼロ、空の文字列とバイト列、非選択枝のエラーを照合する。[バッチ評価](../../executor/executor_extra_test.cpp) と [結合残余条件](../../executor/detail/pipeline/pipeline_p3b_test.cpp) で確認する。未対応の型・関数は引き続き VM または AST で評価する。W2.2 と撤去条件が揃うまで VM は残す。

固定長の非 NULL 定数も射影の出力にできる。数値の複数出力で末尾が定数でもフィルタとの融合を維持する。[FixedLiteralOutputsRebindIndependentlyWithoutRowInputs](../../executor/high_ir_test.cpp) で選択行の重複、負のゼロ、DATE と、同じ値だった二つの定数を個別に再束縛できることを確認する。

STRING と BYTES の定数も既存のスライス結果の規約で出力する。[SliceLiteralResultsOutliveReboundFrames](../../executor/high_ir_test.cpp) は埋め込み NUL を含む値と空の値を同じステージに順次束縛し、フレームの解放後に両方の出力を検査する。照合順序付きの定数や JSON は対象外。

**W2.3 の呼出元の検証**。移行済みの式について [差分試験](78-verification.md) で選択・射影の束縛、ワーカー複製、昇格前後のバッチ評価、行とチャンクのペア評価を検査する。未移行の関数や退避後の結合全体は別途確認する。

**正規表現置換の検証記録**。`4e0cd5df` の非 scale CTest は LLVM 有効で 7,080 件成功、3 件スキップ。対象試験は有効で 954 件成功、無効で 837 件成功、93 件スキップ。RE2 を使わずにコンパイルした正規表現の単体試験も 25 件成功した。SQL・式・退避オラクルは 125・4,338・10 回で不一致なし。

**正規表現の検証記録**。`06aa3ddf` の非 scale CTest は LLVM 有効で 7,073 件成功、3 件スキップ。対象試験は有効で 925 件成功、無効で 808 件成功、93 件スキップ。[SQL で同じ表のパターンと開始位置を変える試験](../../query/sql_function_coverage_test.cpp) とバイトコード無効時の式差分も両構成で成功した。SQL・式・退避オラクルは 154・5,241・10 回で不一致なし。[TPC-H SF1](../../BenchmarkHistory.md) は 1T・8T とも全 22 問一致。

**述語から数値への変換の検証記録**。`51af9b99` の非 scale CTest は LLVM 有効で 7,069 件成功、3 件スキップ。対象試験は有効で 922 件成功、無効で 805 件成功、93 件スキップ。バイトコードを無効にして BOOL と NUMERIC の差分試験を両構成で再実行した。SQL・式・退避オラクルは 124・4,361・9 回で不一致なし。[TPC-H SF1](../../BenchmarkHistory.md) は 1T・8T とも全 22 問一致。旧 JIT の残存経路と VM の撤去条件は引き続き W2.3 で検証する。

**NUMERIC と Cascades v2 の検証記録**。`116c309d` で LLVM 有効の非 scale CTest は 7,067 件成功、3 件スキップ。式・ステージの対象試験は有効で 920 件成功、無効で 803 件成功、93 件スキップ。SQL・式・退避オラクルは 127・4,316・13 回で不一致なし。小規模スキャンでの整数条件の先行評価、結合の構築側、集約後の整列費用、複合索引の選択も検証した。[TPC-H SF1](../../BenchmarkHistory.md) は 1T・8T とも全 22 問一致、退避なし。

**BOOL と呼出元の検証記録**。`133d981d` の BOOL 変換と `8aea85dd` の差分試験を含む LLVM 有効の非 scale CTest は 7,062 件中 7,059 件成功、3 件スキップ。式差分は LLVM 有効で 30 件成功、無効で 28 件成功、2 件スキップ。バッチ束縛を無効にした再実行は各 8 件成功。SQL・式・退避オラクルは 106・3,474・11 回で不一致なし。[TPC-H SF1](../../BenchmarkHistory.md) は 1T・8T とも全 22 問一致。旧 VM の撤去には未移行の式と以下の呼出元の検証が残る。

**W2.3 の撤去前に確認する呼出元**。`2265be11` で [BatchExpression::Bind](../../executor/detail/batch_expression.cpp) は LambIR に束縛できない式に対して VM を生成できる。次の経路で VM が不要になったことを個別に確認する。

| 呼出元 | 置換後も確認する動作 |
|---|---|
| [選択](../../executor/selection.cpp)・[射影](../../executor/projection.cpp) | 短いバッチ、ワーカー複製、共通式を加えた入力、旧 JIT 昇格前後の結果とエラー順 |
| [パイプライン走査・射影](../../executor/detail/pipeline/pipeline_ops.cpp) | 走査の論理積の再評価、相関呼出しのガード、直接列と計算列の混在、出力順の再実行 |
| [走査残余](../../executor/detail/scan_filter.cpp)・[クロス結合](../../executor/detail/pipeline/ooc_join_cte_sources.cpp) | RowEvaluator の単一行・左右ペア・独立した選択ベクトル、必要列数が足りないときの再評価 |
| [ハッシュ結合](../../executor/detail/pipeline/ooc_hash_join_sink.cpp) | 候補に必要な列だけに再束縛した ON 条件の厳密評価と、退避時の元スキーマによる再実行 |
| [旧 JIT](../../expression/jit.cpp)・[式ファザー](../../expression/expression_fuzzer.cpp)・[式ベンチ](../../benchmark/expression_jit_benchmark.cpp) | 直接コンパイルの参照を除去し、符号化列、AST 差分、再束縛の検査を移す |

**W2.1・W2.2 の統合検証**。動的 STRING IN（`25fd44cf`）、BYTES 比較（`def8539c`）、固定幅の行不変式（`2265be11`）を含む LLVM 有効の非 scale CTest は 7,055 件中 7,052 件成功、3 件スキップ。LLVM 無効の対象 876 件は 783 件成功、93 件スキップ。SQL・式・退避オラクルはそれぞれ 141・5,320・10 回で不一致なし。退避オラクルは最後の入力を終えて 229 秒で正常終了した。[TPC-H SF1 の記録](../../BenchmarkHistory.md) では 1T・8T とも全 22 問で結果が一致し、選択と射影の JIT 実行を確認した。個別命令の検証には [78 の差分試験](78-verification.md) を使う。

**W1〜W2 の検証記録**。`304b3ac1` 時点の LLVM 有効の非 scale CTest は 6,947 件中 6,944 件成功、3 件スキップ、失敗なし。LLVM 有効・無効で HighProgram 各 186 件成功。SQL・式・退避の各オラクルは順に 102・3,691・14 回で不一致なし。

集約キーの再利用と集約入力の DAG 化の各段階で 30 分ずつ退避ファジングを実施した。前者は 2,144 セッション、695,365 回の照合、後者は 820 セッション、256,711 回の照合。結果の不一致とワーカー異常はなかったが、標準の 120 秒制限で `sweep` がそれぞれ 6 件と 3 件時間切れになった。対象 seed は 232、958、1283、1410、1823、2073 と 9130、9526、9573。診断用に操作 420 秒、セッション 600 秒で各入力を再実行し、全件で `signature: ok` を確認した。seed 9573 を 3 操作に最小化した入力でも標準制限を超えた。診断実行は全体で 122.11 秒、照合成功。標準制限での時間切れは未解決とする。

`7e60d6ca` で R3 の再証明、R3・R7 の判定表示、反転処理の共通化と BYTES 戻り型の修正を含む非 scale CTest は 6,950 件中 6,947 件成功、3 件スキップ、失敗なし。LLVM 有効・無効で HighProgram 各 188 件成功。JIT と式差分は LLVM 有効で 133 件と 28 件成功、無効で 43 件と 26 件成功（90 件と 2 件スキップ）。SQL・式・退避の各オラクルは 125・3,626・16 回で不一致なし。

`329a4b8d` で比較を含む複数出力 DAG、`245cb7aa` で非連続な不変式、`d3317406` で射影越しの上限伝播を検査した。LLVM 有効の非 scale CTest は順に 6,952・6,953・6,954 件で、各 3 件スキップ、失敗なし。最後の版で HighProgram は LLVM 有効・無効ともに 190 件成功、Lean は 16,204 宣言を監査した。SQL・式・退避の各オラクルは 114・2,612・9 回で不一致なし。

不変式の検査中に式オラクルの seed 9490535214082238334 で型の不一致を検出した。ビット反転の引数が浮動小数の場合、SQL 生成器が未選択の枝から DOUBLE を伝播し、別の枝の型なし NULL を FLOAT64 に変えていた。`1e17d662` で生成器の型推論を修正した。元の入力と [同じ seed の回帰テスト](../../query/testdata/expr_regressions/expr_oracle_fuzz-repro-9490535214082238334.test) を再実行し、AST と二つの SQL 実行の型まで照合した。修正後の式オラクルは 3,678 回で不一致なし。非 scale CTest は 6,955 件中 6,952 件成功、3 件スキップ、失敗なし。

`3a269751` で HEX・Base32・Base64 の往復、復号失敗とメモリ不足を検査した。非 scale CTest は 6,959 件中 6,956 件成功、3 件スキップ、失敗なし。LLVM 有効・無効で HighProgram 各 192 件成功。SQL・式・退避の各オラクルは 132・4,553・8 回で不一致なし。

**列需要・状態共有・式評価の検証記録**。LLVM 有効の非 scale CTest と各オラクルの実行回数を示す。各版の最終 CTest は 3 件スキップ、失敗なし。オラクルの不一致なし。右端の退避オラクルは libFuzzer の実行回数であり、別プロセスの長時間検査とは分ける。

| 変更 | CTest 総数 | SQL | 式 | 退避 |
|---|---:|---:|---:|---:|
| `ac3700b3` 整数フィルタ | 6,960 | 132 | 4,195 | 14 |
| `519c5ffb` 整数の状態共有 | 6,961 | 113 | 4,007 | 7 |
| `ce21148c` 共有状態の退避 | 6,962 | 127 | 4,437 | 9 |
| `ce3e1c6c` 混合射影の順序と `d14e1f2b` 存在結合の列需要 | 6,964 | 87 | 2,646 | 10 |
| `918345b6` BYTES の UTF-8 変換 | 6,966 | 63 | 1,583 | 10 |
| `dbf6ce66` DATE 分岐と固定幅結果の規約 | 6,968 | 53 | 1,455 | 10 |
| `a64f847f` 定数射影と退避後の共有状態の復元 | 6,971 | 70 | 2,140 | 8 |
| `97eef94d` 混合射影・相関先の再束縛・COUNT の列要求 | 6,982 | 100 | 4,053 | 16 |
| `34961015` STRING・BYTES の入力共有 | 6,985 | 57 | 1,645 | 12 |
| `f038db08` 固定幅 NULLIF の共有 | 6,987 | 72 | 2,379 | 13 |
| `960ac54b` NUMERIC の束縛・演算・分岐 | 6,996 | 105 | 3,950 | 10 |
| `e81c92f5` NUMERIC を含む NULLIF | 6,996 | 101 | 3,791 | 6 |
| `f8833528` 桁指定 CAST と単独列の束縛 | 7,000 | 112 | 4,012 | 13 |
| `d4a436a6` 退避した整数窓の逆更新 | 7,003 | 30 | 883 | 8 |
| `0b75f5d9` 条件式とフィルタの真偽判定 | 7,004 | 58 | 1,883 | 13 |
| `23482ac3` 動的 IN | 7,006 | 48 | 1,115 | 14 |
| `b95ebcdd` 区間木の同順位と EXCLUDE | 7,007 | 47 | 1,301 | 11 |
| `5c6df189` NULL の比較と NULLIF | 7,008 | 43 | 1,047 | 11 |
| `fc78f652` AND・OR の真偽値検査 | 7,010 | 90 | 3,294 | 8 |
| `dda4e0de` 述語の合流と回復 | 7,011 | 100 | 3,592 | 10 |
| `e59f9c9b` UPPER・LOWER | 7,013 | 101 | 3,316 | 12 |
| `9b8b446c` 同一型 CAST | 7,014 | 122 | 5,024 | 15 |
| `2b2b46ec` XOR と `775dd616` 型なし NULL の算術 | 7,016 | 99 | 3,408 | 18 |
| `e0f9bec9` NUMERIC 中間値の共有 | 7,019 | 102 | 3,729 | 14 |
| `8af5acd3` NUMERIC の出力と集約 | 7,023 | 75 | 2,333 | 10 |
| `757f1a6f` STRING・BYTES の共有 | 7,025 | 91 | 3,152 | 12 |
| `1724afbd` 第 3 引数の共有 | 7,030 | 72 | 2,183 | 12 |
| `3da187d7` REPLACE | 7,034 | 100 | 3,674 | 12 |
| `ea4b5c05` 式内部の列要求 | 7,035 | 104 | 3,667 | 10 |
| `9f4013b9` 最大 1 行の整列・重複排除 | 7,037 | 98 | 3,456 | 7 |
| `393ae93e` 先行条件からの範囲推論 | 7,038 | 91 | 3,180 | 15 |
| `d53a2804` LPAD・RPAD と `37cc6bdf` 射影・集約キーへの伝播 | 7,040 | 124 | 5,419 | 11 |
| `af47dc1d` インデックス走査の範囲条件 | 7,041 | 98 | 3,499 | 10 |
| `b68f0f53` 集合演算の値域と型検査 | 7,042 | 106 | 3,426 | 10 |
| `1e9d1847` 選択・射影の可変長値と NUMERIC の共有 | 7,044 | 69 | 2,324 | 12 |
| `643f9bb6` 日付関数と固定長結果の共通 ABI | 7,046 | 62 | 2,077 | 13 |
| `1078cd80` 二入力結合の行数上限 | 7,048 | 105 | 3,834 | 7 |
| `bbcecac5` BOOL 列を返す分岐と回復 | 7,049 | 111 | 4,178 | 12 |
| `2c7b6fbb` 共有ソート・UNION ALL の上限 | 7,051 | 119 | 3,715 | 20 |

`2c7b6fbb` の対象試験は LLVM 有効で 675 件成功、無効で 582 件成功・93 件スキップ。非 scale 全体は 3 件スキップ、失敗なし。先に共有ソートだけを変更した段階でも非 scale 7,050 件で 3 件スキップ、失敗なし。SQL・式・退避オラクルを 83・3,155・13 回実行した。


`bbcecac5` の対象試験は LLVM 有効で 673 件成功、無効で 580 件成功・93 件スキップ。非 scale 全体は 3 件スキップ、失敗なし。退避オラクルは 330 秒で終了。`10df3f3a` で [式の差分検査](78-verification.md) を追加し、LLVM 有効で 28 件成功、無効で 26 件成功・2 件スキップ。


`1078cd80` は LLVM 有効の対象試験が 672 件成功、無効では 579 件成功、93 件スキップ。非 scale 全体は 3 件スキップ、失敗なし。退避オラクルは最後の入力が完了するまで計 240 秒を要した。


`1e9d1847` と `643f9bb6` では LLVM 有効の対象試験が順に 668・670 件成功、無効では 575・577 件成功、各 93 件スキップ。非 scale 全体は各 3 件スキップで失敗なし。`643f9bb6` の [TPC-H SF1](../../BenchmarkHistory.md) は 1・8 スレッドで各 22 問の多重集合が一致し、選択・射影の JIT を確認した。並行負荷下の測定なので W0.4 の無負荷時の比較は残る。


`af47dc1d` と `b68f0f53` の対象試験は LLVM 有効で 665 件、666 件成功、無効で各 93 件スキップ。非 scale 全体は各 3 件スキップ、失敗なし。

`393ae93e`・`37cc6bdf`・`d53a2804` の対象試験は LLVM 有効で順に 662・663・664 件成功、無効では各 93 件スキップ。射影・集約キーを追加した時点の全体 7,039 件で [通知先の並行解除](../../common/query_grant_test.cpp) が一度クラッシュした。単独で 119 回目、GDB で 33 回目に再現し、通知先一覧のコピー中の競合を確認した。`c1968e29` で [登録解除と公開](../../common/memory_budget.cpp) を [同じロック](../lock_order.md) で保護した。登録・解除と通知を並行させた試験を両構成で各 200 回完走。修正後の非 scale 全体も 7,040 件中 3 件スキップ、失敗なし。表の LPAD・RPAD のオラクル件数は通知先修正前の計測。

`c1968e29` の 30 分間の退避試験は 465 セッション、107,512 回の検査で時間切れが 7 件あった。sweep の seed 67016・67086・67172・67219・67268・67321 と q の 67173 は、操作ごとの制限時間を延長して同じバイナリで元の入力を再実行し、全件が正常終了した。通常の時間枠内で完走することは確認できていない。

`3da187d7`・`ea4b5c05`・`9f4013b9` の対象試験は LLVM 有効で順に 658・659・661 件成功、無効で 565・566・568 件成功、各 93 件スキップ。非 scale 全体では各 3 件スキップ、失敗なし。最後の退避オラクルは進行中の入力が終わるまで 370 秒を要した。

`8af5acd3` の別枠の退避試験は seed 64000 から 4 並列で 1,246 セッション、387,515 検査、EXPLAIN 9,652 回中 7,354 回で退避した。結果の不一致はなかった。seed 64534 の故障注入 `sweep` が標準上限を超えたため終了コード 1。元の入力は操作上限 1,200 秒で OK。27 操作への縮小入力は上限 30 秒で時間切れ、120 秒で完走した。標準上限での元の入力の時間切れは未解決。

`1724afbd` の対象試験は LLVM 有効で 654 件成功、無効で 561 件成功・93 件スキップ。非 scale 全体のうち 3 件はスキップ。LIKE 右辺の表現修正を含む版でファザーを再実行した。

`757f1a6f` の対象試験は LLVM 有効で 649 件成功、無効で 556 件成功・93 件スキップ。全体の 7,025 件中 3 件はスキップ。表のファザーは LIKE の右辺の表現判定を修正する前にビルドした。最終版は共有したリテラルを LIKE の右辺にも使う試験を含む。

`8af5acd3` では対象試験が LLVM 有効で 647 件成功、無効で 554 件成功・93 件スキップ。両構成で PipelineP3b 181 件を含む。全体の 7,023 件中 3 件はスキップ。`DecimalReductionSurvivesPlanImportAndBinding` は物理 HashAggregatePlan から LambIR を経て PipelineExecutor に渡し、2^53 を超える小数付きの和を NUMERIC の SUM と整数変換後の COUNT で共有する。入力式 2 本、共有バッチ 1、JIT 試行は有効時 2・無効時 0 を確認した。

`e0f9bec9` では LLVM 有効で式・JIT の対象試験 464 件成功、無効で 371 件成功・93 件スキップ。PipelineP3b は両構成とも 179 件成功。[ReductionSharesDecimalBeforeFixedWidthTransitions](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) で同一の NUMERIC 加算から整数と浮動小数の集約入力を作り、入力・加算・二つの変換が計 4 定義になること、選択行の重複と NULL、消費後のメモリ返却を確認した。

`2b2b46ec` では [XOR の検査順](78-verification.md) を Lean に追加し 16,274 宣言を監査した。`775dd616` で [型なし NULL の算術](../../executor/high_ir_test.cpp) を含む対象試験は LLVM 有効で 462 件成功、無効で 369 件成功・93 件スキップ。

`9b8b446c` の対象試験は LLVM 有効で 460 件成功、無効で 367 件成功・93 件スキップ。6 種類の lint はすべて成功。

`dda4e0de` の初回に `WriteIntentWaitTest.HandoverProgressResetsTheWaitDeadline` の holder2.PreCommit() が競合した。同じバイナリで単独 10 回と全体の再実行（並列度 12）が成功。原因は未特定で、トランザクション処理は変更していない。

`e59f9c9b` の対象試験は LLVM 有効で 459 件成功、無効で 366 件成功・93 件スキップ。`02b3ced8` で AND・OR の正規化と短絡時のエラーを検証し、Lean の 16,273 宣言と C++ の参照 74 件を監査した。

LLVM 有効・無効で NULL 束縛を含む HighProgram は各 225 件成功。真偽値検査後は LLVM 有効で HighProgram・BatchExpression・JIT の計 362 件、無効で HighProgram・BatchExpression の計 229 件が成功した。

LLVM 有効・無効で動的 IN を含む HighProgram は各 224 件、EXCLUDE を含む窓の試験は各 16 件成功。除外後の各行の寄与回数を [LN-14](78-verification.md) に追加し、Lean の 16,265 宣言を監査した。

LLVM 有効・無効で退避窓を含む PipelineP3b は各 178 件、真偽判定を含む HighProgram は各 222 件成功。退避窓の変更時に Lean の 16,249 宣言を監査した。

`d4a436a6` の別プロセス検査は 1,885.8 秒で 3,196 セッション（seed 60000〜63195）、973,185 検査。EXPLAIN ANALYZE 24,773 回中 18,767 回で退避した。結果不一致と worker エラーは 0 件だが、故障注入の `sweep` が 8 件時間切れで終了コード 1。操作上限 420 秒の再実行で 60103・60135・60301・60948・60994・61673 は完走。62280・62338 は末尾の注入を 3 点に限定すると完走し、62338 は上限 1,200 秒で元の入力も完走した。62280 は元の入力で 1,200 秒を超えた。末尾の `sweep mem 213` は自己結合と COUNT(DISTINCT) を含む集約を、メモリ予約の失敗位置を変えながら最大 213 回繰り返す。62280 の元の入力を上限 3,600 秒で再実行し、37 分 39 秒で OK（終了コード 0）を確認した。これで 8 件すべてが延長時に完走した。標準上限での時間切れは残る。

退避の故障注入で seed 60103 の `sweep` が標準の 120 秒を超えた。診断用に操作上限を 420 秒にして同一入力を再実行すると、逆更新の導入前後とも結果は一致した。導入前は資源制約による打ち切り 258 回で退避を伴う EXPLAIN 検査は 0 回、導入後は打ち切り 0 回で同検査は 129 回だった。完走した処理量が異なるため速度比較から除外し、標準制限での時間切れは未解決とする。

`d18be3c0` の桁指定 CAST 単独では非 scale CTest 6,999 件中 3 件スキップ、失敗なし。メモリ不足の例外処理を補う前の版でも SQL・式・退避を 98・3,789・14 回実行し、不一致なし。LLVM 有効・無効で HighProgram は `d18be3c0` が各 220 件、`f8833528` が各 221 件成功。単独列で STRING と BYTES の値が通常評価で欠落する問題を修正し、DATE の単一入力と未使用命令を含む不正な入力を区別する試験を追加した。

`960ac54b` と `e81c92f5` では LLVM 有効・無効で HighProgram 各 217 件が成功。

`f038db08` では LLVM 有効・無効で HighProgram 210 件が成功。Lean は 226 モジュールを検査し、16,240 宣言を監査した。

`97eef94d` 以降の上表の検査は [退避テストの手順](../../query/testdata/ooc_regressions/README.md) に従い `TINYLAMB_FUZZ_DB_DIR` を専用の tmpfs に設定した。通常ディスクでは WAL 復旧と大規模トランザクションのシード 3001 が制限時間を超えた。

`e19c3bd8` の日付関数は LLVM 有効の非 scale CTest が 6,975 件中 6,972 件成功、3 件スキップ、失敗なし。LLVM 有効・無効で関数 96 件、HighProgram 200 件が成功。時刻付き ADD_MONTHS の入力検査を修正する前の版では SQL・式・退避のオラクルを 83・1,990・11 回実行し、不一致なし。

`ad5b9c63` の DATE 分岐単独でも SQL・式・退避のオラクルを 71・2,110・14 回実行し、不一致なし。

`d14e1f2b` で Lean は 16,214 宣言を監査した。`519c5ffb` の退避の長時間検査は 795 セッション、288,914 検査で検出なし。`ce21148c` の長時間検査は 796 セッション、265,591 検査で、メモリ失敗注入時に再帰 CTE（42120）、窓関数（42595）、CROSS JOIN（42606）が標準の 120 秒を超えた。診断用の `--op-timeout 420 --session-timeout 600` で 3 入力を再生し、すべて `signature: ok` を確認した。42120 は変更前の `519c5ffb` でも同じ診断条件で正常終了した。42595 を 3 操作に縮小した入力の再生は標準の設定でも成功した。

`f038db08` で元の 3 入力を専用 tmpfs、3 並列、標準の操作制限 120 秒で再生した。42595 と 42606 は完走し、42120 は再び `hang / sweep` を報告した。42120 の `sweep mem 271` は故障注入の位置を変えながら再帰 CTE を繰り返す。271 は位置の上限で、実行回数を意味しない。42120 の単独再生は診断条件（操作 420 秒、セッション 600 秒）で約 254 秒後に `signature: ok` となった。標準制限での完走は引き続き未解決。

共有状態の復元後の退避検査は 574 セッション、191,766 検査で seed 57240 を検出した。変更前後で再現し、退避上限を下げた後の復旧を 5 操作に縮小した。`020baff5` で [検査側の再オープン](../ooc_fuzzing.md) を修正し、同じファイルでの再試行と全行照合を元の入力・縮小入力で確認した。再オープン修正を含むバイナリで seed 57000 から 3 並列で 30 分間再検査し、479 セッション、153,103 検査、1,137 回のクラッシュ復旧、824 回の再オープンで検出なし（無視した検出も 0）。この検査の開始後に追加した混合射影・文字列入力・NULLIF の共有は上表で別に検証した。

### Wave 3　ブロッキング演算の構造変更（P3a・P3b、P4b〜P4d、P5b）

| ID | 依存と作業 | 完了条件・置換対象 |
|---|---|---|
| W3.1 | W0.2、W1.3、W2.1。密 ID・直接添字と高 NDV 向け二段区画集約。入力・マスク・重み・DISTINCT・遷移が一致する SUM/AVG だけ状態を共有 | 確定時の検査は独立。偏り、空、メモリ枠縮小、再分割で結果一致。重複状態と行変換を撤去 |
| W3.2 | W1.3、W2.1。結合のキーと payload を分離し、遅延取得、区画所有、バッチ探索と AMAC を評価 | 残余述語・未一致行・重複・多出力の再開と完了後の公開を検証。不要な行コピーと二重のフィルタ構築を削除 |
| W3.3 | W1.3、W2.1。整列済み入力の再利用、正規化キー、Radix Sort、Top-N、Window の区画分割と Segment Tree | 照合、同順位、フレーム境界、単一巨大区画、外部マージで一致。余分なソートと境界再計算を撤去 |

全作業で既存の OOC sink/source を拡張する。予約、取消、期限、退避、復帰、失敗後の解放を同じ契約で扱い、状態更新後のバッチを先頭から再実行しない。

**W3.1 の状態共有**。同じ符号付き INT64 列の単純な SUM と AVG を compact 集約の一つの更新に束縛した。出力順に依存せず、SUM の範囲検査と AVG の一度の丸めは個別に行う。[LN-14](78-verification.md) で部分状態の共有条件を確認した。compact の部分状態は更新単位で一度だけ直列化する。[SpillMergesSharedAndDemotedPartialLayouts](../../executor/detail/pipeline/pipeline_p3a_test.cpp) で通常集約へ移行した後の退避行との混在を検査する。全ワーカーが compact 形式を保った場合は復元先でも共有する。[SharedStateRestoresAcrossSkewSortRuns](../../executor/detail/pipeline/pipeline_p3a_test.cpp) で偏ったキーの外部ソートと共有状態数を確認する。汎用形式との混在時は出力ごとに復元する。行変換の撤去は残っている。

**W3.2 の構築と公開**。左ビルドの SEMI・ANTI は [残余条件と半結合削減](../../plan/plan_test.cpp) があるときに候補から外す。外部結合と共通の一致記録を索引と一括予約し、[索引だけが収まる予算](../../executor/detail/pipeline/pipeline_p3a_test.cpp) でも全行を退避し、予約を返却することを検査する。（Wave A で `baba3d67` により `RightSemi`/`RightAnti` の順序処理を修正し、`83ea9a8a` により未使用の `semi_reduction_probe_keys` を削除した。）

**W3.3 の区間木**。通常の区画では符号付き整数 AVG の RANGE・GROUPS を ROWS と同じ集約状態に接続した。[同順位と境界の試験](../../executor/window_coeval_test.cpp) で昇順・降順、NULL の順序キー、区間木の予約可否を照合する。[最小値の除去と相殺](../../executor/executor_extra_test.cpp) は 3 種類のフレームで共通の期待値を使う。明示した窓の EXCLUDE は同じ区間木で処理し、[部分的な同順位と窓外の現在行](../../executor/window_coeval_test.cpp) を行ごとの判定と照合する。

**W3.3 の退避窓**。単一巨大区画の SUM・AVG で、[符号付き整数を確認した列](73-execution-contract.md) を既存の移動窓と末尾までの窓の増減処理に接続した。[LN-14](78-verification.md) と退避試験で複数行の除去と最終変換を検査する。検査のために対象区画を一度走査する。型の混在、計算式、DISTINCT、FILTER、EXCLUDE は従来の評価を使う。退避した巨大区画の MIN・MAX は、符号付き INT64 と DATE の直接列に対して [退避先の区間木](73-execution-contract.md) でフレーム全行の保持を省く。EXCLUDE の区間分割を通常窓と共有し、[全 12 通りの比較](78-verification.md) で検査する。計算式、他の型、FILTER と DISTINCT を伴う場合の拡張は残る。

`f6557fa5` では ROWS・RANGE の試験を含む LLVM 有効の非 scale 全体 7,052 件中 3 件スキップ、失敗なし。GROUPS 追加後の PipelineP3b は LLVM 有効・無効とも 182 件成功。SQL・式・退避のオラクルは 119・3,978・15 回完走した。

`72de1c07` の EXCLUDE 追加時は、最後の予約変更前に LLVM 有効の非 scale 全体 7,052 件中 3 件スキップ、失敗なし。SQL・式・退避のオラクルは 102・3,400・10 回。予約変更後の関連試験は LLVM 有効 220 件、無効 198 件成功。統合後の `dd2a5853` で Plan・HighProgram・PipelineP3a は LLVM 有効・無効とも 425 件成功。左ビルドの [分割と一致記録の証明](78-verification.md) は、各分割の全探索完了を仮定する。

**W3 の独立した退避検査**。`dd2a5853` の実行器を使って 4 並列で 30 分間実行し、1,094 セッション、356,495 検査。障害注入の sweep で 4 件が時間切れになり、検査プロセスは終了コード 1。元入力の seed 76228・76270・76645・76884 は同じバイナリで `--op-timeout 2400` を指定して個別に再実行し、全件成功した。通常の制限時間での完走は未確認。後続のプランナー変更後に実行した短時間の退避オラクルとは区別する。

### Wave 4　LLVM 生成、圧縮列とメモリ階層（P3b、P4d、P5a〜P5d、P6）

*(§3.1 の再編により、W4.1 の一部と W4.3 は Wave A–C / Step 0–2 へ前倒しし、W4.2 は Wave E / Step 4 で実施する。)*

| ID | 依存と作業 | 完了条件・置換対象 |
|---|---|---|
| W4.1 | W0.4、W2.1。Tier L の領域属性から明示 SIMD、端数マスク、タイル末のエラー判定、展開、ソフトウェアパイプライン、先読みを生成 | 最適化前後の IR と実行結果を検査。別名・寿命・整列・範囲を証明した属性だけを付ける。ポータブル版と AVX2/NEON で同値。冗長な分岐・ロード・変換を削減 |
| W4.2 | W1.1、W2.1。Tier E で 11 方式の PAX と TLCS の可視性を束縛。列単位の圧縮演算から狭幅の共通表現を後段へ渡す | 辞書の符号なし順序、FSST の非正準符号、末尾、部分可視、更新差分を検査。展開と再符号化を削減。要約の和は Int128 / ExactF64Sum を保持 |
| W4.3 | W0.4 と各カーネル。入力・出力・選択・一時領域・書込バッファの同時生存量からタイルを選ぶ。L2 の担当数と共有 L3 の競合を考慮 | チャンク・タイル・モーセル・区画を独立に調整。キャッシュ情報がない環境も検証。コード再利用と回収を測り、重複キャッシュを撤去 |

永続形式を変える候補は、現行形式との比較で読み出しの利益と更新・回復費用を確認したものに限る。行 ID、索引、世代切替、長時間読者、WAL 再生と障害復旧を先に検証し、[ADR-0011](../adr/0011-no-on-disk-compatibility.md) に従って版を更新する。旧版は安全に拒否し、唯一の原本である TLCS を消さない。

### Wave 5　並列実行、共有走査、実行時適応（P4b〜P4e、P5c）

| ID | 依存と作業 | 完了条件・置換対象 |
|---|---|---|
| W5.1 | W3、W4.3。入力順の出力とハッシュ宛先を WritePlan で区別。区画の単独所有または予約済み範囲で並列構築。NUMA 配置と宛先別 SWC を評価 | 挿入ごとの mutex を不要にする。未排出分も課金し、満杯・中断・退避前に排出。全書き手の完了後に一度だけ公開。競合・偏り・取消を TLC と実機で確認 |
| W5.2 | W1.3、W3、W4.2。N 枝共有走査、完了依存の起動、混載時の I/O 枠を統合 | 遅い読者・途中離脱・別 snapshot で正しさを確認し重複走査と不要な全体バリアを撤去。更新 p99、分析最低処理量、鮮度、同時実行数の合格値は試験前に固定 |
| W5.3 | W0.4 の L0 観測と W5.1。JIT は安全点で実測・停止理由を返し、実行器が残作業と切替費用を比較 | [74 §4.12–13、§10.1](74-lambir.md) の再開条件を満たす場合だけ L1a を解凍。公開済み接頭辞を固定し、未着手の後続だけ再最適化。失敗時は元の後続を継続。不要な再構築を避ける |

L1a の実装は旧 W0–W5 の完了必須条件からは外していたが、2026-12-22 改訂（§3.2）で **Phase 5-1**（Q20f、封印済み両側の等値内部結合ビルド方向選択を含む、[73](73-execution-contract.md) 同時改訂）として採用した。L1b・L2 は凍結を維持する。なお同一セッション内の `kComplete` 観測を次回計画の費用推定に用いる有界 `CeFeedbackCache` は Wave A で正式採用した（A7、[74 §4.12](74-lambir.md)）。非同期 I/O は発行待ち、直接 I/O はキャッシュ競合が残った場合に評価する。単機の検収後、[75 の D0〜D5](75-distributed.md) で射影列の転送、圧縮交換、封印単位の一度限りの採用を別に測る。更新差分の S3 配信は読み取り専用設計の範囲外。

## 4. 大改造の終了条件とコード量（Q5=A）

**固定の全体 LOC 上限は設けない**（旧 Q9=C の 250K〜300K 行ハード目標を 2026-12-22 に Q5=A へ改訂）。同じ対象ファイル集合で物理行数と空行を除く行数・純増減を各 Phase の前後に記録する。重複・死コードは即時削減し、未接続の公開 API・フィールドは直近 Phase で接続するもののみ [scripts/check_wiring.py](../../scripts/check_wiring.py) の期限付き・単調減少 allowlist（`G4` で 0 件）に置き、それ以外は削除する。新旧置換は**同一 Phase で旧経路を削除**し、将来の削減を前借りしない（Phase 3 `G3` は `BytecodeProgram`・重複 AST 書換え撤去により **LOC 純減** を要求する）。既存のファイル別上限（`check_code_budget.py`）、凍結対象、レイヤー、OOC、性能規約の検査は毎回維持し、計数方法の変更や整形による圧縮は行わない。

最終記録には各規則の適用・拒否例、証明と検査結果、非 LLVM と JIT の差分、低予算・混載、TPC-H 全問と 12 スイートの個別成績、未達項目を残す。実装の完了と DuckDB への全問勝利は別々に報告する。

## 5. 別ホスト（Thunder 等）向け未実行検証（A10 / Q21a=A）

`koguma` は外部ネットワーク（`github.com:443`）非接続かつ一部ツール未導入のため、以下の検証は Thunder 等の実行可能ホストで別途実施する（未完として明確に分離する）。

- **実データ・ベンチマーク**: 実 `dbgen` TPC-H（標準未改変 Q19/20/21＋PK/FK/`NOT NULL`）SF=1 / SF=10 / SF=100、実 `dsdgen` TPC-DS、実 IMDB JOB（113 問）、実 STATS-CEB（146 問）、LDBC / ClickBench での計測（Phase 4–5 先端 CE・結合の最終勝敗確認）。
- **DuckDB 12 スイート比較（W0.4）**: 無負荷環境での SF=1 → SF=10 → SF=100 比較（SF=100 全問一致・全問勝利まで SF=300 は未実行）。
- **LLVM 21 / AArch64**: **LLVM 21** 実ビルド・IR 構造検査・差分試験（Phase 0 で下限を 21 へ引上げ済み、LLVM 18–20 は対象外）、および **AArch64/NEON** 実機での SIMD 対称性・`JITLink` `CodeModel::Small` 検証。
- **Lean 4（`v4.36.0`）**: `lake build CheckProofs` の実行、`lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean`（`R7 → R7b`）および `lean/TinylambOpt/Execution/DistinctOnTop1.lean`（`R4 → R4a`）の docstring 同期（定理名は不変）、ならびに新規規則・契約（`U4c` 直積格子、`C14` WP、`E14/E19/E20`、`K5b/K9/K13`、`L15`、`R11`、`R13–R18` 等）の証明。
- **TLA+ / TLC**: `tla2tools.jar` によるモデル検査（`M12` 非同期 Tier-up、`L24` 区画所有公開、`L1a` 世代切替、`R8d` 共有走査、`R10` 解放、`L8b` SWC）。
- **RE2 / `cloud/flock` gRPC**: RE2 有効ビルドでの正規表現試験、および（`koguma` では `gRPC`/`Protobuf` 未検出のため）`cloud/flock` gRPC ランタイム `flock_cpp_test` / `flock_oracle_fuzzer`。
