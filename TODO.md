# TinyLamb 実行基盤の残件と受け入れ条件

2026-12-19 再監査 ｜ 基点 `23ddb5d1` ｜ 当初の要件は `git show 65e52662:TODO.md` で照合できる。

**最初に OOC-6 と OOC-7 を修正する。** メモリ予算だけで SQL の結果が変わる。OOC-5 の障害調査も優先する。三件が未解決の間、性能比較を合格扱いにしない。

## 進捗台帳（更新可）

| ID | 状態 | 次の作業 |
|---|---|---|
| OOC-6 | 完了 | `627b56b4` で修正・回帰収録。再監査でも 987 原本・縮小版ともに OK |
| OOC-7 | 完了 | `627b56b4` で修正・回帰収録。再監査でも 1203 原本・縮小版ともに OK。追加の 16 KiB 条件は下記参照 |
| OOC-5 | 調査中 | 前回 16 回に加え今回も Release で 1 回非再現。破損の診断を取得し、原因・修正・回帰テストを結び付ける |
| P5.2 | 部分実装 | Reset 後の世代不一致は検出。借用元の破棄・移動・再利用時の寿命保証を確認し、期限切れ参照と課金返却を ASan で検査する |
| P5.3 | 部分実装 | 必要列と最終使用を射影まで伝達。判定専用列の解放位置、共有 CTE の保持量、不要列幅別のコピー量を比較する |
| P5.4 | 検証済み（部分） | 左右の行対応と NULL 拡張の単体テストは合格。Gather が必要な境界を整理し、常駐・退避時の位置とコピー量を比較する |
| P5.5 | 部分実装 | 副問い合わせにバッチ直接参照あり。集約・再帰を含めて消費者ごとに行変換を分類し、不要な変換を撤去して削減量を測る |
| P6.1 | 要照合 | 状態管理表に semi/anti と実装箇所を補い、NULL・NaN・±0・符号混在・照合順序で等価性と区画割当を照合する |
| P6.2 | 検証待ち | 整数・複合・文字列キーの並列構築を確認。各経路の適用条件、ワーカー別処理行数、直列時間、ピークメモリを記録する |
| P6.3 | 部分実装 | 共通の課金部品と DISTINCT 回帰を確認。集合演算・semi/anti を含む所有移転と統合の規則を照合し、中断時を含め grant 残高を検査する |
| P7.1 | 部分実装 | 公開依存はステージ単位。区画単位の公開条件を実装し、一部入力保留中の進行と EXPLAIN の待機計上を検証する |
| P7.2 | 検証済み（部分） | 書き込み失敗・期限切れの個別試験は合格。再読込・子区画確定を含む障害注入、資源解放、再分割量の照合を補う |
| P7.3 | 検証済み（部分） | 既存並列試験は演算子予算 2 MiB、grant 8 MiB。grant 2 MiB での直列動作と、並列可能な条件での Grace・Hybrid の SQL 実績を分けて記録する |
| P7.4 | 未完了 | OOC-6・7 は再生成功。OOC-5 の原因特定、OOC-2〜4 の保存操作列ごとの証跡、30 分以上のファズ全所見の照合が残る |
| P7 比較 | 保留 | `tinylamb-wt-quixote` は TinyLamb 側のワークツリー。Quixote 本体を取得・ビルドして同条件比較を再開する |
| P8.2 | 部分実装 | ハッシュ探索・集約更新は LLVM IR を直接生成する。デコード・Gather・出力を含む命令別の生成範囲を広げ、実 SQL の生成コードと実測を ON/OFF で照合する |
| P9.2 | 部分実装 | 常駐・Hybrid と spill 費用の比較あり。構築側・分割数・実体化位置・並列度を共通尺度で比較し、偏り・再分割を含む推定誤差と採否理由を記録する |
| 統合検証 | 未完了 | 関連 CTest 203/204、静的検査 4/6。並列テストの再失敗と別ワークツリー走査を調査し、同一候補で全ゲートを再検証する |

2026-12-19 再監査時点で完了は **2/18 件（11%）**。統合検証を含む台帳の件数で集計。部分実装・個別試験の合格は完了件数に含めない。

## 証拠台帳（追記用）

各 ID ごとに次の書式で記録する。ログが一時領域にしかない場合は、再現入力・コマンド・判定に使った数値と結果をリポジトリにも残す。

| ID・日付・担当 | 基点 → 検証 SHA・差分 | 実装箇所・テスト名 | 入力・環境・コマンド | 期待値と実測値・失敗・除外 | 証拠の所在・判定 |
|---|---|---|---|---|---|
| OOC-6・2026-12-19・Agent | `23ddb5d1` → `627b56b4` | `executor/detail/pipeline/ooc_group_agg_sink.cpp:2049` (`single_cd ? &skew_table_aggregates_ : &aggregates_`), `PipelineP3bTest.GroupAggPartialSpillSkewPreservesDistinctCounts`, `ooc6_seed987_groupby_distinct.test` | Thunder `build-audit` (GCC 15.2 Release+LLVM): `$HOME/tinylamb-ooc-audit.RFEuX2/{987,seed-987}.test`, 内側 SQL (`nv=3`), `pipeline_p3b_test` (1T/4T, relaxed/64KiB/32KiB+force_spill) | 修正前: `[I:2\|I:1240256\|I:8144562482875835903]` vs `[I:2\|I:482998\|I:8594162564303111189]`。修正後: `987` OK (spill 13.3MB), `seed-987` OK, 内側 SQL 3 条件すべて一致 (spill 16.5MB), 単体テスト PASS (10ms), 失敗 0・除外 0 | `627b56b4`, `query/testdata/ooc_regressions/ooc6_seed987_groupby_distinct.test`・**合格** |
| OOC-7・2026-12-19・Agent | `23ddb5d1` → `627b56b4` | `executor/detail/pipeline/ooc_group_agg_sink.cpp:2049`, `PipelineP3bTest.GroupAggPartialSpillSkewPreservesDistinctCounts`, `ooc7_seed1203_join_count_distinct.test` | Thunder `build-audit`: `$HOME/tinylamb-ooc-audit.RFEuX2/{1203,seed-1203}.test`, 単一 `COUNT(DISTINCT a.pad)` 変形, `pipeline_p3b_test` (1T/4T) | 修正前: `1203` 期待 `[S:dddd\|I:51\|I:51\|I:1169512\|I:255]` に対し `[S:dddd\|I:0\|I:0\|...]`, `seed-1203` 期待 53 に対し 0。修正後: `1203` OK (spill 29.1MB), `seed-1203` OK (spill 124.4MB), 単一 DISTINCT 版 OK, 単体テスト PASS (`expected_cd=51`), 失敗 0・除外 0 | `627b56b4`, `query/testdata/ooc_regressions/ooc7_seed1203_join_count_distinct.test`・**合格** |
| OOC-5・2026-12-19・Agent | `23ddb5d1` → `627b56b4` | 原因未特定（修正なし） | Thunder `build-asan-tpcds` (`sql_ooc_fuzz replay 409.test --op-timeout 300` ×3), `build-audit` (`GLIBC_TUNABLES=glibc.malloc.check=3` ×10), 監査同梱バイナリ (`$HOME/tinylamb-ooc-audit.RFEuX2/sql_ooc_fuzz` ×3) | 全 16/16 回 `OK`（異常終了 0・ASan 診断 0・結果差 0、各回 spill 2.8GB）。ただし過去の `corrupted size vs. prev_size` 原因未特定のため非再現扱い | 本台帳・**調査中（継続）** |
| P5.2/P5.4/P6.3/P7.1-3/P8.2/P9.2・2026-12-19・Agent | `23ddb5d1` → `627b56b4` | `DataChunkTest` (3/3), `HighProgramTest` (`PublicationSeparatesReaderFromConcurrentWriters`), `ParallelWorkTest` (`JoinWaitReachesEnclosingQueryOnce`), `PipelineP3bTest` (4/4), `ooc_primitives_test` (64/64), `differential_test` (LLVM ON/OFF 各 26/26), `SqlClusteredOrderTest` (18/18), `LateMaterializationPlanTest` (5/5) | Thunder `build-audit` (`ctest -LE scale -j$(nproc)` および個別バイナリ実行) | 対象単体テストすべて PASS。全非 scale CTest 6,452/6,454 PASS（失敗 2 件は `.claude/worktrees/vigorous-ptolemy-8359c3` に対する Python lint、スキップ 3 件） | `627b56b4`・**個別検証済み（詳細表・定量記録は残件）** |
| P7 比較・2026-12-19・Agent | `23ddb5d1` → `627b56b4` | 環境確認のみ | `ls -ld /home/kumagi/develop/*quixote*` | Quixote 実行ファイル・リポジトリ不在（`/home/kumagi/develop/tinylamb-wt-quixote` は TinyLamb `bench/duckdb-quixote` ブランチ）。再開条件: Quixote 本体を取得・ビルドし同 SQL・同入力で計測 | 本台帳・**保留（環境不足）** |
| OOC-6・2026-12-19・Codex | `627b56b4` → 再監査環境（下記） | `ooc_group_agg_sink.cpp:2055`、`GroupAggPartialSpillSkewPreservesDistinctCounts` | 987 / seed-987 を再生 | 両方 OK。spill 13,358,893 / 70,676,071 B。原本のウィンドウ処理で追加条件 3 件が MemoryLimitExceeded として許容された | `987.log`、`seed-987.log`・完了維持。内側 SQL の独立計算は今回未再実施 |
| OOC-7・2026-12-19・Codex | 同上 | 同じ DISTINCT 状態の修正・回帰試験 | 1203 / seed-1203 を再生 | 両方 OK。spill 29,096,437 / 123,781,999 B。各入力で追加の 16 KiB 条件 1 件は TooBigData。指定の 1 MiB とは別で、成功に数えない | `1203.log`、`seed-1203.log`・完了維持。51 / 53 の独立計算は今回未再実施 |
| OOC-5・P7.4・2026-12-19・Codex | 同上 | `409.test` の最終検査まで再生 | Release 1 回、並列度未記録 | 終了 0、spill 2,807,537,186 B。異常終了・結果差なし。ASan 反復、既知操作列の全照合、30 分ファズは今回未実施 | `409.log`・原因未特定、調査継続 |
| P5.2・P5.4・2026-12-19・Codex | 同上 | `expression/data_chunk.hpp:475`、`data_chunk.cpp:2141` | `DataChunkTest` 57/57。世代・行対応と JoinedGather 2 件を含む | Reset 後の無効化と左右の選択合成は合格。IsValid は借用元ポインタを参照するため、破棄後の安全性は世代比較だけでは確認できない | `tests.log`・ASan、課金返却、結合コピー削減量は未検証 |
| P5.3・P5.5・2026-12-19・Codex | 同上 | `pipeline_lowering.cpp:2020`、`pipeline_ops.cpp:4101`、`pipeline_ir.cpp:213,1107` | 最終使用情報と VisitCallBatches の呼び出し先を静的照合 | ProjectOp に last_use を伝達。副問い合わせは MapRowIndex で直接読める経路があり、Entry::Invoke には RowAt → AddRow が残る | 左記コード・変換の要否と削減量は未確定 |
| P6.1・P6.3・2026-12-19・Codex | 同上 | 実行契約「状態と再読み込み」、`ooc_{group_agg,hash_join,sort_distinct,setop_incsort}_sink.cpp` | 状態管理表と各演算子を照合。集合演算・偏りを含む追加 CTest 17/17 | 表に semi/anti の独立した対応記載なし。PartitionState::Reload や LocalBatchCache の使用を確認。全演算子での所有移転・返却の一致は未確認 | `additional.log`・部分検証 |
| P6.2・2026-12-19・Codex | 同上 | `ooc_hash_join_sink.cpp:546,4195,4355` | 索引構築の分岐を静的照合 | 複合・文字列は 32,768 行以上、複数ブロック、DOP > 1 でキー列のみ並列処理。行形式の単一整数は 65,536 行以上などの条件で並列、それ以外はコールバック経路 | 左記コード・ワーカー別実績は未計測 |
| P7.1・2026-12-19・Codex | 同上 | `pipeline_ir.cpp:1404–1470` | `PublicationSeparatesReaderFromConcurrentWriters`、`JoinWaitReachesEnclosingQueryOnce` | 両方合格。RequirePublication と WaveEnd は ready_after で先行ステージ数を管理。区画別の進行はこの試験では示せない | `tests.log`・区画公開と EXPLAIN 照合が残る |
| P7.2・2026-12-19・Codex | 同上 | `ooc_hash_join_sink.cpp:5600–5614`、RecursivePartitioner、SpillableStore | `RecursivePartitionerFlushBucketFailureLatchesError`、`FinalizeCancelsOnExpiredThreadDeadline`、`SpillChunkIoFailureAbortsLatchesAndReleasesGrant` | 3 件合格。結合の再分割では両側の処理成功後に親を破棄。全境界の障害注入と書込量照合は未完 | `tests.log`・部分検証 |
| P7.3・2026-12-19・Codex | 同上 | `ooc_hash_join_sink.cpp:5732`、`pipeline_p3b_test_part2.cpp:8329` | `SealedGracePairsHaveIndependentResumableOwners`、FULL OUTER、2 ワーカー、出力 7 行単位 | 合格。演算子予算 2 MiB、要求 grant 8 MiB。退避時に有限 grant が 4 MiB 未満なら MaxParallelWorkers は 1 を返す | `tests.log`・2 MiB grant の SQL 並列実績には含めない |
| P7 比較・2026-12-19・Codex | 同上 | ローカル配置の再確認 | `ls -d ~/develop/*[Qq]uixote*` | TinyLamb 側のワークツリーのみ。比較未実施 | 本台帳・保留 |
| P8.2・2026-12-19・Codex | 同上 | `expression/state_ir.hpp`、`jit.cpp:3565,3866` | LLVM ON の `DifferentialTest` 26/26 | 直接生成への移行前に探索と集約更新の生成を確認。当時の未コミット差分には多重度・状態スロット・整数の重み付き積が含まれた。命令別の実行量と OFF 比較は未確認 | `tests.log`・部分実装 |
| P9.2・2026-12-19・Codex | 同上 | `plan/implementation_rules.cpp:2047–2074` | `SqlClusteredOrderTest` 18/18、`LateMaterializationPlanTest` 5/5 | 常駐・Hybrid の費用に行数と spill を反映。分割数・並列度を含む候補全体の比較と実測誤差は未確認 | `tests.log`・部分実装 |
| 統合検証・2026-12-19・Codex | 同上 | `common/parallel_work_test.cpp:77`、静的検査 6 種 | 関連 CTest 186/187 ＋ 17/17。失敗試験を単独で再試行 | `ParallelWorkTest.ReusesHelpersAndExecutesEveryIndex` は観測スレッド 1、期待 2 以上。単独でも 2 回合格後に 3 回目で再失敗。OOC・性能 lint は `.claude/worktrees/vigorous-ptolemy-8359c3` 配下で失敗、他 4 種合格 | `tests.log`、`additional.log`、`retry.log`、各 lint ログ・未完了 |

**再監査環境（上表の Codex 行に共通）**　Thunder、HEAD `bd7e7e22` ＋未コミット差分。集約・結合・JIT 等の差分は監査時に保存していない。Release・LLVM ON の `build-audit` で Ninja は対象の再ビルド不要と判定。今回の記録は補足で、新規の完了判定には使用しない。一時ログは `/tmp/tmp.2VmLqOSm6L/`。

- 固定条件の 5 入力は全 SHA-256 一致。収録済みの 987・1203 縮小版も一致。入力ごとに別の作業ディレクトリで `"$bin" replay "$traces/$name.test" --verbose --op-timeout 300` を実行し、全 5 件が終了 0。許容された追加条件は上表に区別した。
- 関連 CTest の再現コマンドを以下に記す。再試行は 203/204 の集計外。静的検査は AGENTS.md §4 の指定どおり実施。全非 scale CTest、SQL オラクル、性能 A/B は今回未実施。

```bash
ctest --test-dir build-audit -j8 -LE scale --output-on-failure -R '^(DataChunkTest|HighProgramTest|ParallelWorkTest|SqlClusteredOrderTest|LateMaterializationPlanTest|.*Differential.*|.*PartitionerTest|SpillableStoreTest|OocPrimitivesTest)\.|^PipelineP3bTest\.(GroupAggPartialSpillSkewPreservesDistinctCounts|SealedGracePairsHaveIndependentResumableOwners)'
ctest --test-dir build-audit -j6 -LE scale --output-on-failure -R '^PipelineP3bTest\..*(SetOp|ParallelGroupAgg|HybridHash|Grace|Semi|Anti|GroupAggSkew|DistinctOutput|Tuple|ExactF64)' -E 'SealedGracePairs'
ctest --test-dir build-audit -j4 --output-on-failure -R '^ParallelWorkTest\.ReusesHelpersAndExecutesEveryIndex$' --repeat until-fail:10
```

初版の固定条件の SHA-256 は以下の値。初回コミット前も `sed -n '/^## 固定条件/,$p' TODO.md | sha256sum` で照合する。進捗更新時にこの値を再計算して書き換えない。

`c174ea446121bf2a9a95f5e375cd2b897333dd39822a6b2acfca34e5752e4465`

## 固定条件（ここから末尾まで）

### 変更と完了判定の規則

- 通常の進捗更新は上の二つの台帳に限る。ID と条件を削除・縮小・別作業へ置換しない。完了した行も証拠への参照とともに残す。分割時は親 ID の全条件を子に対応付け、すべて合格するまで親を開いたままにする。
- 条件・対象・閾値・比較対象・検証方法の変更には、旧条件、新条件、理由、失われる保証を示してユーザーの明示承認を得る。承認記録を残し、条件変更と完了判定を別の変更にする。未承認なら旧条件を維持する。
- 各項目の「完了」と「検証」はすべて必須。実装だけなら「検証待ち」、入力や環境不足なら「保留」として不足物と再開方法を記す。非再現、試験未発見、未実行、スキップ、タイムアウト、失敗の除外は合格に数えない。既存実装で満たす場合も同じ証拠を残す。
- 完了にする前に、証拠台帳の全欄を埋める。実装 SHA に加え、未コミット差分がある場合は検証対象の差分も保存する。再実行で不一致が出たら再オープンする。手元の古いバイナリや過去の速度比による代用は禁止。
- [AGENTS.md](AGENTS.md) と [実行契約](docs/ir/73-execution-contract.md) に従う。[LambIR](docs/ir/74-lambir.md) から `CodegenBuilder` で LLVM IR を直接生成し、通常実行と共通の PipelineExecutor で呼び出す。SQL 形状・ベンチマーク・主キー前提の特例、演算子の並びを if で認識する融合、別実行器、オラクルの緩和は禁止。浮動小数点集約の再現性を維持する。
- 通常更新では、以下の出力が空であることを確認する。初版のコミットがまだない場合は、最初にこの版を保存してから判定する。

```bash
base=$(git log --reverse --format=%H -S '## 固定条件（ここから末尾まで）' -- TODO.md | head -1)
test -n "$base" && diff -u <(git show "$base:TODO.md" | sed -n '/^## 固定条件/,$p') <(sed -n '/^## 固定条件/,$p' TODO.md)
```

### 共通の検証方法

- 変更前後で同じ入力・SQL・型・照合順序・コンパイラ・CPU 割当を使う。常駐、低予算、強制退避を各 1 ワーカーと複数ワーカーで実行する。実際のワーカー数、grant、退避量を記録し、強制退避ケースで spill が発生していなければ入力を増やす。並列ケースで直列に戻った場合は理由を記録し、並列動作の証拠には使わない。
- スキーマ・全セル・NULL・行の多重度・エラーを比較する。順序が定まる場合は順序も一致させる。結果の要約値だけで閉じない。誤答の修正は変更前の失敗と変更後の成功を同じ入力で示す。新規テストは対象層に追加し、既存テストの名前だけで完了にしない。
- 性能・資源の判断には EXPLAIN ANALYZE、Dump、プロファイルを採取する。コピー・実体化・デコード・行変換・直列時間・待機時間・再分割量、ピーク RSS、追跡外メモリ、spill を入力行数とともに記録する。重なる指標は足さない。未計測をゼロとしない。

### 最優先の再現入力

監査時の保管先は Thunder の `$HOME/tinylamb-ooc-audit.RFEuX2`。同梱バイナリは当時の記録用。対象コミットから再ビルドする。入力がない環境では同じ操作列を取得するまで保留する。seed だけの再生成では異なる操作列になり得る。

```bash
set -euo pipefail
traces="$HOME/tinylamb-ooc-audit.RFEuX2"
(cd "$traces" && sha256sum -c - <<'SUMS'
248904fae46ba8e6999d3fd47a9778b21e706fe76353e2e9bd21d76a7db58cf2  987.test
70168f87cc1e8d9400149c425edcc92c56ad7c6ef6c5b66bc2a4238bf4cabf8d  seed-987.test
2f395ffa0c2e41b8d3a658d2485c01713f29eada739c51f8eedfee36778ee426  1203.test
140b7078a98ee159d2e34b51b3fc3570aaaf899cd2020305b8a578e6929d7be5  seed-1203.test
fe1d44f044066bdcd4b08224436aa23c09e10d0d0f9e87b90e5bf9fe9857cadc  409.test
SUMS
)
cmake -S . -B build-audit -G Ninja -DCMAKE_BUILD_TYPE=Release -DTINYLAMB_ENABLE_LLVM_JIT=ON
cmake --build build-audit -j"$(nproc)" --target sql_ooc_fuzz
bin="$PWD/build-audit/sql_ooc_fuzz"
out=$(mktemp -d)
echo "$out"
rc=0
for name in 987 seed-987 1203 seed-1203 409; do
  mkdir "$out/$name"
  (cd "$out/$name" && "$bin" replay "$traces/$name.test" --verbose) >"$out/$name.log" 2>&1 || rc=1
  tail -n 6 "$out/$name.log"
done
test "$rc" -eq 0
```

#### OOC-6　seed 987 の GROUP BY と DISTINCT

- **完了**　予算で集約値が変わる原因を特定して修正し、縮小例を [OOC 回帰入力](query/testdata/ooc_regressions/) に収録する。縮小時の集約結果はともに 2 行だが、検査用 SUM は 1240256 と 482998 に分かれた。件数一致だけでは検出できない。
- **検証**　上記の 987 原本・縮小版と、外側のハッシュ集約を外した SQL を実行する。制限緩和、256 KiB、4 KiB ＋強制退避で、pad ごとの COUNT(v)、SUM(k * g)、COUNT(DISTINCT pad)、BIT_XOR(k)、HAVING の通過行を独立に計算した期待値と一致させる。

#### OOC-7　seed 1203 の JOIN 後の COUNT(DISTINCT)

- **完了**　結合出力から DISTINCT 状態の更新・統合・最終出力まで、最初に差が生じる位置を特定して修正する。縮小例を回帰入力に収録する。
- **検証**　1203 原本・縮小版を制限緩和と 1 MiB で再生する。非 NULL の pad 集合を独立に数え、同じ COUNT(DISTINCT a.pad) の両出力が原本で 53、縮小版で 51 となることを確認する。誤答は両方 0。SUM、MAX、グループキーも照合し、集約式を一つにした場合も試す。

#### OOC-5　seed 409 のヒープ破損

- **完了**　最終 `check full t1` の SIGABRT（`free(): invalid pointer`、ヒープ破損）の原因と修正箇所を証拠で結び付け、再発条件を検査する回帰テストを収録する。旧 409 の復旧後 COUNT 不一致とは別件。
- **検証**　上記 409 を通常版と ASan 版で反復する。破損時のスタックまたは寿命違反を特定できる診断、反復数、並列度、終了状態を残す。修正後に両構成で異常終了・診断・結果差がゼロであること。原因不明のまま再現しなくなった場合は調査中を維持する。

### P5　列の参照と実体化

#### P5.2　借用列の寿命

- **完了**　[列ビュー](expression/data_chunk.hpp)から物理形式、辞書の同一性、行対応、NULL、借用元、有効期間、課金先を追える。Reset・再利用・破棄後に古い参照を読まず、ページラッチ解放後に裸ポインタを保持しない。
- **検証**　`UnifiedFormatTracksLifetimeAndComposeRowMapping` を起点に Flat・Constant・Dict8、同じコードで内容の違う辞書、範囲・疎・重複・逆順・NULL 拡張を組み合わせる。所有列を使った参照結果と照合し、期限切れ参照の拒否または所有権移転、最後の利用者の解放後の課金返却を ASan とテストで確認する。

#### P5.3　スキャンから射影までの列保持

- **完了**　[FilterOp・ProjectOp](executor/detail/pipeline/pipeline_ops.cpp) と [BatchFrame](executor/detail/pipeline/pipeline_ir.cpp) で選択と列対応を維持し、判定専用列を High IR の最終使用で解放する。共有元は全消費者の要求を満たすまで保持する。
- **検証**　同じ行数で不要列を狭い整数・長い文字列に変え、低・高選択率、直接射影・計算射影、共有 CTE の異なる列要求を試す。必要列、解放位置、保持バイトとコピー量を比較する。不要列の幅に比例した中間コピーがなく、直接参照可能な区間で不要な詰め直しがないことを示す。

#### P5.4　結合出力の行対応

- **完了**　[結合](executor/detail/pipeline/ooc_hash_join_sink.cpp)の各出力列が参照する側と元の行番号を消費側まで保つ。キー、残余述語、出力、行位置の要求を区別する。必要な Gather は所有期間・退避・密な入力の要求など理由を説明できる境界に限る。
- **検証**　`JoinedGatherMapsBothSidesAndKeepsPositions` と `JoinedGatherNullExtendsOuterRowsAndComposesOnce` に加え、左右に選択がある多対多、左右不一致、NULL-safe、外部結合、不要な広い列を実行する。選択の合成が一度だけで、常駐と退避再読込の列順・位置・多重度が一致し、中間コピーが減ることを示す。

#### P5.5　集約・再帰・副問い合わせの消費側

- **完了**　グループ ID 解決と状態更新が選択・辞書・行対応を直接利用する。[VisitCallBatches と Entry::Invoke](executor/detail/pipeline/pipeline_ir.cpp) の消費者ごとに RowAt → AddRow の要否を分類し、不要な変換を撤去する。関係全体の保持が必要な箇所では所有権・課金・退避・エラー伝播を維持する。
- **検証**　スカラー 0・1・複数行、EXISTS、IN、ANY/ALL、ARRAY、相関、再帰差分、空入力、最終バッチ後の失敗を比較する。呼び出し別の変換数、保持量、ピーク RSS、spill を記録し、削減対象で変換が減り、残る変換の必要性を入力ごとに示す。

### P6　パーティションの状態

#### P6.1　契約と実装の照合

- **完了**　整数・複合・可変長の結合、集約、DISTINCT、semi/anti、集合演算ごとにキー表現、等価性、ハッシュ、保持列、所有ワーカー、課金、統合、公開、破棄を実装箇所付きで[状態管理表](docs/ir/73-execution-contract.md)に対応付ける。同じ契約で異なる物理表を選べる。
- **検証**　各表の構築から破棄までを常駐・退避の両方で追跡する。NULL、NaN、±0、符号混在、照合順序について、等しいキーが同じ区画に入り、各方式の結果が一致することをテストする。

#### P6.2　並列索引構築

- **完了**　複合・文字列キーも区画ごとに構築し、索引作成だけのために全列を復元しない。重複鎖、未一致行、NULL-safe、実行時フィルタの公開順を保つ。
- **検証**　BuildInt64Parallel、BuildHashIndexWithCallback、BuildTupleJoinIndexFromCollection の適用条件を示し、単一整数・複合・可変長・強い偏りのあるキーで比較する。ワーカーごとの処理行数、残る直列区間と所要時間、状態量、行変換、ピークメモリを記録し、並列対象で複数ワーカーの構築実績を示す。

#### P6.3　所有・課金・統合の統一

- **完了**　GROUP BY、DISTINCT、semi/anti、[集合演算](executor/detail/pipeline/ooc_setop_incsort_sink.cpp) が同じ所有移転・予約・返却・統合の規則を使う。存在、出現回数、集約値を区別し、移行した処理の旧経路を撤去する。
- **検証**　重複・NULL・偏りを含む入力で ALL と DISTINCT、局所集約と統合後を比較する。Combine・Finalize・退避・中断の前後で状態の所有者と grant 残高を検査し、二重課金・未返却・更新欠落がゼロであること。OOC-6・7 と [ExactF64Sum](expression/exact_sum.hpp) の並列・退避時の再現性も確認する。

### P7　公開・再開・並列実行

#### P7.1　公開と同期

- **完了**　Pipeline IR の RequirePublication、Verify、WaveEnd、BeginWave、RunStageTasks で区画ごとの入力完了と公開条件を表現する。全体確定を要する順序・集約・外部結合と、独立に読める区画を区別する。
- **検証**　入力の一部を意図的に保留し、未公開区画の読み出し拒否と公開済み区画の進行を検査する。`PublicationSeparatesReaderFromConcurrentWriters`、`JoinWaitReachesEnclosingQueryOnce` と EXPLAIN で実待機の一度だけの加算を照合する。待機時間の長短を単体テストの合否に使わない。

#### P7.2　退避・再分割・再開

- **完了**　[RecursivePartitioner](executor/detail/ooc/recursive_partitioner.hpp) と SpillableStore が処理済み範囲、未消費入力、再開位置、親子の所有権を保つ。両側の書き込み確定前に親を破棄しない。
- **検証**　偏りで再分割を発生させ、小さい出力バッチで中断・再開する。書き込み、再読込、子区画確定の各境界でキャンセル・I/O 失敗を注入する。正常時は各入力の寄与が一度だけ、失敗時は所定の Status が伝播し FD・grant・一時ファイルが解放されること。再分割量を実際の書き込みと照合する。

#### P7.3　Grace・Hybrid の並列処理

- **完了**　公開済みの独立区画を既存ワーカーが処理し、カーソルと作業領域を混用しない。常駐区画の振り分け、未一致出力、grant・FD 上限、期限、失敗伝播を保ち、直列に戻す条件を列挙する。
- **検証**　`SealedGracePairsHaveIndependentResumableOwners` と SQL からの強制退避で Grace・Hybrid を別々に通す。FULL OUTER、重複、残余述語、2 MiB grant、小出力バッチを含める。区画別に担当ワーカー、処理件数、公開順、待機時間、再分割量、最大 FD 数を記録し、並列可能な入力で複数ワーカーが実際に処理したことを示す。

#### P7.4　OOC 正しさの最終判定

- **完了**　OOC-5・6・7 がすべて合格し、既知の回帰と新たなファズ所見に未分類・未解決の正しさの問題がない。分類名の一致だけで別の操作列を除外しない。
- **検証**　[OOC ファズ手順](docs/ooc_fuzzing.md)で保存済み操作列を再生する。WAL 回収後の FD 残留（28、222、230、254、280、281、285、294、354）、低予算の停止（47、111、346、351、418）、一時領域上限（126）を照合する。反復後の FD 増加なし、期限内の進行または規定の中断、PreCommit 失敗後と再起動後の全列の原子性を確認する。30 分ファズの各所見に入力・分類・再生結果・処置を対応付ける。

#### P7 比較　Quixote との実行構造の比較

- **完了**　両リポジトリの SHA、ビルド設定、SQL、入力、スレッド、メモリ、ウォームアップ、結果取得範囲を記した比較表を残す。スキャン、選択、結合、集約、並列化、退避、生成コードの差を実装と実測に対応付ける。
- **検証**　TPC-H、TPC-DS、演算単位の試験で同じ入力・SQL の結果を先に照合する。手書きプランは別集計にし、未対応 SQL、索引・制約・精度・可視性・入力形式の差を開示する。実行不能な範囲は保留する。DuckDB の合計時間や過去の比較だけで閉じない。

### P8〜9　コンパイルと物理方式選択

#### P8.2　データ処理の LLVM IR 直接生成

- **完了**　列ロード、デコード、有効性、比較、選択、ハッシュ、検索、Gather、状態更新、出力の各処理について、LambIR の演算や[カーネル仕様](expression/state_ir.hpp)、[LLVM 生成箇所](expression/jit.cpp)、実際の利用箇所を対応表にする。各処理のデータ操作が生成コードに現れ、制御だけを生成して C++ に丸ごと委譲する区間は未達として残す。
- **検証**　P5 で変換量が多い実 SQL から各処理を通し、LambIR と生成 LLVM IR または逆アセンブル、実行件数、コンパイル時間、再利用回数、カーネル内処理量を残す。LLVM ON/OFF の別ビルドで AST・Bytecode と全結果、短絡、NULL、オーバーフロー、エラー抑制、浮動小数点集約を照合する。ステージ数や特定集約の成功だけでは閉じない。

#### P9.2　物理コストモデル

- **完了**　[物理方式の選択](plan/implementation_rules.cpp)で結合の構築側、分割数、実体化位置、並列度を共通尺度で比較する。各候補の行数・列幅・選択率・キー偏り・コピー・退避・再分割の推定、費用内訳と採否理由を追える。
- **検証**　統計なし・最新・陳腐化・偏りのある入力で各選択軸の候補と実測を並べ、推定誤差と方式が変わる条件を記録する。統計更新、別スナップショット、LayoutGeneration 変更、プラン再利用を `SqlClusteredOrderTest` と追加テストで検査し、観測順序への誤依存と結果差がゼロであることを示す。

### 統合検証

- **完了**　上記全 ID に個別の合格証拠があり、同じ候補 SHA で以下を通す。未実行、除外、失敗、スキップを成功件数に含めない。対象条件を覆うテストがスキップされた場合は必要な環境で実行するまで保留する。
- **検証**　[AGENTS.md](AGENTS.md) §4 の静的検査 6 種（指定の strict-stale を含む）、非 scale CTest、LLVM ON/OFF の差分テスト、SQL オラクル、30 分以上の OOC ファズを実行する。以下は Release 側の開始手順。OOC-5 の ASan、LLVM OFF、SQL オラクルは別途必要。ファズは既知分類の無視を無効にして、終了コードと所見一覧の両方を確認する。

```bash
set -euo pipefail
cmake --build build-audit -j"$(nproc)" --target all sql_ooc_fuzz
ctest --test-dir build-audit -j"$(nproc)" -LE scale --output-on-failure
unset TINYLAMB_OOC_FUZZ_IGNORE TINYLAMB_OOC_FUZZ_SKIP_OPS
python3 scripts/ooc_fuzz.py run --bin "$PWD/build-audit/sql_ooc_fuzz" --out "$(mktemp -d)" --minutes 30 --minimize
```

- **性能変更の検証**　[roadmap_bench.py](scripts/roadmap_bench.py) の run・compare と [bench_gate.py](scripts/bench_gate.py) で同条件の変更前後を比較する。計画・コンパイルと純実行を分離し、幾何平均、中央値、p90、勝率、最大改善 1 件除外、1T → 複数スレッド、RSS、追跡外メモリ、spill、結果差分を [BenchmarkHistory.md](BenchmarkHistory.md) に記録する。結果差分ゼロと各ゲートの合格を確認する。
