# Quixote と TinyLamb の TPC-H 性能差と改善計画

2026-12-18。TinyLamb の調査基準は `7a5b7c7f`、Quixote は [0.5.1 のソース](https://github.com/kenn-io/quixote/tree/1c91c98072e07932882e57e5f60553c4664ec02a)。公開測定とローカル保存値の再集計、ソース調査による提案。現行 HEAD の再測定、個々の改善効果の実証は未実施。

**最初に検証するのは、大きな結合の前後で何行、何バイトを持ち回るか。** 主キーがあれば結合前に集約できる候補を増やす。主キーがなくても、選択されない列の展開と結合表の重複保持は減らせる。両者を別々に測る。大規模で spill が支配的なら後者を優先する。

## 1. どの数字を目標にできるか

[Quixote の計測方法と全結果](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/docs/user/benchmarks.md)では EPYC 7763 の単一ソケット、SF100、同じ Zstd Parquet 23 GiB、OS キャッシュ warm、全件を Python の Arrow 表にするまでを計測。SQL の解析・計画を含む。検算後3回の中央値を22問合計。Quixote の予算は runtime 16 GiB、query 8 GiB、公開 SQL の最大作業メモリ 1.8 GiB は RSS と区別する。DuckDB は既定のメモリ設定。

| 物理コア | Quixote SQL 秒 | DuckDB 2.0.1 秒 | DuckDB / Quixote |
|---:|---:|---:|---:|
| 1 | 393.61 | 648.16 | 1.65× |
| 8 | 52.83 | 98.98 | 1.87× |
| 32 | 17.40 | 37.69 | 2.17× |
| 64 | 13.01 | 30.15 | 2.32× |

64コアの手書きプランは10.71秒。SQL 同士では22問すべてで Quixote が速い。1→64コアの短縮は30.3倍と21.5倍で、単一コアの差に並列効率の差も加わる。Q18 と Q21 の大きな差だけでは全体を説明できない。スケーリング表から特定の実装の寄与率までは分からない。

重要な非対称性がある。[Quixote の登録処理](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/benchmarks/tpch/eval.py#L309)は全8表の宣言主キーを未検証で信頼する。[DuckDB](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/benchmarks/tpch/bench_duckdb.py#L59-L61) は主キーなしの read_parquet ビュー。[TinyLamb の DDL](../../benchmark/tpch_benchmark.cpp) にも主キー指定がなく、[比較ハーネス](../../benchmark/comparison/workloads.py)は NUMERIC を DOUBLE PRECISION に変換する。ネイティブ格納と Parquet、数値型、クエリ定数、結果転送の違いを跨いで倍率を掛け合わせることはできない。

### TinyLamb の保存結果から何を調べるか

[記録条件](../../benchmark/comparison/reports/lakeserve/README.md)と[クエリ別原票](../../benchmark/comparison/reports/lakeserve/per_query_sf100_32t.json)は evo-x2、32論理スレッド、24 GiB、SF100、DuckDB 2.0.0。旧実行系で TinyLamb 20.747秒、DuckDB 21.015秒。TinyLamb が遅い問だけの差の和は10.641秒。その73.9%を Q10・7・13・3・8 が占め、Q21 単独の勝ち10.170秒がほぼ相殺する。Q21 を除くと20.090秒対10.189秒。Q21 は採点に残し、一問への依存を別に監視する。

別のローカル保存物 `benchmark/comparison/reports/sf300-5db/comparison.tsv`（未追跡、Thunder、32T、24 GiB、ファイル版）の TinyLamb / DuckDB は SF1 0.222 / 0.289秒、SF10 2.780 / 2.348秒、SF30 15.602 / 7.917秒、SF100 552.014 / 33.529秒。SF300 は共通成功3問のみ。SF30→100 の TinyLamb 約35倍という段差は再現を最優先する。版・プラン・spill 内訳が特定できず、原因は未確定。旧実行系削除や直近の結合・集約変更を跨ぐため、どの保存値も現在値として扱わない。

## 2. 実装差と移植の判断

### A. 主キーと結合の多重度を集約位置まで伝える

[Quixote の GroupBelowKeyJoins と GroupBelowOuterJoin](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/sql/planner.cc#L1465-L1650) は、一意な表の列を集約後に付ける、または外部結合の非保存側を先に集約する。[開発時の対照実験](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/docs/development-progress.md#L1323-L1347)では主キーあり同士の SF10 Q10 が201–209→132–136 ms、ピーク約0.44→0.23 GiB。これは公開 SF100 の主キー有無の効果量とは異なる。

TinyLamb にも [ReduceGroupByFdOne](../../query/sql_normalizer.cpp) があり同一表の主キーで従属列を除ける。しかし標準 DDL では根拠がない。[EagerAggOverJoin](../../plan/cascades_aggregate_rules.cpp) は内結合、片側に必要列が揃う COUNT/MIN/MAX 等に制限。未結合行の SUM が例外を起こし得るため除外している。これを単に解除しない。

- [Memo の IsUniqueOn](../../plan/cascades.hpp) を起点に複合キー全体、等値類、射影後の列の由来、NULL 拡張を追う。NDV 推定はコスト専用。キーを証明できなければ通常の結合を維持する。実際の SQL が集約まで Memo に入るかをまずトレースし、[grouped lowering](../../query/grouped_pipeline_lowering.cpp) で決め直される場合は選択済み物理計画をそのまま下ろす。
- 最初の規則は一意な保存側のキーごとの LEFT JOIN + COUNT。非保存側の安全な条件を適用し、キーごとに集約してから LEFT JOIN。未一致で COUNT(右列) は0、COUNT(*) は1。右列の NULL、重複、追加 ON 条件、空表を反例テストに含める。Q13 が診断例。
- 次に多対一の内結合で、事実側キーで集約した後に広い属性を引く候補を作る。Q10 なら注文と明細から顧客キーごとの集約へ進み、顧客・国を後置する。次元側フィルタや欠損で落ちる行には、必要なら先に正確な semi join を行う。SUM は評価対象・順序・例外・丸めの同値性を証明できる範囲だけ。照合順序、NaN、負のゼロ、代表値を保持できない場合も不採用。結合前後の行数、列幅、群数、追加探索と spill 費用で選ぶ。

### B. 結合表を一度だけ構築し、正確な集合を使い切る

[Quixote の MakeMembershipBitmap](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/join.cc#L1360-L1420) は、整数の semi join や build 列不要かつ一意な inner join を正確な集合検査で完結できる。範囲が適する場合は行 ID の直接参照も使う。TinyLamb には RPT、動的フィルタ、整数集合、salt 付きの結合表がある。差を調べる単位は「フィルタあり」ではなく、通過後に何をさらに構築・探索するか。

[OocHashJoinSink](../../executor/detail/pipeline/ooc_hash_join_sink.cpp) の調査基準版では、通常の hash_index 構築後に TryBuildColumnarBuildChunk、TryBuildTupleJoinIndex を呼ぶ。後者は列チャンクがない場合などに build_rows から再構築する。全結合で三重保持するわけではない。作業ツリーでは直接構築への変更が進行中なので、統合後に残る二重保持だけを対象にする。

- build の入力、常駐表、索引、spill 用バッファ別に同時生存バイトを記録。既存 sink 内で用途別に必要な表現を選び、同じキーの再ハッシュと行の再構成をなくす。部分 spill や取り消し時も所有権と grant を一度だけ移す。
- 完全に構築済みで欠落のない集合、残余条件なし、NULL 規則一致が必要。inner はさらに一意性と build 出力不要を確認。Bloom の陽性では一致を確定しない。重複検出・疎な範囲・grant 不足時に再構築できるよう入力を保持し、確定後に解放。outer、NOT IN、NULL-safe 等は証明がなければ対象外。
- Q3・7・8・9 では各辺の推定対実測、build 側、フィルタ公開時点、probe 通過率、出力幅を確認。初めて行数が膨らむ辺から [実装規則](../../plan/implementation_rules.cpp) のコストを直す。スキャン射影は現コードで既定 ON。

### C. 絞り込みをデコードと列の受け渡しまで貫く

[Quixote の Parquet 読み出し](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/docs/parquet.md#L110-L123)は選択行だけ辞書を引き、借用可能な場合は選択ベクトルのまま渡す。圧縮ページの展開自体は残る。[TinyLamb の FullScanIterator](../../table/full_scan_iterator.cpp) も zone map、フィルタ列先読み、通過ゼロ時の出力列省略を実装済み。一方、少数でも通過すれば列ブロックを解決し、[FillTypedBatch](../../executor/detail/pipeline/pipeline_ops.cpp) で TypedCellBatch から DataChunk に詰める箇所がある。

- TLCS の圧縮読取量、展開値数、辞書参照数、コピー量を別々に測る。疎な選択は既存 codec の選択行取得、密なら連続展開。出力先を ColumnVector に寄せ、寿命保証のある連続列のみ借用。辞書 ID は辞書の同一性と照合順序が保てる範囲で使う。ラッチ解放後の裸ポインタ、未課金の pin、MVCC 差分の見落としを防ぐ。
- Q6・12・14・19 と無選択の対照を使う。古い [perf 記録](../ir/60-operator-inventory.md) のデコード27.3%、コピー等13.8%は仮説の根拠に限る。Q10 失敗・他作業同居の記録であり、現在の CPU 比率ではない。

### D. 並列集約の末尾と順序の活用

[Quixote の並列 merge と解放](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/docs/development-progress.md#L246-L275)では入力解放の直列区間も短縮した。[PruneOrderedRange](https://github.com/kenn-io/quixote/blob/1c91c98072e07932882e57e5f60553c4664ec02a/src/grouping.cc#L836-L849) は順序を保証できる限定的な集約で、区間の両端を残して内部の確定群に条件を適用する。

TinyLamb の [OocGroupAggSink](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) は既に並列 radix merge と並列 spill 処理を持つ。compute_radix_parts は最大32分割。32T 以下の遅さをこの上限だけでは説明できない。各 partition の所要時間、最大/中央値、最終出力・解放待ちを測り、偏りがある場合だけ grant と DOP に応じて分割・再割当する。既存 StreamGroupAgg の採用範囲も確認する。全区間の順序証明、境界を跨ぐ同一キーの併合、LayoutGeneration 検証ができる場合に限り、ORDER BY がなくても確定群を早く破棄する。Q18 は旧測定で既に競争力があるため、現行でメモリ圧迫が観測された場合に繰り上げる。

## 3. 着手順と合否判定

以下の数値目標は提案であり、予測値ではない。

| 段階 | 作業単位 | 継続判断 |
|---|---|---|
| P0 計測 | Thunder の /mnt/sandbox に同一生成元の fixture を固定。SF1/10/30/100、まず32T・24 GiB で全22問を完走。失敗も残す。次に1/8/16物理コアと32T SMT、8/24 GiB で原因を分離 | 各問で時間差、初めて膨らむ演算子、spill 開始点を特定。SF100 の段差が再現するなら最初にその演算子を直す |
| P1 制約と計画 | 主キーなしを基準に維持し、検証済み主キーありを別計測。Q10/13 の適用可否を記録。A の COUNT 規則、次に多対一規則を別々に評価 | 結合入力行数・群キー幅・ピークのいずれかが減り、同一 DDL 内の実行時間も改善。制約の追加だけの効果を実装成果に含めない |
| P2 実行系 | B の重複構築解消、集合再利用、C の選択デコード、コピー削減を個別に比較。P0 で spill が主因なら B を P1 より先に実施 | SF30/100 の制約なしでも改善。ピーク RSS、RSS と追跡量の差、spill 往復量を増やさない |
| P3 並列性 | D のうち末尾時間を支配した処理のみ変更。TPC-DS・ClickBench・高偏り・真の spill で再検証 | 1T を維持し、16物理コアと32Tの両方で評価。強制 spill でも正答・完走 |
| 全体目標 | 第1目標は同条件 SF100 で DuckDB と同等以下の合計時間、最速勝ち1問を除いても同等以下。次の目標は DuckDB の半分 | 全22問正答、タイムアウトなし。幾何平均・中央値・p90・勝率・各問の正の差の和も併記 |

**比較を二系統に分ける。** ネイティブ同士は TinyLamb と DuckDB の同一 SQL・型・制約・結果収集で比較する。公開値の再現は Quixote と DuckDB の同一 Parquet で行い、Quixote の主キー登録だけを外した差も測る。共通入力経路がない場合は三者の絶対順位を出さない。主キー索引の構築時間・容量・アクセス経路変化も別記する。

**測定契約。** SHA、ビルド、CPU 固定、データと SQL のハッシュ、DB サイズ、ANALYZE・TLCS 化、キャッシュ状態を保存。初回と warmup 1 回後の最低3回の中央値を分離し、僅差は交互7回。全件取得までと純 exec_ms を両方記録。EXPLAIN ANALYZE と perf は時間測定から分離。予算を変えて spill が消えても遅ければ CPU・デコード・同期待ちを調べる。支配的な一問に対する上限はその問の全体比で見積もり、改善倍率を掛け合わせない。

**変更ごとの検証。** 各層で反例テスト、結果の多重集合と指定順序・同順位・NULL・型を比較。SQL oracle、式変更時は differential、OOC 変更時は30分のプロセス外 fuzz。roadmap_bench.py run / compare、bench_gate.py、6 lint、非 scale CTest を通し、採用結果を BenchmarkHistory.md に残す。すべて既存 PipelineGraph と OOC sink 上で行い、クエリ番号による分岐や専用演算子は作らない。

## 付録　22問の比較

左2列は上記 Quixote 公開表の丸め済み秒を ms に換算。右3列は旧 TinyLamb の原票から ms 単位で丸めた。差は丸め前の TinyLamb − DuckDB。左右の機材と格納方式が異なるため、比較は各組の中に限る。

| 問 | Quixote SQL | DuckDB Parquet | 旧 TinyLamb | DuckDB native | 旧 TinyLamb の差 |
|---|---:|---:|---:|---:|---:|
| Q1 | 540 | 1210 | 786 | 362 | +424 |
| Q2 | 140 | 310 | 41 | 114 | -73 |
| Q3 | 620 | 1490 | 1691 | 542 | +1149 |
| Q4 | 410 | 1100 | 212 | 404 | -192 |
| Q5 | 780 | 1550 | 791 | 507 | +284 |
| Q6 | 310 | 890 | 440 | 125 | +315 |
| Q7 | 840 | 1510 | 2226 | 463 | +1763 |
| Q8 | 940 | 1810 | 1381 | 348 | +1034 |
| Q9 | 1180 | 2790 | 2331 | 1605 | +726 |
| Q10 | 630 | 1650 | 2966 | 513 | +2453 |
| Q11 | 110 | 230 | 47 | 50 | -4 |
| Q12 | 430 | 1070 | 345 | 248 | +97 |
| Q13 | 460 | 1270 | 3051 | 1588 | +1462 |
| Q14 | 580 | 1160 | 457 | 258 | +199 |
| Q15 | 530 | 1080 | 629 | 205 | +424 |
| Q16 | 130 | 270 | 290 | 315 | -26 |
| Q17 | 640 | 1870 | 379 | 273 | +106 |
| Q18 | 670 | 2550 | 1278 | 1330 | -52 |
| Q19 | 520 | 1180 | 397 | 194 | +203 |
| Q20 | 670 | 1290 | 223 | 272 | -49 |
| Q21 | 1710 | 3530 | 657 | 10827 | -10170 |
| Q22 | 160 | 340 | 129 | 472 | -343 |
