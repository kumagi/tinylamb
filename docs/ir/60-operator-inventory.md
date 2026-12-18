# 60. 12 ベンチの演算子・状態・式の棚卸し

2026-12-07 の計測。[50 §10](50-pipeline-layer.md) の「どの状態の型・入口から IR に載せるか」を決めるための材料。

## 0. 結論

1. **今のベンチでは、Cascades の物理演算子の木はほとんど使われていない。** 8 スイート 190 クエリのうち **184 クエリ（SF100 の実行時間の 99.8%）は、Cascades が選んだ物理演算子が `Relational` 1 つだけ**で、中身は `RelationalExecutor`（文単位の関係評価、[`docs/executor/80`](../executor/80-window-recursion-distribution.md) §6）が内部の経路選択で実行している。演算子の木（`PipelineLowering` と OOC のシンク）で動いたのは ClickBench の 6 クエリ（時間の 0.2%）だけ。
   - したがって「Cascades の物理プランから IR を機械的に作る」という前提は、今のままでは成り立たない。IR の入口をどこに置くかを決める必要がある（§5）。
2. **時間の大部分は「スキャン＋絞り込み」と「結合（＋融合された集約）」**。SF100 の時間を実行時のタイマーで配分すると、スキャン＋絞り込み 28%、結合 21%、build_input のうち結合・スキャン以外 30%（主に結合と集約を融合した経路と推定）、どのタイマーにも入らない時間 16%。ソート・TopN・窓関数・明示的な集約はそれぞれ 1% 前後。
3. **状態の型の優先順位は、結合（ビルドと探索）と集約（結合と融合したもの）が最優先**。ランタイムフィルタは 113 クエリ（時間の 65%）で使われており、圧縮列の層に早い段階で入れる必要がある。
4. **式**: SUM（時間の 76% のクエリに出る）、COUNT、BETWEEN、IN リスト、AVG、CASE、CAST、COALESCE が上位。LIKE、SUBSTRING、EXTRACT、ROUND が次点。[50 §6](50-pipeline-layer.md) で IR に直接書く予定の範囲で、ほぼ覆える。

## 1. 方法

- 対象: lakeserve レポート（[`benchmark/comparison/reports/lakeserve/`](../../benchmark/comparison/reports/lakeserve/README.md)）の 12 スイートのうち、規模を変えられる 8 スイート（TPC-H 22、TPC-DS 99、ClickBench 43、JOB 5、STATS-CEB 5、H2O 6、LDBC-SNB 5、BigBench 5 の計 190 クエリ）。Cloud/BI 4 スイートは SF100 でもクエリ 1 本が数 ms で、優先順位に影響しないので外した。
- プランの取得: 各クエリの先頭に `EXPLAIN ANALYZE` を付け、`tinylamb_tpcds_compare DB --serve` で 8 スレッドで実行した。小さい規模のデータを使った（TPC-H SF1、TPC-DS SF1、ClickBench 500 万行、Analytics 5 は `analytics_bench.py` のジェネレータで SF10）。データは TLCS に圧縮済み（[30](30-scheme-census.md) と同じ手順）。
- 時間の重み: 小さい規模ではプランの構造だけを取り、時間はレポートに保存されている **SF100・32 スレッドのクエリごとの実測時間**（`per_query_sf100_32t.json`、tinylamb と DuckDB の両方）を使った。合計 74,086 ms（レポートの表の合計と一致）。「DuckDB との差」は、クエリごとの `max(0, tinylamb − DuckDB)` の合計 27,946 ms。
- 道具: `exp/pax-scheme-census` ブランチの `git show 9304dc56:scripts/explain_inventory_run.sh`、`git show 9304dc56:scripts/explain_inventory_report.py`、`git show 9304dc56:scripts/analytics_to_dataset.py`。

### 1.1 読み方の注意

- **EXPLAIN のプラン一覧は推定であり、実際の経路とずれる。** 例: プランの `NestedLoopJoin` は 33 クエリに出るが、実行時に入れ子ループ結合が動いたのは 2 クエリだけ。窓関数はプランに 3 クエリしか出ないが、実行時には 23 クエリで動いた。結合・集約・窓関数の有無は、実行時のカウンタ（`RelationalExecutor(...)` の行）を正とした。
- **時間のタイマーは入れ子・重複がある。** 融合したスキャン経路では `scan_ms` と `filter_ms` に同じ値が入り、`join_ms` は `build_input_ms` の内側にある。§3 の配分では重複を補正したが、粗い推定である。
- thunder の perf はカーネルの設定（`perf_event_paranoid=4`）で一般ユーザーには使えなかったので、関数単位の内訳は取れていない（§6）。

## 2. 経路（どこで実行されているか）

| スイート | Relational（RelationalExecutor） | Cascades の演算子の木 |
|---|---:|---:|
| TPC-H | 22 | 0 |
| TPC-DS | 98 | 1（Q76: `TopN`） |
| ClickBench | 38 | 5（Q20: `Projection`、Q24〜Q27: `ColumnarTlcsTopN`） |
| JOB / STATS-CEB / H2O / LDBC-SNB / BigBench | 5 / 5 / 6 / 5 / 5 | 0 |
| **計** | **184（SF100 時間の 99.8%）** | **6（0.2%）** |

`Relational` の経路では、パイプラインは `Stage 0 (Output): RelationalPlan(memo-selected) -> Output` の 1 段だけで、`legacy_source` として全体を実行している。OOC 対応のシンク（`ooc_group_agg_sink` など）はこの経路では使われない（RelationalExecutor の中間 `Relation` が独自にスピルする）。

## 3. 時間の配分（SF100 の時間を、小さい規模のタイマーの比率で配分）

| 区分 | 全体 | TPC-H | TPC-DS | ClickBench | Analytics 5 | DuckDB との差 |
|---|---:|---:|---:|---:|---:|---:|
| スキャン＋絞り込み | 28.1% | 32.7% | 21.4% | 57.3% | 24.1% | 29.3% |
| 結合（`join_ms`） | 20.5% | 15.2% | 28.9% | 0.0% | 0.3% | 16.1% |
| build_input のうち結合・スキャン以外 | 30.1% | 20.4% | 36.9% | 0.0% | 56.6% | 30.8% |
| どのタイマーにも入らない時間 | 15.7% | 29.8% | 6.7% | 38.2% | 0.2% | 19.8% |
| 射影 | 2.2% | 0.2% | 3.9% | 0.0% | 0.0% | 1.6% |
| 集約（`aggregate_ms`） | 1.2% | 0.4% | 0.5% | 3.5% | 6.8% | 0.4% |
| ソート・TopN | 1.1% | 0.4% | 0.5% | 0.0% | 12.0% | 0.6% |
| 遅延実体化 | 0.8% | 1.0% | 0.9% | 0.0% | 0.0% | 1.1% |
| 窓関数 | 0.1% | 0.0% | 0.2% | 0.0% | 0.0% | 0.2% |
| Cascades の木 | 0.2% | — | 0.1% | 1.0% | — | 0.1% |

- 「build_input のうち結合・スキャン以外」の大半は、結合と集約を融合した経路（`grouped_join_fusions` が 107 クエリ・時間の 63% で動いている）と、結合結果の実体化だと推定する。集約の明示的なタイマーが 1.2% と小さいのは、集約がこの融合経路の中で行われ、そちらに計上されているため。
- 「どのタイマーにも入らない時間」は TPC-H（30%）と ClickBench（38%）で大きい。ClickBench は typed stream aggregate の経路（スキャンと集約を一体で行う）の時間の一部が、どこにも計上されていない可能性がある。

### 3.1 perf による分解（2026-12-10、evo-x2）

タイマーで分解できなかった時間（上の表の 46%）を、perf で関数ごとに分けた。

- 条件: evo-x2、`bin/v7/tinylamb_tpcds_compare`（12-10 の v7 ビルド）、SF100（TLCS v5）、30 スレッド、メモリ上限 18GiB。1 回目でキャッシュを温め、2 回目だけを `perf record -F 299 -p` で記録した。
- 時間: TPC-H は 1 回目 44 秒・記録した回 43 秒（22 問。Q10 は記録した回で空のエラーで失敗）。TPC-DS は 1 回目 137 秒・記録した回 130 秒（99 問）。
- 注意: 計測中、同じ evo-x2 で別のエージェントが ClickBench の fixture を作り直していた。カーネルの割合はその影響を受けている可能性がある。`kptr_restrict` のため、カーネルの関数名は解決できていない。
- 分類は 調査時の補助スクリプト `perf_classify.py`（現行ツリー外）（関数名の正規表現。`exp/pax-scheme-census` ブランチ）。生データは `census-run/perf/`。

| 区分 | TPC-H | TPC-DS |
|---|---:|---:|
| 展開（PAX・TLCS のデコード） | 27.3% | 26.3% |
| カーネル（ページフォールト、mmap、スケジューリング） | 23.6% | 27.6% |
| コピー・実体化（`vector::_M_range_insert`、memmove など） | 13.8% | 7.8% |
| 結合と集約の融合経路 | 9.3% | 10.5% |
| クエリの形ごとの手書きの経路 | 7.7% | 2.5% |
| 述語・ランタイムフィルタ | 2.5% | 1.7% |
| 式の評価 | 0.6% | 2.7% |
| ハッシュ結合（ビルド・探索） | 1.4% | 0.8% |
| アロケータ | 0.5% | 1.1% |
| JIT で生成したコード | 0.7% | 0.6% |
| その他・未分類 | 12.6% | 18.5% |

上位の関数:

- TPC-H: `DecodeInt64RegionFast` 10.9%、`vector::_M_range_insert` 4.3%、`TryExecuteMarketShareYearRoutes`（Q8 専用）約 4.5%、`ExecutePartitionedFixedKeys` 3.6%、memmove 3.2%、`TryFusedGroupedJoin` 3.1%、`FusedGroupProbe::Run` 2.5%。
- TPC-DS: `DecodeInt64RegionFast` 7.4%、`FusedGroupProbe::Run` 7.1%（2 つの複製の合計）、`DecodeInnerI64All` 2.3%、`UnpackBitAt` 2.2%、`FilterDenseBitsetSlice` 2.1%、`RowMatchesColPtrs` 1.9%、`DecodeCompactNulls` 1.7%、memset 1.5%。

読み取れること:

- **どちらのベンチでも、時間の 4 分の 1 以上が「圧縮を全部展開する」処理に使われている。** これに「展開したものをコピーする」処理（8〜14%）を足すと、35〜40% になる。圧縮のまま絞り込み・集約して、生き残った行だけを展開する（[40](40-high-spec-v0.1.md) と [70 §3.2](70-pipeline-ir-v0.1.md) の `filter.*` と `gather`）ことが、IR で最初に狙う場所として正しい。
- JIT で生成したコードは 1% 未満で、今の時間はほぼ全部が手書きの C++ の経路にある。
- カーネルの 24〜28% は、IR の対象外。ページフォールトなら、mmap した TLCS を初めて触る時のコストと、作業用の領域を 0 で埋める時のコストの可能性がある（memset も 1.5% ある）。関数名を解決するには `kernel.kptr_restrict=0` が要る。

## 4. 機能ごとの出現（実行時のカウンタで判定）

| 機能 | クエリ数 | SF100 時間の割合 | DuckDB との差の割合 |
|---|---:|---:|---:|
| 結合と集約の融合（`grouped_join_fusions > 0`） | 107 | 63.1% | 56.4% |
| ランタイムフィルタ（`RuntimeFilter` 行あり） | 113 | 64.8% | 59.0% |
| ハッシュ結合（`hash_joins > 0`） | 94 | 56.2% | 53.0% |
| TopN の仕上げ（`topn_finish_uses > 0`） | 83 | 53.5% | 52.2% |
| PAX の圧縮 JIT（`PaxJit` 行あり） | 38 | 38.0% | 42.1% |
| 窓関数（`window_input_rows > 0`） | 23 | 7.9% | 6.0% |
| 遅延実体化（`deferred_materialize_ms > 0`） | 8 | 4.7% | 7.4% |
| 相関副問い合わせ（索引・キャッシュ） | 4 | 0.8% | 0.8% |
| 入れ子ループ結合（実際に動いたもの） | 2 | 1.1% | 0.4% |

プラン（推定）の手順ごとの出現は次のとおり（参考。§1.1 のとおり実際とずれる）: SeqScan 329、Filter 211、HashJoin 190、Project 184、TopN 125、Sort 121、Limit 117、Aggregate 90、HashAggregate / PartialAggregate / FinalAggregate 各 77、SubqueryScan 73、CteInline 61、NestedLoopJoin 57、StreamAggregate 30、CteOrMissingScan 30、ComputeScalar 27、MergeAppend 14、TwoPhaseDistinctAggregate 12、SemiHashJoin 10、Append 5、AntiHashJoin 4、CteMaterialize / CteScan 各 4、InitPlan 3、Window 3、SortDistinct・HybridHashJoin・NullAwareAntiHashJoin 各 1。

### 4.1 状態の型（[50 §3](50-pipeline-layer.md)）への対応と優先順位

| 優先 | 状態の型 | 根拠 |
|---|---|---|
| 1 | `JoinBuild` / `JoinProbe` | ハッシュ結合が 94 クエリ・時間の 56%。結合の時間（21%）と、融合経路を含む build_input の残り（30%）の中心 |
| 1 | `AggTable`（結合と融合したもの） | 融合経路が 107 クエリ・時間の 63%。単独の集約の時間は小さいので、**結合と一体で設計する** |
| 2 | ランタイムフィルタ（状態ではなく、スキャン側の述語） | 113 クエリ・時間の 65%。圧縮列の層の述語として早めに入れる（[50 §7](50-pipeline-layer.md)） |
| 3 | `TopN` / `SortBuffer` | 出現は多い（TopN の仕上げは 83 クエリ）が時間は 1% 前後。Proxy のままでよい |
| 3 | `Buffer`（CTE）、`DistinctSet` | CTE の実体化は 4 クエリ、DISTINCT 集約は 12 クエリで、時間は小さい |
| 4 | `WindowPartition` | 23 クエリで動くが時間は 0.1% |

## 5. 式で使われる関数（SQL の字面から集計）

| 関数・構文 | クエリ数 | 時間の割合 | IR での扱い（[50 §6](50-pipeline-layer.md)） |
|---|---:|---:|---|
| SUM | 108 | 75.8% | 直接（DOUBLE は正確な和、[40 §6.2](40-high-spec-v0.1.md)） |
| COUNT | 86 | 37.8% | 直接 |
| BETWEEN | 58 | 32.8% | 直接（`Range` 述語） |
| IN（リスト） | 46 | 25.1% | 直接（`In` 述語） |
| AVG | 44 | 18.2% | 直接 |
| UNION | 20 | 19.6% | 状態の層（Append） |
| COALESCE | 13 | 16.5% | 直接 |
| CASE | 34 | 14.9% | 直接 |
| DISTINCT | 24 | 12.5% | 状態の層（DistinctSet） |
| CAST | 29 | 11.6% | 直接 |
| LIKE | 15 | 10.3% | 当初は Proxy。前方一致・定数部分一致は直接（Str の規則、[40 §5.2](40-high-spec-v0.1.md)） |
| EXTRACT | 4 | 8.9% | 直接（日付の基本演算） |
| ROUND | 3 | 8.5% | 直接 |
| ROLLUP | 9 | 8.1% | 状態の層 |
| SUBSTRING | 9 | 7.3% | 当初は Proxy。計測で上位なら直接 |
| MAX / MIN | 5 / 6 | 6.9% / 2.5% | 直接 |
| OVER（窓関数）、RANK | 15 / 8 | 5.8% / 4.7% | 状態の層（WindowPartition） |
| EXISTS | 6 | 1.7% | 副問い合わせ |
| ABS、CONCAT、BYTE_LENGTH、STDDEV_SAMP、UPPER、DATEADD、REGEXP_REPLACE、TIMESTAMP_TRUNC | 各 1〜5 | 各 1% 前後以下 | Proxy |

## 6. DuckDB との差が大きいクエリ

| クエリ | tinylamb (ms) | DuckDB (ms) | プラン（推定）の主な手順 |
|---|---:|---:|---|
| TPC-H Q10 | 2,966 | 513 | 結合（推定は入れ子ループ）、TopN |
| TPC-DS Q78 | 5,914 | 4,110 | CTE、結合、集約 |
| TPC-H Q7 | 2,226 | 463 | 結合、集約（Stream） |
| TPC-H Q13 | 3,051 | 1,588 | 外部結合、集約（Hash） |
| TPC-DS Q75 | 2,058 | 719 | CTE、UNION、集約 |
| TPC-H Q3 | 1,691 | 542 | 結合、集約、TopN |
| TPC-H Q8 / Q9 | 1,381 / 2,331 | 348 / 1,605 | 多段の結合、集約 |

差の大きいクエリはどれも結合と集約が中心で、§4.1 の優先順位と一致する。ただし、結合の順序や物理的な選択（推定で入れ子ループになっているものなど）が原因の差は、IR だけでは解消しない。オプティマイザ側の課題として別に扱う。

## 7. IR の入口をどこに置くか（2026-12-07 決定: 案 1。[70](70-pipeline-ir-v0.1.md)）

§2 のとおり、今の実行は RelationalExecutor の内部経路に集中している。IR の入口には次の 2 案がある。

- **案 1: RelationalExecutor の内部経路を IR の入口にする。** スキャン → 絞り込み → 結合（と融合した集約）という今の経路を、そのまま 1 本のパイプラインとして IR で表し、コンパイルする。今の性能の作り込み（融合経路、ランタイムフィルタ、PAX の圧縮 JIT）を引き継げるので、速さを保ったまま移行しやすい。代わりに、IR の入口が「Cascades の物理プラン」ではなく「RelationalExecutor が選んだ経路」になる。
- **案 2: Cascades に、すべてのクエリで本物の物理演算子の木を出させ、そこから IR を作る。** 当初の構想どおりで構造はきれい。ただし、今の演算子の木の経路（PipelineLowering と OOC のシンク）は、ベンチでほとんど選ばれていない。なので、RelationalExecutor が持っている最適化（融合、ランタイムフィルタなど）を演算子の木の側に移すところから始める必要がある。

推奨は、**案 1 で始め、IR の側で「パイプラインの段」という単位を確立してから、Cascades に段を直接出させる形（案 2）へ寄せていく**こと。IR の型と状態の型は両案で共通なので、どちらから始めても無駄にならない。

## 8. 計測の不足と次の作業

- 2026-12-10: タイマーで分解できなかった時間は、perf で分けた（§3.1）。展開（26〜27%）とコピー（8〜14%）が最大で、IR の圧縮実行がそこを狙う。
- 残っていること:
  1. ClickBench と Analytics 5 の perf（evo-x2 の ClickBench の fixture の作り直しが終わってから）。
  2. カーネルの時間の中身（`kptr_restrict=0` が必要）。
  3. RelationalExecutor の経路ごとのタイマー（融合経路、結合結果の実体化、ランタイムフィルタの構築など）。[50 §2](50-pipeline-layer.md) の Proxy の計測と同じ仕組みで作れる。
- 規模の違い: プランの構造は小さい規模で取ったので、SF100 で経路が変わるクエリ（スピルの有無など）は反映されていない。
