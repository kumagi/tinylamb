# Cascades ルール到達性監査（2026-10-02）

監査対象は `RuleSet::Default()` と `DefaultImplementationRules()`、
`Optimizer::Optimize` / `SqlEngine` の生成形状、Memo の再探索、物理選択と統計です。
開始時の作業ツリーを基準に、論理 121 → 83、物理 57 → 46 登録へ整理しました。
物理側は未使用 12 本を削除し `sort_incremental` を追加しています。
削除した演算子の enum・DSL・専用テスト・旧ルール解説も除去しています。
既存の未コミット変更とは別に監査開始時のファイルを保存して比較しました。

2026-12-12 更新: 重複した論理ルールを 2 本削除し、さらに 3 組を統合しました。当時は論理 95、物理 46、式 70 登録でした。冒頭の削減数は 2026-10-02 当時の記録です。

2026-12-21 更新: write-only だった論理ルール `semi_reduction_pushdown_semi_join` / `semi_reduction_pushdown_anti_join` と物理ルール `zigzag_join`（および `SortAggregatePlan`）を撤去し、`apply_decorrelate_to_join`・`mark_single_join` を一覧へ反映しました。当時は論理 94、物理 46 登録でした。

2026-12-21 更新（Wave C.0 Part 1）: `C.0-plan-impl`（`eaee47ad..169c849e`）で物理ルールを **46 → 44** へ整理しました（`sort_external_merge` を `sort` へ統合、`batch_nested_loop` を `nested_loop_join` へ統合、`batch_nested_loop_outer` を LEFT/RIGHT/FULL 対応の `outer_nested_loop` へ統合、`batch_nested_loop_{semi,anti}` を `{semi,anti}_nested_loop` へ改名、`outer_merge_join` を `outer_hash_join` から分離。ハッシュ結合の `Group::dynamic_filter_keys` 読取を `CanAcceptDynamicFilterProbe` へ置換し、`HashJoinMode` は単一候補出力へ一本化。一覧内の旧名 `relational_ir` も実コードの `derived_plan` へ同期済み）。あわせて `C.0-expr-rw`（`196b569c..107cc921`）で `ExpressionRuleSet::Default()` を **76 → 55 → 62** へ整理しました（`predicate_only=19`、`root_only=3`、`allows_param=8`、`DefaultValueContext()=43`、無型 `Any()` ルート 0、`RewriteContext{kValue, kPredicate}` 既定 `kValue`、`trust_not_null` 既定 `false`）。論理ルール（94 本、RBO/CBO 分離および `dynamic_filter_pushdown_join` / `Group::dynamic_filter_keys` 撤去を含む）は `C.0-plan-rbo` マージ後の Part 2 で更新します。

## 判定と修正

| 撤去した登録 | 理由と残す経路 |
|---|---|
| `inferred_inequality_pushdown` | `infer_join_predicates` が同じ等値結合キーを一度調べ、等式・範囲・IN・IS NOT NULL・LIKE の条件を両方向に推論する。 |
| `push_extended_selection_over_join` | `split_selection_over_join` が一意に解決できる未修飾列と安全性を確認した拡張述語も処理する。 |
| `intersect_to_semijoin` / `except_to_antijoin` | `setop_to_existence_join` が演算別に SemiJoin / AntiJoin を生成し、DISTINCT を残す。ALL 付きは対象外。 |
| `push_selection_through_join` | `split_selection_over_join` が同じ安全条件で左右両方のスキャンに単一リレーションの述語を押し込む。 |
| `eliminate_double_sort` | `sort_merge_of_compatible_orders` がキー式、方向、NULL 順序の一致を確認し、内外どちらが接頭辞でも長い順序を残す。 |
| `aggregate_join_transpose` | 同型の eager 変換（`eager_aggregation_over_join`）とともに撤去。通常の JOIN 後の集約は維持。 |
| `aggregate_projection_merge` | 射影の別名や計算式を代入せず射影を除去していた。入力列削減は出力射影を保持する push_projection_through_aggregation。 |
| `apply_to_join` | 二子 Apply 専用だが SQL は一子 Apply + relational_statement を生成する。SQL の実際の decorrelation と unary Apply の経路を維持し、架空の二子変換を撤去。 |
| `count_star_without_group_rewrite` | 定数表という名前で実表を再走査し COUNT を計算していた。通常の aggregation と index-only scan で扱う。 |
| `decorrelate_aggregate_apply` | 二子 Apply 専用だが SQL は一子 Apply + relational_statement を生成する。SQL の実際の decorrelation と unary Apply の経路を維持し、架空の二子変換を撤去。 |
| `eager_aggregation_over_join` | 同型の `aggregate_join_transpose` とともに撤去。通常の JOIN 後の集約は維持。 |
| `filter_pull_up_for_extreme_selectivity` | 選択性を読まず、意味の異なるサイトが同じ派生タグを共有する。 |
| `greedy_join_order_fallback` | Memo 初期構築の GreedyConnectedSplit と重複。初期分割に絞り込み後の行数を接続する。 |
| `grouping_sets_expansion` | grouping_sets は単一 GROUP BY のキー列ベクトル。二列の GROUP BY を二つの grouping set と誤解する変換を撤去。SQL の GROUPING SETS 展開は継続。 |
| `hoist_correlated_selection_to_apply` | 二子 Apply 専用だが SQL は一子 Apply + relational_statement を生成する。SQL の実際の decorrelation と unary Apply の経路を維持し、架空の二子変換を撤去。 |
| `intersect_except_cost_based_lowering` | intersect_to_semijoin / except_to_antijoin に統合。NULL-safe 行同値と DISTINCT を維持。 |
| `mark_join_to_filter` | 製品経路に MarkJoin の生成元がなく、物理実装も marker を出さない。通常の半結合・反結合の経路は維持。 |
| `merge_adjacent_filters` | merge_selections に統合。述語の結合だけでなく内側 Selection を取り除く。 |
| `merge_adjacent_projections` | merge_projections に統合し output_schema を保持する。 |
| `one_row_cross_join_elimination` | タグ名から行数を推測し、最大一行と必ず一行を混同する。証明可能な dummy の除去は join_identity_dummy。 |
| `order_by_redundant_column_removal` | 短縮したキーの順序証明が元の ORDER BY へ伝わらず、SQL 層が全体ソートを追加する。sort_incremental による実行可能な prefix 利用へ置換。 |
| `push_aggregation_through_union_all` | aggregate_union_transpose と重複。最終集約の引数を部分集約の出力名に束縛し直さない旧変換を撤去。 |
| `push_apply_through_join` | 二子 Apply 専用だが SQL は一子 Apply + relational_statement を生成する。SQL の実際の decorrelation と unary Apply の経路を維持し、架空の二子変換を撤去。 |
| `push_limit_through_union_all` | union_all_push_limit に統合。OFFSET と加算オーバーフローの安全条件を一箇所にする。 |
| `push_projection_below_join_width_control` | push_projection_through_join に統合。出力射影を失う旧変換を撤去。 |
| `push_selection_through_apply` | 二子 Apply 専用だが SQL は一子 Apply + relational_statement を生成する。SQL の実際の decorrelation と unary Apply の経路を維持し、架空の二子変換を撤去。 |
| `rank_row_number_to_topn` | 実際の window payload と guard が矛盾して不発火。人工形状では順位列を失い window 関数を sort key にしてしまう。 |
| `scan_zone_map_filter_integration` | 参照されない派生 Group を作るだけ。zone map の実際の適用は scan/Selection 実行器が行う。 |
| `star_join_reorder` | join_enumeration と重複し、非接続の dimension 同士を直積にする候補を追加する。 |
| `union_distinct_hash_sort_choice` | union_to_union_all_plus_distinct と同じ変換。物理 distinct/sort_distinct で方式を比較する。 |
| `window_after_filter_partition_pushdown` | push_selection_through_window に統合。実際の window call の PARTITION BY を使う。 |
| `window_frame_sort_sharing` | merge_adjacent_windows と重複する上、内側 window の出力を消す。出力を両方保持する正規ルールへ統合。 |
| `broadcast_noop` | 生成元なし。実際の分散処理をせず子をそのまま返す登録を撤去。 |
| `constant_table` | values と重複する空の器。COUNT の偽定数化と合わせて撤去。 |
| `eager_spool` | 生成元なし。三登録とも同じ MaterializePlan を返すだけ。SQL の CTE materialization は既存の共有セル経路で実行する。 |
| `exchange_noop` | 生成元なし。実際の分散処理をせず子をそのまま返す登録を撤去。 |
| `gather_noop` | 生成元なし。実際の分散処理をせず子をそのまま返す登録を撤去。 |
| `generate_series` | SQL で生成されない論理演算子向けの登録。独立した実行器や直接 Plan API は必要な呼び出し元を持つものを維持。 |
| `lazy_spool` | 生成元なし。三登録とも同じ MaterializePlan を返すだけ。SQL の CTE materialization は既存の共有セル経路で実行する。 |
| `mark_hash_join` | 生成元なし。marker_column を実装せず SEMI に代用していた。 |
| `materialize` | 生成元なし。三登録とも同じ MaterializePlan を返すだけ。SQL の CTE materialization は既存の共有セル経路で実行する。 |
| `max1_row` | SQL の scalar subquery は別経路。人工 Memo の生成器だけが使う演算子・DSL・物理登録を撤去。 |
| `redistribute_noop` | 生成元なし。実際の分散処理をせず子をそのまま返す登録を撤去。 |
| `single_hash_join` | 生成元なし。Single の複数行エラー契約を実装せず LEFT OUTER に代用していた。 |
| `having_to_filter_rewrite` | SQL は HAVING を opaque grouped finish で処理し、Aggregation.predicate の生成元がない。人工 Memo 専用の登録を撤去。 |
| `semi_reduction_pushdown_semi_join` / `semi_reduction_pushdown_anti_join` | `Group::semi_reduction_probe_keys` が write-only で参照元がなかったため撤去。半結合リダクションは `semi_hash_join` / `anti_hash_join`（`plan/implementation_rules.cpp`）が `SemiReductionIsProfitable` で直接判定する。 |
| `zigzag_join` | `ZigZagJoin` / `ZigZagJoinPlan` を撤去（決定 A8）。`merge_join`・`band_join`・`hash_join`・`index_join`・`nested_loop_join` の正規経路で処理する。 |
| `sort_external_merge` | `sort` へ統合（`C.0-plan-impl`）。単一ルールが `PrepareSortShape` / `MakeSortPlan` で `BufferedSortPlan` と `ExternalMergeSortPlan` の一方だけを出力する。 |
| `batch_nested_loop` | `nested_loop_join` へ統合（`C.0-plan-impl`）。非自明述語は BNL、述語なし/`TRUE` は通常の直積を出力する。 |
| `batch_nested_loop_outer` | `outer_nested_loop` へ統合（`C.0-plan-impl`）。`outer_nested_loop` が LEFT/RIGHT/FULL（および非内部等値＋副問合せ述語）をまとめて扱う。 |
| `batch_nested_loop_semi` / `batch_nested_loop_anti` | `semi_nested_loop` / `anti_nested_loop` へ改名（`C.0-plan-impl`、実体は維持）。 |
| `any_value_elimination` | ANY_VALUE を持つ GROUP BY は relational 経路で、対象 payload が生成されない。実際の ANY_VALUE 評価は維持。 |
| `count_distinct_expansion` | scalar COUNT DISTINCT の既存 accumulator に対して、同じ入力を重複除去する pass と再集約を追加するだけ。索引 skip scan 等へ接続せず、正規コストで勝てない変換を撤去。 |
| `fk_join_elimination` | SQL の Join は target_list を持たず発火しない。人工形状での変換も FK の除去ではなく SEMI 化で、unused join と重複。 |
| `foreign_key_outer_join_elimination` | SQL が設定しない Scan.output_schema 上の FK を要求し、NOT NULL/FK の証明も同時に必要。SQL の outer-join slice の既存除去を維持し、この架空の証明経路を撤去。 |
| `unused_join_elimination` | 空の Scan.output_schema にある UNIQUE を要求し SQL で不発火。人工形状では Projection を消し、target_list を無視する semi 実装へ渡すため出力契約も壊す。 |
| `check_constraint_predicate_intake` | 同じ未設定 schema を前提とし、CHECK 文字列の部分一致を論理的証明と誤認する。OR を含む CHECK 等で不健全。SQL の制約検査は維持。 |
| `semijoin_to_inner_plus_distinct` | 射影を兼ねる SemiJoin の target_list を前提とするが、通常 SQL の半結合は射影を別ノードに持つ。撤去した unused join 由来以外は人工形状だけ。 |
| `unique_group_key_aggregate_elimination` | 未設定の Scan.output_schema の UNIQUE を要求し SQL から不発火。現行の keys + aggregate 出力契約で必要なキーも落とす。名前上の一意集約除去を撤去し、通常の集約を維持。 |
| `group_by_functional_dependency_reduction` | target_list にないキーを落とすが、現行 AggregationPlan は全 grouping key を暗黙に出力する。親の Projection が必要とするキーまで消え、実行可能な同一 Group の代替にならない。出力復元のない変換を撤去。 |
| `projection_constant_propagation` | merge_projections が同じ置換を行い、内側射影も除去する。二段のまま定数だけ置換する旧登録は同額または余分な一走査で勝てない。定数伝搬の回帰を merge_projections 単独で検証する。 |

## 周辺の式書き換えと旧解説

`ExpressionRuleSet` の常時 no-op `nondeterministic_barrier`、
`safe_divide_rewrite`、`function_volatility_classification` を撤去しました。
volatile 関数の定数畳み込み禁止とゼロ除算の扱いは実際の評価・fold の guard に残します。
同内容で二度登録されていた `abs_of_abs` も一つにしました。
2026-11-19 の再照合で式ルールは 70 登録でした（Cascades 論理・物理の本数とは別）。
2026-12-21 の Wave C.0（`C.0-expr-rw`）では、包含済みの 5 本（`collapse_nested_identical_cast`、`datetime_and_string_fold_extent`、`empty_in_list`、`json_path_constant_fold`、`json_family_constant_fold`）を削除し、7 組（16 本減）を統合（`76 → 55`）、さらに `is_{null,not_null}_of_null_check` を `null_check_simplify` へ置換し、健全な `predicate_only` SARGable / NULL・自己比較ルール 8 本を追加して **62 本**（`predicate_only=19`、`root_only=3`、`allows_param=8`、`DefaultValueContext()=43`）としました。
既に登録が存在しない `eliminate_identity_projection` /
`projection_cse_and_pruning` の旧章も削除。恒等射影の除去はスキーマを比較する
物理 helper `RemoveIdentityProjection` が担当します。

## 探索と実行可能性

- 単一表の通常 SELECT も Memo を通します。従来の包括的な迂回経路は撤去し、
  正確な索引端点取得だけを `OptimizeMinMaxIndex` として残しました。
- NOT NULL の証明は未設定の Scan.output_schema ではなく、catalog から導出する LogicalProperties を読みます。
- 子を先に探索し、子の候補・scan filter が変われば既処理の親を再評価します。
  これで子に現れた Projection/Selection 等を待つ多段パターンが発火できます。
  検索予算・式数上限・worklist 上限は維持します。
- `push_selection_into_scan` は Selection の結果 Group に filtered scan を追加します。
  共有入力の filter を破壊的に狭めません。
- UNION の枝ごとの filter/projection/limit は元の child ID をタグに含めます。
  同じ関係集合を持つ別枝が同じ Group に混ざる問題を防ぎます。
- 空集合の子はスキーマ参照だけなので実行コストに加算しません。同額でも空集合を優先します。
- 順序を要求した子の選択スコアと実際の plan cost を分けます。
  まだ生成していない sort の罰則を親へ累積して二重加算しません。
- 集約と sort は通常の子に加え、キー順を要求する子も比較します。
  stream aggregation / blocked nested loop / sort distinct は従来方式との同額固定を解消します。
- COUNT(column) の引数評価・NULL 検査を全集約方式のコストに含め、NOT NULL による COUNT(*) 化が常に同点負けする問題を修正しました。SQL EXPLAIN の選択結果も検証します。
- SELECT DISTINCT の可視射影を Memo に接続し、hash / sort / index skip の方式を比較します。
  pk_unique_distinct_elimination は実際の子 Projection の入力キーで証明し、別名も保持します。
  scan のコピーは filter を伴います。skip_scan_distinct は射影後の列 0 の統計を使い、
  DISTINCT の子にも無制約 index-only scan を候補として渡します。
- grouped executor の EXPLAIN に実際の入力行数と出力 group 数を表示します。
- 既定の grouped SQL は手書きの relational 経路（`OptimizeRelational`）を優先します。
  `TINYLAMB_GROUPED_ROUTE=cascades` 指定時（または relational 経路が不成立の場合）に
  Cascades 経路へ入り、単一表・列キー・直接 COUNT/SUM/AVG/MIN/MAX の単純 GROUP BY は
  `Optimizer::OptimizeGrouping` により走査と集約を同じ Memo で計画します
  （別名と SELECT 順は最終 Projection で復元、group key を SELECT しない場合も全キーで
  重複除去してから出力射影）。aggregate modifier、HAVING、ORDER/LIMIT、複雑な式などは
  既存の grouped finish を使います。また OOC 制約（メモリ上限縮小・always-spill・
  `TINYLAMB_GROUPED_ROUTE=cascades`）下では `TryLowerGroupedStatementToPipeline` を試行します。
- 通常の二子 join、window、scalar aggregate と、それらの派生形状は
  引き続き Memo 上で扱います（SQL の set operation はまず `MergeCompatibleUnionBranches` で
  同表 UNION 枝の 1 スキャン統合を試行し、残る set operation のうち `WithQueries()` が空・
  `sources_setop_safe`・value table なし・非位置マッチ/厳密整数 grouping-sets なしの条件を
  満たす場合のみ `SqlEngine::ExecuteSetOperation` が各 operand を個別に計画し
  `SetOperationExecutor` で fold します。`WITH` 付きや `UNION BY NAME` / `CORRESPONDING` 等は
  relational 経路 `emit_relational()` へ進みます）。
  高度な SQL 全体を無条件に Memo へ取り込む変更ではありません。
- MergeJoin と BatchNestedLoopJoin の EXPLAIN に両入力を表示します。
  新たに選ばれた方式の下にある filter / Values / access path を確認できます。
- Selection の batch zone-map pruning は UINT64 を signed bounds で落とさないようにしました。
  ルールを有効化して二段 Selection が現れたことで検出した実結果の回帰です。

## 統計の接続

`ColumnStats::EstimateJoinMatches` は既存の ANALYZE が収集する MCV 頻度、
non-null/NULL 件数、NDV、typed histogram の範囲を読んで結合行数を推定します。
共通の頻出値を積算し、残りの質量を残余 NDV へ分配します。範囲が交わらなければ
非 NULL の一致は 0。NULL-safe equality の場合だけ NULL 件数の積を加えます。
複数キーの補正は `EstimateEquijoinSelectivity` の指数バックオフを使います。

`ProductPlan::BuildLeft` は構築側が固定されていない場合に行数と列数で両辺を比較します。
統計が未収集の走査には列ストアの行数、ページ一覧、単一ページかどうかの順で
概算を求めます。`LayoutGeneration` は表ごとの初期値を含むため行数には使いません。
未収集の入力を持つ等結合には両辺の概算の大きい方を引き継ぎます。この値は親の
構築側選択にだけ使い、LambIR の推定行数や空集合の根拠には使いません。
両辺の行数が正で一致件数が 0 と推定された場合、その 0 を維持します。
未収集の走査同士で射影後の推定サイズが等しければ、構築を先に終えられるよう
元の表の列が少ない側を優先し、元の列数も同じなら右を使います。

`TableStatistics::EstimateDistinctRows` は GROUP BY / DISTINCT / incremental sort の
共通推定です。NULL を一つの distinct 値として数え、重複キーを除き、NDV の降順に
指数 1, 1/2, 1/4, … で合成して入力行数で上限を設定します。
キーを増やすと行数が減る旧式を撤去しました。これは多列の実測相関ではなく近似です。

`ColumnStats::ClusteringStrength` は既存の隣接昇順率から方向に依存しない
局所性 `abs(2 * Correlation - 1)` を計算します。昇順・降順どちらの連続走査も
範囲 I/O には有利です。一方、実際の昇順保証には従来の Correlation を使い、
このスコアを順序の証明に流用しません。

大きな結合（16 表超）の初期分割は、各基底表の WHERE 適用後行数を使います。
残りの接続性を保てる候補のうち大きい表を後ろに置きます。

今回必要な分布情報は既存の収集・永続化済み統計で足りるため、統計ファイル形式は
変更しません。未使用だった別系統の Histogram/Pattern/StarJoin/Calibration API は撤去。
実測の多列 NDV・多列相関、実行時フィードバックによる再最適化は未実装であり、
単なる helper の存在を実装済みと数えません。

## ファザーの再現性

`rule_fuzzer` は実際の登録数と base seed を起動時に表示し、
`--seed=<unsigned integer>` で乱数系列を再指定できます。
`--trace-cases` は worker・iteration・oracle pass を各実行前に記録します。
シードだけではスレッドの実行順までは固定しません。

## 検証の入口

- `cascades_test`: 親の再訪、共有 filter、枝の同一性、統計付き大規模 join seed、各論理変換。
- `optimizer_test` / `cascades_rules_coverage_test`: SQL からの到達、選択された実行方式と結果。
- `aggregate_shape_test` / `sort_shape_test`: child ordering を含む方式間のコスト比較。
- `table_statistics_test`: MCV skew、NULL-safe join、disjoint ranges、NDV の単調性。
- 全体 CTest、expression differential、SQL/セッション oracle、rule_fuzzer、include-lint。

## 検証結果と留保

- 全体 CTest: **3,766 件、失敗 0、意図的 skip 1**（442.90 秒）。
  最後の射影統合・式 no-op 撤去前の全体実行です。
- 最終ソースの関連 CTest: **746 件、失敗 0**（24.69 秒）。
  Cascades、optimizer、SQL 到達性、aggregate/sort shape、統計、
  expression differential、bytecode/JIT、rewrite/function-call を含みます。
- `check_layering.py`: 成功。65 個の既存 allowlist 辺のみ、追加なし
  (監査実行時点の記録。現行 `scripts/check_layering.py` の
  `DEFAULT_ALLOWLIST` は 114 辺)。
- 登録一覧はソースと順序まで照合し、撤去した論理 38 登録すべてに
  判定理由があることと、文字列登録がソースに残らないことを確認しました。
- OR の UNION ALL 化は non-throwing 証明が必要なため、典型 SQL では述語保持を
  検証します(`CascadesRulesCoverageTest.AggregateOverOrPreservesPredicateEvaluation`)。
  `aggregate_union_transpose` の到達自体は人工形状
  (`CascadesTest.AggregateUnionTranspose`)で検証します。
  `CountNonNullColumnRewritesToCountStar` は選択された COUNT(*) と、
  観測 NULL がゼロでも nullable 列は変換しないことを検証します。
- ASan/UBSan のシード付き実行: `--seed=2026100201 --threads=4 --duration=600`、
  **2,350 反復、失敗 0**。これは最後の no-op 撤去前の版です。

途中の監査版の無シード記録のファズで SIGSEGV が一回、別の ASan/UBSan 実行で
`std::vector::operator[]` の null reference が一回発生しました。後者は当時
stack trace を有効にしておらず、発生箇所・原因を特定できていません。
その後の GDB 実行（8,142 反復）と stack trace 付き ASan/UBSan 実行
（2,422 反復）、上記の固定シード実行では再現しませんでした。
これらの成功を根拠に「修正済み」「今回の変更とは無関係」とは断定しません。
今回追加した seed と case trace は、再発時の追跡に使います。

## 残した全登録

以下は現行ソースの登録を一件ずつ列挙したものです。論理登録は SQL の初期形状だけでなく
他ルールの生成する派生形状にも適用します。個別の guard と payload は登録本体が正です。
物理登録では、単なる候補の生成と最終選択は区別します。

### 論理

1. `join_enumeration`
2. `join_commutativity`
3. `join_associativity_left`
4. `join_associativity_right`
5. `join_to_cross_if_no_predicate`
6. `eliminate_false_selection`
7. `merge_selections`
8. `push_selection_into_scan`
9. `split_selection_over_join`
10. `push_filter_past_setop`
11. `push_filter_through_distinct`
12. `push_projection_through_union`
13. `push_projection_through_join`
14. `merge_projections`
15. `push_selection_through_projection`
16. `push_limit_through_projection`
17. `topn_push_through_projection`
18. `union_all_push_limit`
19. `push_selection_through_aggregation`
20. `infer_join_predicates`
21. `merge_limits`
22. `sort_merge_of_compatible_orders`
23. `eliminate_true_selection`
24. `setop_empty_simplification`
25. `setop_empty_identity`
26. `union_to_union_all_plus_distinct`
27. `union_all_merge`
28. `push_filter_through_left_join_left_side`
29. `join_on_false_to_empty`
30. `distinct_over_group_by`
31. `push_projection_through_aggregation`
32. `limit_push_through_sort`
33. `limit_prefix_unordered_window`
34. `limit_prefix_ordered_window`
35. `push_filter_through_sort`
36. `eliminate_sort_under_unordered_consumer`
37. `distinct_over_distinct`
38. `cross_to_inner_with_predicate`
39. `join_empty_simplification`
40. `setop_to_existence_join`
41. `distinct_and_group_by_interchange`
42. `self_join_elimination`
43. `unique_semi_to_inner`
44. `outer_to_anti_join`
45. `right_to_left_outer_join`
46. `full_outer_join_decomposition`
47. `outer_to_inner_join_on_null_rejecting_filter`
48. `outer_join_associativity`
49. `semi_join_inner_join_reorder`
50. `semi_join_commutativity`
51. `push_selection_through_window`
52. `infer_filter_from_equivalence_class`
53. `push_semi_join_through_inner_join`
54. `push_limit_through_left_join`
55. `window_halo_topn`
56. `push_topn_with_ties_through_left_join`
57. `merge_adjacent_windows`
58. `push_not_through_expression`
59. `no_op_window_elimination`
60. `dynamic_filter_pushdown_join`
61. `join_predicate_transitivity`
62. `redundant_join_predicate_elimination`
63. `unnest_filter_pushdown`
64. `constant_unnest_to_values`
65. `recursive_termination_predicate_pushdown`
66. `in_list_to_semi_join`
67. `functional_dependency_filter_reduction`
68. `filter_aggregate_pushdown`
69. `aggregate_union_transpose`
70. `pk_unique_distinct_elimination`
71. `not_null_is_not_null_elimination`
72. `join_identity_dummy`
73. `count_star_rewrite_on_not_null`
74. `topn_push_through_proven_one_to_one_join`
75. `limit_push_through_proven_one_to_one_join`
76. `or_to_union`
77. `distinct_eager_over_join`
78. `topn_push_through_union_all`
79. `split_window`
80. `values_fold_into_union`
81. `cast_pushdown_on_comparison`
82. `extract_year_sargable`
83. `comparison_self_predicates`
84. `push_extended_selection_through_aggregation`
85. `distinct_idempotent_aggregate_elimination`
86. `inner_join_to_semijoin_idempotent_aggs`
87. `having_extremum_bound_pushdown`
88. `outer_to_inner_join_on_null_rejecting_having`
89. `eager_aggregation_over_join`
90. `disjoint_union_group_by_bypass`
91. `outer_to_anti_join_through_inner_join`
92. `self_join_agg_to_window`
93. `eager_distinct_fact_keys_before_join`
94. `apply_decorrelate_to_join`

### 物理（44 本）

1. `dummy_scan`
2. `values`
3. `derived_plan`
4. `unnest`
5. `apply`
6. `recursive_cte`
7. `index_scan`
8. `full_scan`
9. `selection`
10. `sample`
11. `projection`
12. `aggregation`
13. `sort_incremental`
14. `sort`
15. `window`
16. `topn`
17. `empty`
18. `distinct`
19. `sort_distinct`
20. `skip_scan_distinct`
21. `union`
22. `union_all`
23. `intersect`
24. `intersect_all`
25. `except`
26. `except_all`
27. `limit`
28. `mark_single_join`
29. `hash_join`
30. `merge_join`
31. `band_join`
32. `outer_hash_join`
33. `outer_merge_join`
34. `cross_join`
35. `semi_hash_join`
36. `anti_hash_join`
37. `semi_merge_join`
38. `anti_merge_join`
39. `index_join`
40. `late_materialization_join`
41. `nested_loop_join`
42. `outer_nested_loop`
43. `semi_nested_loop`
44. `anti_nested_loop`

### 式書き換え（`ExpressionRuleSet::Default()`、62 本）

1. `fold_binary`
2. `fold_unary`
3. `fold_in`
4. `fold_function`
5. `simplify_in_list`
6. `canonicalize_comparison` (`allows_param`)
7. `boolean_identity` (`predicate_only`, `allows_param`)
8. `double_negation` (`predicate_only`, `allows_param`)
9. `de_morgan` (`predicate_only`, `allows_param`)
10. `simplify_case`
11. `not_comparison` (`allows_param`)
12. `not_predicate_fold` (`allows_param`)
13. `xor_boolean_identity` (`predicate_only`)
14. `and_idempotent` (`predicate_only`, `allows_param`)
15. `or_idempotent` (`predicate_only`, `allows_param`)
16. `boolean_absorption` (`predicate_only`)
17. `numeric_identity`
18. `canonicalize_add_negative_constant`
19. `canonicalize_subtract_negative_constant`
20. `multiply_by_negative_one`
21. `combine_repeated_addend`
22. `double_negation_arithmetic`
23. `double_bitwise_negation`
24. `reassociate_add_sub_constants`
25. `uniform_case_result`
26. `like_equality`
27. `not_like_equality`
28. `null_check_simplify`
29. `factor_or_common_and` (`predicate_only`)
30. `coalesce_and_nullif_simplification`
31. `contradiction_from_null_eq`
32. `greatest_least_fold`
33. `not_in_null_semantics`
34. `concat_flatten`
35. `array_flatten_optimization`
36. `xor_to_or_and_not` (`predicate_only`)
37. `numeric_widening_cast`
38. `or_of_ranges_to_in`
39. `prune_in_with_compare`
40. `interval_normalize`
41. `predicate_pushdown_case`
42. `inner_join_not_null_inference` (`root_only`, `predicate_only`)
43. `like_match_all_to_is_not_null` (`predicate_only`)
44. `is_distinct_from_simplify`
45. `regexp_prefix_extraction`
46. `starts_with_to_like_prefix`
47. `left_or_substr_prefix_to_like`
48. `extract_year_to_date_range`
49. `date_trunc_to_date_range`
50. `arith_inverse_sargable` (`predicate_only`)
51. `cast_inverse_sargable` (`predicate_only`)
52. `date_arith_and_extract_sargable` (`predicate_only`)
53. `string_case_and_prefix_simplify` (`predicate_only`)
54. `coalesce_sargable` (`predicate_only`)
55. `comparison_self_simplify` (`predicate_only`)
56. `like_and_regex_prefix_envelope` (`root_only`, `predicate_only`)
57. `deterministic_function_cse`
58. `abs_of_abs`
59. `canonicalize_boolean`
60. `distribute_or_over_and_budgeted`
61. `or_varchar_in_envelope` (`root_only`, `predicate_only`)
62. `pow_identities`
