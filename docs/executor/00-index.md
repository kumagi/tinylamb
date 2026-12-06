# データベース実行エンジン

SQL の問い合わせは、求める結果を宣言する。実行エンジンは物理実行計画を受け取り、処理順、データ構造、メモリ量、並列度を具体的な処理として実現する。以下の文書では、行と列バッチの受け渡しから、走査、変換、結合、整列、集合演算、集約、ウィンドウ、再帰、分散、更新までを説明する。

対象は現行コードに存在する物理演算子と計画境界のラッパーである。撤去済み・未接続の演算子は各章で明記し、網羅表から除外する。演算子の動作を支えるバッチ、メモリ管理、スピルの仕組みも扱う。

## 読む順序

1. [実行モデル](10-execution-model.md) — 要求駆動型（pull 型）の反復子、ベクトル化、パイプライン、物理特性、誤りの伝播
2. [データ表現と実行時資源](20-data-runtime.md) — 列バッチ、選択ベクトル、ゾーンマップ、式評価、メモリ、スピル、スケジューリング
3. [走査と行生成](30-scan-source.md) — 表・索引・ビットマップ・行位置・遠隔入力・定数入力
4. [単項変換と制御](40-unary-control.md) — 選択、射影、制限、行数検査、計測、UNNEST
5. [結合](50-join.md) — 入れ子ループ、索引、ハッシュ、マージ、相関、時系列・区間結合
6. [整列・重複除去・集合演算](60-sort-distinct-set.md) — `Sort`、Top-N、`Distinct`、集合演算、マージ連結
7. [集約](70-aggregation.md) — 単一・並列集約（二段／分散／グルーピング集合／辞書集約の各章は撤去済み・未接続）
8. [ウィンドウ・再帰・交換](80-window-recursion-distribution.md) — ウィンドウフレーム、再帰 CTE、交換、遠隔入力、関係単位の実行境界
9. [データ変更](90-data-modification.md) — 挿入、更新、削除、全行削除、`MERGE`、`RETURNING`

## 各演算子で確認する項目

各演算子は、可能な限り次の項目で説明する。

- **入力契約**: 子が満たすべきスキーマ、順序、索引、行位置など。
- **処理方式**: 1 行ずつ、バッチ単位、全入力の実体化、あるいは複数ワーカーのどれか。
- **出力契約**: 列、順序、重複、`NULL`、物理行位置がどう変わるか。
- **資源特性**: 時間計算量、作業メモリ、スピル、早期終了の可否。
- **失敗契約**: 入力終了と実行失敗の区別、式評価や制約検査の失敗の扱い。

記号として、入力行数を `N`、左右の入力行数を `L`, `R`、グループ数を `G`、保持する上位件数を `K`、ワーカー数を `P` と書く。計算量は主要項だけを示し、式評価、値のコピー、可変長データの比較コストは必要に応じて別記する。

## 演算子網羅表

### 走査・入力

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `FullScan` | 可視な表行を順次走査する | [表の全走査](30-scan-source.md#2-fullscan表の全走査) |
| `ParallelScan` | ワーカー w がモーセル w, w+W, w+2W, … を担当する（W はワーカー数） | [並列走査](30-scan-source.md#4-parallelscan並列表走査) |
| `IndexScan` | キー範囲を順方向または逆方向に読む | [索引走査](30-scan-source.md#5-indexscan範囲索引走査) |
| `ParallelIndexScan` | 大規模な単一範囲の昇順索引走査をキー分割モーセルで並列化し、順序を保って返す | [並列索引走査](30-scan-source.md#51-parallelindexscan並列索引走査) |
| `IndexOnlyScan` | 索引キーと付加列から出力を組み立てる | [索引のみ走査](30-scan-source.md#6-indexonlyscan索引のみ走査) |
| `BitmapIndexScan` | 索引条件を物理行位置集合へ変換する（`ExecutorBase` ではなく `ScanPositions()` を持つ補助クラス） | [ビットマップ走査](30-scan-source.md#7-bitmapindexscan-と-bitmapheapscan) |
| `BitmapHeapScan` | 行位置集合を並べ、表から行を再検査する | [ビットマップ走査](30-scan-source.md#7-bitmapindexscan-と-bitmapheapscan) |
| `MultiIndexCoveringScan` | 複数索引範囲を行位置で交差させ索引像から行を組み立てる（版チェーンあり時はヒープへフォールバック） | [複数索引被覆走査](30-scan-source.md#14-multiindexcoveringscan複数索引被覆走査) |
| `TableSampleExecutor` | `TABLESAMPLE` の確率・リザーバ・系統サンプル行を返す | [表サンプル](30-scan-source.md#15-tablesampleexecutor表サンプル) |
| `SkipScanDistinct` | 索引上で重複キー区間を飛び越える | [スキップ走査](30-scan-source.md#9-skipscandistinct-と-indexskipscanexecutor) |
| `SkipScanDistinctExecutor` | `SkipScanDistinct` の公開別名 | [スキップ走査](30-scan-source.md#9-skipscandistinct-と-indexskipscanexecutor) |
| `IndexSkipScanExecutor` | スキップ走査を計画表示境界で包む | [スキップ走査](30-scan-source.md#9-skipscandistinct-と-indexskipscanexecutor) |
| `MinMaxIndexExecutor` | 順序付き入力の先頭非 `NULL` 値を返す | [極値走査](30-scan-source.md#10-minmaxindexexecutor) |
| `ValuesExecutor` | 明示された定数行を返す | [定数入力](30-scan-source.md#11-定数空行および数列の入力) |
| `ConstantExecutor` | 保持済み行を診断名付きで返す | [定数入力](30-scan-source.md#11-定数空行および数列の入力) |
| `EmptyResultExecutor` | 0 行を返す | [定数入力](30-scan-source.md#11-定数空行および数列の入力) |

### 単項変換・制御

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `Selection` | 三値論理の述語で行を選ぶ | [選択](40-unary-control.md#1-selection) |
| `Projection` | 式から出力列を作る | [射影](40-unary-control.md#2-projection) |
| `LimitExecutor` | オフセット後の行数を制限する | [制限](40-unary-control.md#3-limitexecutor) |
| `RelationRenameExecutor` | スキーマ名だけを論理的に付け替える | [透過ラッパー](40-unary-control.md#6-透過ラッパー) |
| `RetainedExecutor` | コンパイル済み計画の寿命を実行ストリームへ結び付ける | [透過ラッパー](40-unary-control.md#6-透過ラッパー) |
| `UnnestExecutor` | 配列要素を行へ展開する | [配列展開](40-unary-control.md#9-unnestexecutor) |

### 結合

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `CrossJoin` | 直積を作る | [直積](50-join.md#2-crossjoin) |
| `BatchNestedLoopJoin` | 左入力をブロック化した入れ子ループを行う（このリポジトリに `NestedLoopJoin` クラスは存在せず、EXPLAIN 文字列 `NestedLoopJoin` と本クラスが実体） | [バッチ入れ子ループ](50-join.md#4-batchnestedloopjoin) |
| `LookupJoin` | 左行ごとに、索引キー順の probe 列で右索引を探索する（等値 prefix ＋ 範囲 bound 最大 2 個 = 下限/上限の区間 probe） | [索引結合](50-join.md#5-lookupjoin) |
| `LateMaterializationJoin` | equi/unique winner または rowid の候補だけを先にjoinし、payloadを上位段で読む | [遅延実体化結合](50-join.md#14-latematerializationjoin) |
| `HashJoin` | ハッシュ表と必要時の分割スピルで結合する | [ハッシュ結合](50-join.md#6-hashjoin) |
| `SharedBuildParallelHashJoin` | 共有ハッシュ表を並列構築・探索する | [並列ハッシュ結合](50-join.md#7-sharedbuildparallelhashjoin) |
| `MergeJoin` | 整列済みキー列を突き合わせる | [マージ結合](50-join.md#8-mergejoin) |
| `ParallelMergeJoin` | キー範囲を分割して並列マージする | [並列マージ結合](50-join.md#9-parallelmergejoin) |
| `ApplyExecutor` | 外側行ごとに相関内側計画を実行する | [Apply](50-join.md#10-applyexecutor) |
| `BandJoin` | 単一キーの区間比較 (`<` `<=` `>` `>=`) を右キー二分探索で結合する | [区間結合](50-join.md#12-bandjoin) |
| `ZigZagJoin` | 両側索引順の単一 INT64 キーで順序比較結合をする | [ZigZag結合](50-join.md#13-zigzagjoin) |

### 整列・重複除去・集合

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `SortExecutor` | 全体順序を作り、必要なら外部マージする | [全体整列](60-sort-distinct-set.md#2-sortexecutor) |
| `TopNExecutor` | オフセットを含む上位 `K` 行を求める | [Top-N](60-sort-distinct-set.md#3-topnexecutor) |
| `IncrementalSortExecutor` | 既整列の接頭辞ごとに残りのキーを整列する | [増分整列](60-sort-distinct-set.md#5-incrementalsortexecutor) |
| `DistinctExecutor` | 最初に現れた異なるキーだけを通す | [重複除去](60-sort-distinct-set.md#7-distinctexecutor) |
| `SortDistinctExecutor` | 隣接する同値行を除く | [整列済み重複除去](60-sort-distinct-set.md#8-sortdistinctexecutor) |
| `SetOperationExecutor` | `UNION`、`INTERSECT`、`EXCEPT` を実行する | [集合演算](60-sort-distinct-set.md#9-setoperationexecutor) |
| `UnionAllExecutor` | `SetOperationExecutor` の別名で全枝を連結する | [集合演算](60-sort-distinct-set.md#9-setoperationexecutor) |
| `MergeAppendExecutor` | 整列済みの複数入力を k 路マージする | [マージ連結](60-sort-distinct-set.md#10-mergeappendexecutor) |

### 集約・ウィンドウ

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `AggregationExecutor` | グループなしの集約結果を 1 行作る | [単一集約](70-aggregation.md#3-aggregationexecutor) |
| `HashAggregateExecutor` | グループ集約をハッシュ表と必要時の再分割スピルで行う | [三方式](70-aggregation.md#10-groupedaggregate-の三方式) |
| `SortAggregateExecutor` | 入力をキー整列して連続一群ずつ畳み込む | [三方式](70-aggregation.md#10-groupedaggregate-の三方式) |
| `StreamAggregateExecutor` | 既整列入力を整列なしで一群ずつ畳み込む | [三方式](70-aggregation.md#10-groupedaggregate-の三方式) |
| `ParallelAggregationExecutor` | ワーカーの部分状態を番号順に併合する | [並列集約](70-aggregation.md#4-parallelaggregationexecutor) |
| `WindowExecutor` | パーティション、順序、フレームごとの値を付加する | [ウィンドウ](80-window-recursion-distribution.md#1-windowexecutor) |

### 再帰・交換・実行境界

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `RecursiveCteExecutor` | 差分ワークテーブルで不動点を求める | [再帰 CTE](80-window-recursion-distribution.md#2-recursivecteexecutor) |
| `RelationalExecutor` | 関係単位の評価系を要求駆動型の境界へ接続する | [実行境界](80-window-recursion-distribution.md#6-relationalexecutor) |
| `GroupedFinishExecutor` | 中核計画の結果を実体化し、後段処理を完了する | [実行境界](80-window-recursion-distribution.md#7-groupedfinishexecutor) |

### データ変更

| 演算子 | 役割 | 詳細 |
|---|---|---|
| `Insert` | 挿入、無視、`upsert`、置換を実行する | [挿入](90-data-modification.md#2-insert) |
| `Update` | 行位置に対して新しい行像を適用する | [更新](90-data-modification.md#3-update) |
| `DeleteExecutor` | 行位置で対象行を削除する | [削除](90-data-modification.md#4-deleteexecutor) |

## 演算子ではないが実行を規定する部品

`DataChunk`、`ColumnVector`、`SelectionVector`、`ZoneMap`、`SimdComparisonKernel`、`ProcessMemoryBudget`、`QueryMemoryCoordinator` / `QueryMemoryGrant`、`SpillStore`、`ExternalSorter`、`RecursivePartitioner`、`SpillableStore`、`PipelineLowering`、`ColumnarTlcsScanExecutor`（旧経路用の `SpillFile`、`QueryMemoryBudget`、`PipelineBreaker` も残存）は、物理演算子・パイプライン低下・メモリ予算・スピル実行を支える基盤部品である。既定のパイプライン実行経路は [実行モデル](10-execution-model.md#12-パイプライン実行と-ooc-シンク現在の既定経路)、実行時資源は [データ表現と実行時資源](20-data-runtime.md) で説明する。

辞書を使う型付き集約関数と `PdqSort` は要求駆動型の演算子ではなく補助カーネルである（`PdqSort` は現在テスト専用）。それぞれ[集約](70-aggregation.md#9-dictionarybatchaggregation)と[整列](60-sort-distinct-set.md#6-pdqsort)で説明する。
