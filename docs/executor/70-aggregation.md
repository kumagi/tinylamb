# 集約

集約は複数の入力行から中間状態を作り、最後に結果値へ変換する。グループなしの集約は入力全体を一つのグループとみなし、必ず 1 行を返す。`GROUP BY` はキーごとに 1 行を返す。多くの集約は入力をすべて読むまで結果が確定しないため、パイプラインブレーカーになる。

## 1. 集約の三段階

集約処理は、次の三段階からなる。

1. **入力**: 引数式と `FILTER` を評価し、`NULL` や `DISTINCT` を処理する。
2. **蓄積**: 行数、合計、極値、集合、配列など、関数ごとの状態を更新する。
3. **最終化**: `AVG = SUM / COUNT` のように状態から SQL 値を作る。

状態を二つ併合できる集約は、入力を区画ごとに処理してから部分状態をまとめられる。`COUNT`、`SUM`、`MIN`、`MAX` は典型例である。入力順そのものを必要とする `ARRAY_AGG(... ORDER BY ...)` や、グループ全体を見てから対象行を選ぶ `HAVING MAX/MIN` は、そのままでは単純な部分併合ができない。

### 1.1 共通の入力修飾

一般の集約器は次の修飾を同じ順序で扱う。

- `WHERE`/`FILTER` が真でない行を除く。`FALSE` と `NULL` はどちらも不採用である。
- `HAVING MAX condition` または `HAVING MIN condition` があれば、条件値のグループ極値を求め、その極値と等しい行だけを残す。条件が `NULL` の行は候補にならない。
- 集約内 `ORDER BY` があれば安定整列する。既定の `NULL` 配置は昇順で先頭、降順で末尾である。
- 集約内 `LIMIT` があれば整列後の先頭だけを残す。
- `DISTINCT` があれば同じ引数値を一度だけ蓄積する。全 `NaN` は一つの値に正規化され、`-0.0` と `+0.0` も同値である。

`HAVING MAX/MIN`、集約内の順序・制限、多引数関数などは行を一時保存してから上記の順序で再生する。単純な関数は行到着時に状態を更新できる。

集約内 `ORDER BY` の比較器は、あるキーが同値なら次のキーへ進み、すべてのキーが同値の場合にだけ安定ソート上の同順位となる。したがって複数キーでは後続キーも順序を決める。

### 1.2 `NULL` と空入力

原則として集約引数の `NULL` は無視する。例外は `ARRAY_AGG` が `NULL` 要素を保持することと、`APPROX_TOP_COUNT`/`APPROX_TOP_SUM` が `NULL` 自体を集計対象の値として扱うことである。

空入力に対するグループなし集約も 1 行を返す。`COUNT`、`COUNTIF`、`APPROX_COUNT_DISTINCT` は 0、`HLL_COUNT.MERGE` も 0、通常の `SUM`、`AVG`、極値、配列・文字列・統計関数は `NULL` になる。グループキーがある場合、空入力にはグループがないため 0 行である。ただし、空のグルーピング集合、すなわち総計は例外として 1 行を作る。

## 2. 集約関数の状態と意味

### 2.1 基本関数

| 関数 | 保持する状態 | 最終値と注意点 |
|---|---|---|
| `COUNT(*)` | 入力行数 | `NULL` を含むすべての行を数える |
| `COUNT(expr)` | 非 `NULL` 数 | 空なら 0 |
| `COUNTIF(expr)` | 真と評価される非 `NULL` 値の数 | 空なら 0 |
| `SUM` | 整数合計または倍精度合計と件数 | 非 `NULL` がなければ `NULL`。符号付き・符号なし整数のオーバーフローは失敗。有限な倍精度入力だけから無限大になった場合もオーバーフロー |
| `AVG` | 倍精度合計と件数 | 件数 0 なら `NULL`。整数も倍精度へ変換して平均する |
| `MIN` / `MAX` | 現在の極値と `NaN` フラグ | 非 `NULL` がなければ `NULL`。一つでも `NaN` があれば結果は `NaN` |
| `LOGICAL_AND` / `LOGICAL_OR` | 非 `NULL` 真理値の積・和 | 全値が `NULL` なら `NULL`。空集合を真とはみなさない |
| `BIT_AND` / `BIT_OR` / `BIT_XOR` | 整数値に対するビット演算の累積結果 | 非 `NULL` がなければ `NULL`。符号なし属性を保存する |
| `ANY_VALUE` | 最初の非 `NULL` 値 | 選択を決定的にするため到着順の最初を保持する |

### 2.2 配列と文字列

`ARRAY_AGG` は入力値を配列へ追加する。通常の集約と違って `NULL` 要素も保存し、`DISTINCT` では複数の `NULL` を一要素へ畳む。宣言型から配列要素型を保存するため、全要素が `NULL` でも可能な限り元の要素型を失わない。入力が 0 件なら空配列ではなく `NULL` である。

`STRING_AGG` は非 `NULL` 値を区切り文字で連結する。区切り文字を省略した場合は `,`、指定式が `NULL` なら失敗する。集約内 `ORDER BY` と `LIMIT` は連結前に適用される。値が一つもなければ `NULL` である。

区切り式は、フィルタや制限を適用した後に残った最初の行で一度だけ評価し、その値を採用する。それ以降の行で異なる区切り値が得られても、結果には反映しない。最初の行の区切りが `NULL` なら失敗する。一度区切りを採用した後に現れる `NULL` は検査しない。

`ARRAY_CONCAT_AGG` は各非 `NULL` 配列の要素列を順に連結する。入力値が配列でなければ失敗し、非 `NULL` 配列がなければ `NULL` を返す。

`ELEMENTWISE_SUM` と `ELEMENTWISE_AVG` は配列を添字ごとに集約する。入力配列の長さが異なる場合、結果長は観測した最大長になる。各位置の `NULL` は無視し、その位置に値が一つもなければ結果要素を `NULL` にする。全入力配列が `NULL` なら結果全体が `NULL` である。

整数要素の和は 64 ビットの格納先へ直接加算し、スカラー `SUM` のようなオーバーフロー検査を行わない。合計が 64 ビット整数の範囲を超える配列では、スカラー集約と同じエラーにならない。

### 2.3 統計関数

分散・標準偏差・共分散・相関は丸め誤差を抑えるため、内部で拡張精度の和を保持する。

| 関数 | 有効行 | 分母・結果条件 |
|---|---|---|
| `VAR_POP`, `STDDEV_POP` | 引数が非 `NULL` | `n`。`n = 0` は `NULL` |
| `VAR_SAMP`, `STDDEV_SAMP` | 引数が非 `NULL` | `n - 1`。`n < 2` は `NULL` |
| `COVAR_POP` | 両引数が非 `NULL` | `n`。`n = 0` は `NULL` |
| `COVAR_SAMP` | 両引数が非 `NULL` | `n - 1`。`n < 2` は `NULL` |
| `CORR` | 両引数が非 `NULL` | 共分散偏差を両変数の偏差積平方根で割る。`n < 2` は `NULL` |

二引数関数は片方だけが `NULL` の行も丸ごと除外する。相関で片方の分散が 0 の場合など、浮動小数点演算自体が定義しない結果は IEEE 754 の結果に従う。

### 2.4 分位点、上位値、異なる値の概数

`APPROX_QUANTILES(value, number)` は非 `NULL` 値を保持して整列し、0 から `number` までの `number + 1` 個の代表値を選ぶ。`number` は正で 100000 以下でなければならない。名前に反して、この実行経路は入力全体を保存して厳密に整列するため、メモリは `O(N)`、時間は `O(N log N)` である。

この整列は `CompareForOrderBy` の正規全順序（`NULL < NaN < その他`、すべての `NaN` は同順位）を使うため、`NaN` は決定的に通常値より前に置かれ、`PERCENTILE_CONT` の NaN-first 規則と一致する。また `number` に倍精度（`DOUBLE`）が渡された場合、通常の集約経路では整数値（例: `2.0`）のみ互換性のため受理し、小数部を持つ値（例: `2.9`）は `kInvalidArgument` で拒否する（なお、ウィンドウ経路の `APPROX_QUANTILES` は依然として整数へ切り捨てて使う）。

`PERCENTILE_CONT(value, p)` は `0 <= p <= 1` を要求し、非 `NULL` 数値を整列して隣接値を線形補間する。`NaN` は他の値より前にまとめる。入力が空なら `NULL` である。

`APPROX_TOP_COUNT(value, k)` は、`NULL` を含む各値の出現回数を正確に数え、回数の多い順に最大 `k` 件を返す。同数なら、最初に現れた順を保つ。

`APPROX_TOP_SUM(value, weight, k)` は、値ごとに非負の重みを合計する。重みが `NULL` なら加算せず、負値または `NaN` なら失敗する。すべての重みが `NULL` である値も候補として保持し、合計を `NULL` として末尾側に置く。

どちらの関数も、`k` は正で 100000 以下でなければならない。名称に `APPROX` とあるが、この処理は値ごとの正確な表を保持する。

`APPROX_COUNT_DISTINCT` は、非 `NULL` 値をハッシュ集合へ入れる。現在の処理は正確な集合サイズを返すため誤差はないが、異なる値の数に比例するメモリを使う。

### 2.5 HLL/KLL 状態

次の関数は、部分実行の間で受け渡せる直列化済み状態を入出力する。

- `HLL_COUNT.INIT` は値を HLL 系状態へ追加し、バイト列の状態を返す。
- `HLL_COUNT.MERGE_PARTIAL` は複数の状態を併合し、再びバイト列の状態を返す。
- `HLL_COUNT.MERGE` は併合後に異なる値の数を取り出す。
- `KLL_QUANTILES.INIT_INT64`、`INIT_UINT64`、`INIT_DOUBLE` は型別の KLL 系状態を作る。
- `KLL_QUANTILES.MERGE_PARTIAL` は同じ型の状態を併合し、バイト列を返す。

状態には種類と精度を記録する。種類が異なる状態や、形式が不正な状態を併合すると失敗する。精度が異なる状態は拒否せず、大きい方の精度値を採用する。`INIT` の精度引数が `NULL` である行を一度でも取り込むと、最終状態全体が `NULL` になる。

現在の状態表現は、値を直列化した列を保持する。HLL の併合は値を正確に重複除去し、KLL は値の多重集合を保持して整列する。そのため、固定サイズの確率的スケッチを使う一般的な実装よりも多くのメモリを使う。

## 3. `AggregationExecutor`

`AggregationExecutor` は、グループキーを持たないスカラー集約を実行する。最初の `Next` で子を末尾まで読み、集約値を並べた 1 行を返す。2 回目以降の呼び出しでは行を返さない。出力は特定の入力行に対応しないため、物理行位置は無効である。

処理経路は三つある。

1. `COUNT(*)`、整数・倍精度列の直接参照、畳み込み可能な数値定数だけからなる基本集約は、`DataChunk` の型付き列を直接読む。
2. それ以外の式、`DISTINCT`、フィルタ、順序付き集約、拡張集約は、行単位の共通集約器を使う。
3. 単一の符号付き `INT64` 列に対する単純な `SUM` は、大きな入力で JIT カーネルを利用できる。既定では、累積 65,536 行（`JitDefaultThresholdRows`、`TINYLAMB_JIT_THRESHOLD_ROWS` で上書き可能）に達したとき、または累積 16,384 行（`JitEarlyPromotionRows`、`TINYLAMB_JIT_EARLY_PROMOTION_ROWS`）以上かつ満幅（1,024 行）バッチを観測したときにコンパイルを試み、`ZoneMap` がオーバーフローしない範囲を証明できたバッチは `NULL` の有無にかかわらず unchecked / masked JIT カーネルへ渡し、それ以外はオーバーフロー検査付きカーネルまたは行単位の経路を使う。

型付き処理と JIT `SUM` は `NeedsGroupContext()` を確認し、`HAVING MAX/MIN`、集約内 `LIMIT` / `ORDER BY`、補助引数などが必要な集約を除外する。`DISTINCT` や `FILTER` の条件も判定する。汎用経路では `HAVING MAX/MIN` の条件式を評価して `AggregateInput.condition` に渡し、共通集約器が修飾を適用する。

型付きの定数処理は `IsTypedAggregate` に含まれる `COUNT`、`SUM`、`AVG`、`MIN`、`MAX`、`BIT_AND`、`BIT_OR`、`BIT_XOR`、`LOGICAL_AND`、`LOGICAL_OR` に対応し、`AccumulateTypedBatch` の `kTypedConstant` 分岐で折り畳む。それ以外の集約（`STRING_AGG`、`COUNTIF`、`ARRAY_AGG`、統計・スケッチ集約など）は汎用経路へ送る。

汎用処理も JIT `SUM` も、子の停止後に状態を確認する。子が失敗した場合は失敗状態を保持して `false` を返し、部分合計を成功行として組み立てない。式評価・最終化の失敗も状態として伝播する。

計画に `HashAggregate`、`SortAggregate`、`StreamAggregate` と表示されていても、グループなしの場合は同じスカラー集約器を使う。表示名だけでは、ハッシュ表の利用や入力順の利用を判断できない。

## 4. `ParallelAggregationExecutor`

`ParallelAggregationExecutor` も、グループなしで 1 行だけを返す。推定入力が 32768 行以上（`plan/parallel_thresholds.hpp` の `kParallelAggregationMinRows`）の場合に選択候補となる。ワーカー数は、ハードウェア並列度・16 の上限・effective_rows / kParallelAggregationMinRows の最小値であり、最低 1 とする。

各ワーカーは独立した部分状態を持つ。子の `NextBatch` 呼び出しだけをミューテックスで直列化し、取得したバッチの列走査は並列に行う。全ワーカーの終了後、ワーカー番号順に部分状態を併合して最終化する。併合順を固定しているため、バッチの割り当てが同じなら結果を再現しやすい。ただし、浮動小数点の加算順は逐次実行と異なる場合がある。

列を直接参照する型付き処理が実際に蓄積するのは、`COUNT`、`SUM`、`AVG`、`MIN`、`MAX` である。分散、標準偏差、共分散、相関には、専用の拡張精度状態を使う。

フィルタまたは `DISTINCT` がある場合は、行単位の汎用処理へ切り替える。ワーカーごとの重複除去用集合を併合時に値として再入力するため、複数のワーカーに現れた重複も一度だけ数える。汎用処理は、これらに加えて `LOGICAL_AND` と `LOGICAL_OR` を扱う。

並列方式の選択は入力規模だけでなく、`relational_factory.cpp` の対応集約・修飾の条件で制限する。`LOGICAL_AND` / `LOGICAL_OR` は型付き基本集約へ分類せず、実装済みの汎用蓄積・併合経路を使う。グループ文脈を必要とする集約や未対応の拡張集約は逐次の共通集約器へ送る。

SUM の状態併合は共通集約器の検査を通し、整数範囲や有限値のオーバーフローをエラーとして扱う。

最初のワーカーが失敗すると停止フラグを立てる。すべてのスレッドの終了後、そのエラーを演算子の状態に保持する。次の `Next` で空入力に対する集約結果を返すことはない。

## 5. `PartialAggregate` と `FinalizeAggregate`

`PartialAggregate` / `FinalizeAggregate` という公開演算子は現行コードに存在しない。並列集約の部分状態と最終化は `ParallelAggregationExecutor` の内部で扱う。

## 6. `TwoPhaseDistinctAgg`

`TwoPhaseDistinctAgg` は現行コードに存在しない。DISTINCT の状態は共通集約器や並列集約器がそれぞれ管理する。

## 7. `GroupingSetsExecutor`

`GroupingSetsExecutor` は現行コードに存在しない。GROUPING SETS の実行は `executor/relational.cpp` の関係実行経路を参照する。

## 8. `DistributedAggFinalize`

`DistributedAggFinalize` は現行コードに存在せず、分散集約の最終化演算子が接続されているという旧記述は撤回する。

## 9. `DictionaryBatchAggregation`

`DictionaryBatchAggregation` というクラスは現行コードに存在しない（旧 `executor/detail/typed_stream_aggregate*.cpp` 系も Waves 7–8 で、旧 `executor/grouped_aggregate.cpp` も Wave 9a で廃止済み）。現在は統合パイプライン側の `OocGroupAggSink`（`executor/detail/pipeline/ooc_group_agg_sink.cpp`）がグループ集約を実装する。

## 10. `GroupedAggregate` の三方式

旧 `executor/grouped_aggregate.cpp` は Wave 9a で廃止され、現在は統合パイプライン側の `OocGroupAggSink`（`executor/detail/pipeline/ooc_group_agg_sink.cpp`、`executor/pipeline_lowering.cpp` および `executor/relational_factory.cpp` から接続）が三つの論理戦略（ハッシュ集約・整列集約・ストリーム集約）とグループキー正規化規則（`NULL` は一グループ、`NaN` は一peer、-0 は +0 へ折り畳み、大文字小文字を区別しないキーは折り畳み）を担う。

- **HashAggregate**（`HashAggregateExecutor`）: 一つのハッシュ表に全グループを畳み込む。出力順の保証はない。グループ表がメモリ予算（計画の `AggregateMemoryPolicy` から受ける）に達すると、それまでに読んだ入力行をキーハッシュでスピル区分に振り分け、区分ごとに再集約する。この再分割スピルにより、どのグループも必ず一つの区分に留まる。位置 fast path（列キー + `COUNT(*)` / 列引数のみ）が成立するときは、ワーカー並列の turn-taking ビルドに入る。ワーカーごとの部分表をワーカー番号順に併合するため、結果は入力の決定論的関数になる（浮動小数点の加算順もワーカー競合に依存しない）。
- **SortAggregate**（`SortAggregateExecutor`）: 入力をグループキー順に整列し（必要なら `SortExecutor` が外部マージスピルを担う）、同値キーの連続を一回の走査で畳み込む。常駐状態は読み出し中の一群だけなので、グループ数に依存しないメモリで完了する。出力はグループキー昇順（`NULLS FIRST`）。
- **StreamAggregate**（`StreamAggregateExecutor`）: 入力がすでにグループキー順に到着することを契約として、整列もハッシュ表も使わず一群ずつ畳み込む。`require_ordered_input` が指定された場合は、その順序を演算器自身が検証し、契約に反する入力をエラーで拒否する（黙って順序を作らない）。

出力行は「グループキー列、集約結果列」の順で、`HAVING` はグループ行に対する三値述語としてこの境界で評価される。空入力に対するスカラー集約（グループキーなし）は 1 行を出すが、行を消費した後 `HAVING` がその一群を拒否した場合は補完しない。子・整列器・`HAVING` 評価のエラーは sticky status になり、部分的な結果は出さない。

回帰は `executor/detail/pipeline/pipeline_p3b_test_part2.cpp`（および `plan/aggregate_shape_test.cpp` の方式選択契約；旧 `executor/grouped_aggregate_test.cpp` は Wave 9a で廃止済み）にある。

## 11. 集約方式を選ぶ条件

集約方式は SQL の構文だけでは決まらない。集約状態を併合できるか、グループ数と異なる値の数がいくつか、入力がどれほど大きいか、順序指定があるか、どれだけのメモリを利用できるかによって決まる。

- 小さいスカラー集約には、スレッドの起動費用がかからない単一の集約器が適する。
- 大きいスカラー集約では、独立した部分状態を並列に作れる。ただし、浮動小数点結果の下位ビットは加算順に依存する場合がある。
- グループ集約では、すべての段階でグループキーの正規化規則を一致させる必要がある。
- `DISTINCT`、配列、上位値、分位点、スケッチ状態のメモリ量は、入力行数よりも異なる値の数または保存する値数に強く依存する。
- 二段集約と分散集約の中間スキーマは、通常の最終スキーマと異なる。特に `AVG` は一つの値ではなく、合計と件数の組として受け渡す。
- [第10節](#10-groupedaggregate-の三方式)の `HashAggregate` は、メモリ予算に達した時点で入力行をキーハッシュで再分割するスピルを持つ。一方、ここで説明した二段集約の中間演算子には、一般的な外部ハッシュ集約が行う再分割スピルがない。入力規模またはグループ数の見積もりが小さすぎると、作業メモリが見積もり以上に増える。

集約後の `HAVING`、最終射影、`DISTINCT`、`ORDER BY`、`LIMIT` を関係単位で完了する境界については、[GroupedFinishExecutor](80-window-recursion-distribution.md#7-groupedfinishexecutor)で扱う。
