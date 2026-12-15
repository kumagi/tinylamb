# 整列・重複除去・集合演算

整列は、後続の演算子が利用できる順序を作る。重複除去と集合演算は、多重集合における各行の出現回数を変える。どの方式でも、値の全順序、`NULL`、`NaN`、型変換の規則を一致させる必要がある。規則が異なると、同じ SQL でも選ばれた物理方式によって結果が変わる。

## 1. 順序キーの規則

各整列キーには、次の指定がある。

- 評価する式
- 昇順または降順
- 明示的な `NULLS FIRST` / `NULLS LAST`、または既定値

既定は昇順で `NULLS FIRST`、降順で `NULLS LAST` である。複数キーは左から辞書式に比較し、先行キーが同値のときだけ次のキーを見る。

浮動小数点では、内部表現の異なるすべての `NaN` を一つの同値キーへ正規化し、`-0.0` と `+0.0` も同値にする。配列は要素の辞書式順序で比較する。符号なし整数は符号付き整数へ変換せず、本来の数値領域で比較する。

`NaN` と通常値の相対位置もすべての経路で統一されている。`ExternalSorter`（`executor/detail/ooc/external_sorter.cpp`）・`OocSortSink`（`executor/detail/pipeline/ooc_sort_distinct_sink.cpp`）・`OocMergeAppendSource`（`executor/detail/pipeline/ooc_setop_incsort_sink.cpp`）は `SortKeyOrder`（`type/collation.hpp`）を、値の比較は `CompareForOrderBy`（`type/value.cpp`）を使っており、いずれも昇順で `NULL < NaN < その他のすべての非 NULL 値`（降順はその逆）を実装しているため、物理方式が違っても `NaN` を含む入力の相対順は一致する（旧 `executor/sort.cpp` の `SortExecutor` や `TopNExecutor`・`PdqSort`・`MergeAppendExecutor` は Wave 9b で削除済み）。

## 1.1 照合順序（collation）

比較の契約は `type/collation.hpp` に一元化し、すべての整列経路が同じ型（`SortKeyOrder` / `CompareWithCollation` / `EqualUnderCollation`）を使う。

- 照合順序は `Value` のタグで持つ。`0` = なし（エンジン既定）、`1` = 明示的な `binary`、`2` = 大文字小文字を区別しない（`und:ci` および他の非 `binary` な指定）。タグ `3` は符号なし整数マーカーであり照合順序ではなく、未知のタグは `0` へ退化する。
- 比較の照合順序は「どちらか一方が case-insensitive なら全体 case-insensitive」という規則で解決する。これは `=` 述語（`expression/binary_expression.cpp`）と同じ規則なので、述語と整列が「どの行が同値か」で食い違うことがない。
- 大文字小文字の畳み込みは ASCII のみ（`FoldCaseForCollation`）。UTF-8 のマルチバイト列は畳み込まれないため、既存のバイト順・`interval` 表現順・適合 catalog の ENUM 固定順位（`TESTENUMNEGATIVE` 先行）は変わらない。ロケール／ICU の照合順序は未実装で、`en_US` や `en_US:cs` は case-insensitive として扱われる。これは「未対応は binary fallback」という範囲内の意図的な契約である。
- 照合順序つきのキーは、比較可能なバイト列へ符号化する前に畳み込む（`SortExecutor` の `SortKeyEncoder`）。メモリ内整列も、外部マージの run も、マージ窓口も同じ符号化を使うため、spill を跨いでも順序が一致する。`Row` の直列化はタグを落とすが、マージ側は行に対して同じキー式を再評価するので `COLLATE` が付け直される。
- 比較ベースのパスはすべて `SortKeyOrder` を使う: `TopNExecutor` のヒープ、`PdqSort`、`MergeAppendExecutor`、SQL 関係代数パスの三つの `ORDER BY` ソータ。NULL 位置・方向・照合順序が一つの型に集約されるので、方式が違っても答えが違わない。`IncrementalSortExecutor` の prefix 等価判定と `WITH TIES` の境界行は `EqualUnderCollation` を使う。
- `EqualUnderCollation` は `FLOAT64` を `NaN` 一つの peer 群・`±0.0` 同値に正規化し、case-insensitive な `VARCHAR` は畳み込み後に比較する。interval 相当テキストは `Value::operator==` に従い同値。`DISTINCT` / `GROUP BY` の `CanonicalDistinctValue` も同じ畳み込みを使う。

optimizer 側は同じ契約を `PhysicalProperties::collation`（空文字がエンジン既定 = binary）で伝播する。`SortPlan` / `TopNPlan` は `PlanBase::OrderCollation()` で自分たちのキーがどの照合順序で作られたかを報告し、`SatisfiesOrderingCollation` が「要求された照合順序と同じ順序か」を判定する。case-insensitive な順序は binary な順序の代替にならない（`und:ci` では `a` が `B` より先に、`binary` では逆）ため、`ORDER BY x COLLATE 'und:ci'` は索引順や clustered order に畳めない。`ProjectionPlan` / `SelectionPlan` / `LimitPlan` は行成型ラッパーなのでこの主張を転送する。

## 2. `SortExecutor`

`SortExecutor` は入力全体を読み、指定したキーによる全体順序を作るパイプラインブレーカーである。行と `RowPosition` を対で保持するため、並べ替えた後も元の物理位置を保存する。

### 2.1 キー符号化

入力時にキー式を評価し、比較可能なバイト列へ符号化する。符号化には、型タグ、整数の符号変換、降順のための反転、`NULL` を表す番兵を含める。そのため、一般経路ではバイト列を比較するだけで複合キーの順序が決まる。

単一キーが `INT64` または `DATE` の列参照なら、順序を保つ 64 ビットキーへ変換し、基数ソート（radix sort）を使う。

- 符号付き整数は符号ビットを反転し、符号なし整数として比較した順序を数値順に合わせる。
- 符号なし整数はビット列をそのまま使う。
- 降順ではすべてのビットを反転する。
- `NULL` は別配列へ分け、指定位置の前または後へ置く。

一般の浮動小数点符号化では、`NaN` を一つの表現へ正規化し、昇順で非 NULL 値の先頭に置く。降順では符号化したバイト列を反転する。

### 2.2 メモリ内整列

入力が作業メモリに収まる場合、単一整数キーには基数ソート、一般キーには安定ソートを使う。入力が 4096 行以上あり、複数のワーカーを利用できる場合は、範囲ごとに並列で整列する。その後、隣接する整列済み列（run）を追加領域を抑えたマージで段階的に統合する。

計算量は一般に `O(N log N)` である。単一固定長キーの基数ソートはキー幅が一定なので、`O(N)` とみなせる。行、位置、キー、並べ替え順を表す配列を保持するため、メモリ使用量は `O(N)` である。

同じキーを持つ行は入力順を保つ。基数ソートの各段階、安定ソート、並列マージのいずれでも、この安定性を維持する。

### 2.3 外部整列

次の行を追加すると作業メモリの軟限界を超える場合は、現在保持している行を整列し、一つの整列済み列として一時ファイルへ書く。その後でメモリを解放し、次の整列済み列を作る。

全入力を処理した後、各整列済み列から最大 `merge_window_rows` 行（既定 128 行）を先読みする。各列の先頭キーを最小ヒープへ入れ、k 路マージ（k-way merge）する。同じキーでは番号の小さい列を先に選び、元の入力順に由来する安定性を保つ。行数ヘッダの不整合、復号、キーの再評価、I/O のいずれかに失敗すると、問い合わせ全体を失敗させる。

旧経路（Wave 9b で削除済みの `SortExecutor`）では最後にマージした結果を再びメモリ上の出力配列へ保存していたため、最終出力全体を保持するメモリが必要だった。現行のパイプライン経路（`PipelineLowering` → `OocSortSink` ＋ `ExternalSorter`）では最終マージ段がカーソルから逐次バッチを返すため、出力全体を RAM に溜め直さない。

### 2.4 形の選択（spill mode）

どの形を使うかは optimizer が決める（`BufferedSortPlan` / `ExternalMergeSortPlan`、`plan/sort_plan.hpp`）。

- `kBuffered`（既定の 4 引数構築子ではなく、buffered 形が明示指定した場合）: spill を**計画しない**。形状のメモリ予算（`memory_budget_bytes`）かプロセス予算のどちらか一方でも超える場合に限り、この節の内部 spill 選択へ落ちる。行数推定を誤っても答えは変えないための安全弁である。
- `kExternalMerge`: `spill_threshold_rows` 行に達したら整列済み列を書き出し、入力の末尾の列も必ず書いてからマージ経路に入る。したがって入力がどれほど大きくても作業集合は予算で上限される。`spill_threshold_rows = 0` なら行数ではなくメモリ予算だけで run の大きさを決める。
- `kAuto`（既存の 4 引数構築子）: プロセス予算だけを見て内部選択する。従来どおりの挙動で、既存 API の互換のために残る。

いずれの形でも、メモリ予算はプロセス予算と**併せて**判定する（片方が上限を追い越さない）。`Dump` は `ParallelSort (N workers, spill=external-merge, budget=…, run_rows=…)` のように形の情報を出す。

## 3. `TopNExecutor`

`TopNExecutor` は `offset + limit` 番目までに必要な行だけを保持する。`WITH TIES` の有無でアルゴリズムが異なる。

### 3.1 `WITH TIES` なし

容量 `K = offset + limit` の最大ヒープを使う。各入力行のキーを一度評価し、ヒープに空きがあれば追加する。満杯の場合は、現在の最下位行より上位に来る行だけを置き換える。

全入力を処理した後、ヒープ内の上位 `K` 行を完全に整列し、先頭の `offset` 行を飛ばして返す。同じキーを持つ行は、入力時の連番で最終的な順序を決めるため、到着順を保つ。

```text
時間: O(N log K + K log K)
メモリ: O(K)
```

`offset + limit` が整数範囲を超える場合は最大値へ飽和させる。`limit = 0` は空結果であり、`LimitExecutor` の 0 = 無制限という内部表現とは異なる。

### 3.2 `WITH TIES`

既定では（`TINYLAMB_DISABLE_OUTER_FETCH_TIES` が未設定のとき）、容量 `K = offset + limit` の有界ヒープと境界同順位バッファ `boundary_ties` を組み合わせたストリーミング実装で処理する。`O(N log K + T)` 時間・`O(K + T)` メモリ（`T` は境界キーと同順位の行数）で動作し、`TINYLAMB_DISABLE_OUTER_FETCH_TIES` 指定時のみ全入力整列（`O(N log N)` / `O(N)`）へフォールバックする。

境界同順位の判定には `SortKeyOrder`（`orders[i].Compare`、方向・照合順序込み）を使い、`NULL` 同士、全 `NaN`、`-0.0/+0.0`、および case-insensitive な文字列 peer はそれぞれ同順位として扱う。

どちらの処理でも行位置を保存し、キー式の評価に失敗した場合は最初のエラーを保持する。

Top-N の浮動小数点比較には `CompareForOrderBy` を使う。`NULL` の位置は `NULLS FIRST` または `NULLS LAST` で決める。非 `NULL` 値は、昇順では `NaN`、通常値の順に並ぶ。この順序は `SortKeyOrder` を共有する `SortExecutor` の NaN 順序と一致する。

`limit = 0` の場合は、子を一行も読まず、直ちに空結果を確定する。

## 4. `PartialSortExecutor`

`PartialSortExecutor` は撤去済み。オフセットを含む上位 K 行の取得は `TopNExecutor`（§3）が担う。固定ブロック単位の部分整列という独立した演算子は存在しない。

## 5. `IncrementalSortExecutor`

`IncrementalSortExecutor` は、入力が `prefix_keys` で整列済みであることを前提とする。隣接して同じ接頭キー値を持つ最大区間を見つけ、その区間だけを `suffix_keys` で整列する。

```text
入力: 接頭キー=A の区間 | 接頭キー=B の区間 | 接頭キー=C の区間
処理:    接尾キーで整列     接尾キーで整列     接尾キーで整列
```

接頭キーの区間順は変えない。したがって、入力が前提を満たしていれば、結果は `prefix_keys + suffix_keys` の全体順序になる。接頭キーの同値判定では `NULL` 同士とすべての `NaN` を同値として扱い、接尾キーの整列にはスピル可能な `SortExecutor` を使う。

`PrefixRun` で一つの接頭キー区間ずつ読み、区間の SortExecutor を通して返す。先読みした次区間の一行を保持し、全入力を一度に実体化しない。メモリは現在の区間とソート予算に依存し、大きな区間はソートのスピル経路を使える。

`NextBatch` は入口で GetStatus を確認し、子・比較式・区間ソートの失敗を自身の状態へ伝播する。行 API は共通の NextBatch ラッパーなので同じ失敗状態を使う。

## 6. `PdqSort`

`PdqSort` は要求駆動型の演算子ではなく、`Row` または `(Row, RowPosition)` の配列を整列キーで並べる補助カーネルである。名称とは異なり、現在の実装は `std::sort` を使う。

整列前に全行のソートキーを先に実体化し（`MaterializeSortKeys`）、各キーの評価エラーおよびキー間の比較可能性（`ObserveSortKeys`）を事前検証する。エラーがあれば例外を送出せず最初のエラーを外部の `Status` に記録し、`std::sort` を実行せずに行配列を未整列のまま即座に戻る（`error` が `nullptr` の呼び出しでも部分実体化キーで整列しない）。呼び出し側は、整列後に状態を確認する。

`NULL` の配置、昇順と降順、すべての `NaN` の同値化には、共通の `ORDER BY` 比較を使う。昇順では `NaN` を通常値より前に置く。

現在はユニットテストからのみ呼び出されており、本番の実行経路には呼出側を持たない（`IncrementalSortExecutor` の接尾キー区間整列には §5 のとおりスピル可能な `SortExecutor` を用いる）。

## 7. `DistinctExecutor`

`DistinctExecutor` は、同値規則を持つ `std::unordered_set<Row, std::hash<Row>, DistinctRowEqual>` に既出キーを保存する。

初出なら集合へ保存してその入力行を返し、重複なら次の入力を読む。最初の非重複行から出力できる。行幅とハッシュ計算を一定とした平均計算量は `O(N)`、異なるキー数を `D` とするとメモリは `O(D)`。ハッシュ衝突時の最悪計算量は線形探索と同様に増大し得るが、通常処理で全既出行を順番に比較する方式ではない。

`DISTINCT ON` 式列が指定された場合は、行全体ではなく評価済みキー列を既出集合と比較し、各キーで最初に現れた入力行を返す。明示的な事前整列があれば、その順序における「最初」を選べる。

同値規則は次のとおりである。

- `NULL` 同士は重複とみなす。
- 全 `NaN` を同じ値とみなす。
- `-0.0` と `+0.0` を同じ値とみなす。
- 浮動小数点は許容誤差（epsilon）ではなく、正規化後の厳密な同値判定を使う。

最初に残った行の `RowPosition` と入力順を保存する。

## 8. `SortDistinctExecutor`

`SortDistinctExecutor` は直前に返した行一つだけを保持し、現在行が同値なら捨てる。時間 `O(N)`、追加メモリ `O(1)` である。

正しく全重複を除くには、同値な行が隣接するよう入力が行全体の同じ同値規則で整列済みでなければならない。この前提がなければ、離れた位置の重複は残る。

同じ値が連続する各区間の最初の行と位置を返し、入力順序をそのまま保つ。

## 9. `SetOperationExecutor`

`SetOperationExecutor` は同じ列数の複数入力を全件読み、共通型へ揃えた後に集合演算を行う。`UnionAllExecutor` はこのクラスの別名であり、別アルゴリズムではない。

### 9.1 型の統一

各列について全入力値から共通型を求める。

- 同型、または片側が `NULL` 型なら他方を使う。
- `INT64` と `DOUBLE` は `DOUBLE` へ統一する。
- `DATE` と文字列（`VARCHAR`）は `DATE` を保ち、文字列を日付へ解析する。
- 上記以外の組合せ（例: 文字列と数値）は暗黙変換せず、`kInvalidArgument`（`set operation inputs have incompatible types`）で失敗する。

集合同値では、型が統一された後に `NULL` 同士、全 `NaN`、等しい配列を同じ行とみなす。

### 9.2 出現回数

入力ごとのある行 `x` の出現回数を `c_i(x)` とする。

| 演算 | 出力回数 |
|---|---|
| `UNION ALL` | `Σ c_i(x)` |
| `UNION DISTINCT` | どこかにあれば 1 |
| `INTERSECT DISTINCT` | 全入力にあれば 1 |
| `INTERSECT ALL` | `min_i c_i(x)` |
| `EXCEPT DISTINCT` | 第 1 入力にあり、後続入力に一度もなければ 1 |
| `EXCEPT ALL` | `max(c_0(x) - Σ_{i>0} c_i(x), 0)` |

SQL は結果の列挙順を保証しない。メモリ内の処理では、第 1 入力の走査順に `INTERSECT` と `EXCEPT` の代表行を選ぶ。`UNION` では、全入力を通して最初に現れた行を代表にする。出力には、その代表行の `RowPosition` を付ける。

### 9.3 スピル

重複除去を伴う集合演算が作業メモリに収まらない場合は、各入力を 32 個のハッシュ区画へ分けてスピルする。全入力から共通型を確定した後、値をその型へ変換してから再びハッシュする。たとえば整数 `1` と倍精度 `1.0` が、型変換前の異なる区画に分かれたままになることを防げる。

対応区画をメモリへ読み、通常の集合演算を行って区画結果を連結する。スピル形式は行位置を保持しないため、この経路の出力位置は無効になる。

`UNION ALL` も旧 `SetOperationExecutor` で行を材料化する際には同じクエリメモリ予算に従い、予算超過時はスピルへ切り替える（免除すると OOC 上限を迂回するため）。既定の `PipelineLowering` 経路は `OocSetOpInputSink`（`OocSetOpCoordinator` とステージ連結）により扱う。

## 10. `MergeAppendExecutor`

`MergeAppendExecutor` は、同じ整列キーで整列済みの複数入力を、重複を残したまま一つの整列ストリームへ併合する。各入力から先頭行を一つずつ保持する。キーが最小の先頭行を返した後、その行が属していた入力から次の行を読み出す。

入力する実行器の数と入力スキーマの数は一致していなければならず、不一致なら実行に失敗する。入力が 0 個なら正常な空ストリームを返す。

同じキーなら、入力番号の小さい行を先に選ぶ。`NULL` の配置と昇順・降順は整列キーの指定に従う。出力スキーマが `DOUBLE` で入力が `INT64` の場合は、倍精度浮動小数点数へ変換する。それ以外の互換性のないキー型・列型、および行幅の不一致はエラーになる。

入力数を `S` とすると、現在の実装は各出力行について、すべての入力の先頭行を線形に調べる。そのため、計算量は `O(NS)`、保持メモリは `O(S)` である。二分ヒープを使う一般的な k 路マージの `O(N log S)` とは異なる。各行の元の `RowPosition` は保存する。

キー比較は `MakeSortKeyOrder` の全順序を使い、NULL 配置・方向・collation と NaN の順位を他のソート経路に揃える。全キーが同順位の場合に入力番号を使い、入力内の順序と多重度を保持する。

`UNION ALL` と組み合わせると、枝ごとの既存順序を利用し、全件を再整列せず多重集合を順序付きで連結できる。
