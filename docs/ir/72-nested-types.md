# ARRAY と STRUCT を IR の値にする

状態: **段階 1〜4 と段階 5 の一部（ARRAY_AGG、ARRAY_CONCAT_AGG、STRING_AGG、集約の DISTINCT、表から読む ARRAY(SELECT …)、ウィンドウの ARRAY_AGG・STRING_AGG、等号で相関する ARRAY(SELECT …)、集約の中の ORDER BY・LIMIT）を実装済み（2026-12-18）**。§9 の 3 点は推奨どおりに決まった。実装で設計から変えた点は §10、結果は [70 §8.26・§8.27・§8.30〜§8.37](70-pipeline-ir-v0.1.md)。

## 1. 結論

1. 型は要素やフィールドの型まで静的に持つ（`array<i64>`、`struct<a: i64, b: str>`）。
2. 値は 1 個のバイト列（**スロット形式**）にして、今の文字列レーンに載せる。ハッシュ、グループ化、結合、バッファは今の仕組みがそのまま使える。
3. フィールドを読むだけの STRUCT は、組み立てのときに列へばらす。バイト列は作らない。
4. UNNEST は新しい命令 `unnest` にする。`join.probe` と同じ「1 行から複数行」の形なので、後ろの命令は今のまま使える。
5. 配列の上の副問い合わせは、広げたあと元の行へ畳む命令 `seg.agg` で書く。結合も状態も要らない。

いま外れている文 3,088 種類（重複を除く）のうち、ARRAY・STRUCT・UNNEST などの FROM に関係するのは 1,090 種類（35%）。PROTO / ENUM を含む 84 種類は対象外なので、届く範囲は最大で約 1,000 種類になる。この数には入れ子と関係のない FROM（JOIN USING 16、TABLESAMPLE 4）も入っており、ほかの理由で外れ直す文も出るので、実際の減りはこれより小さい。

## 2. 今の実行器を調べて分かったこと

設計を左右するのは次の点。どれも実際に文を流して確かめた。

| 調べた点 | 実行器の動き | 設計への影響 |
|---|---|---|
| ARRAY の列の型 | カタログは「ARRAY」とだけ記録し、要素の型を捨てる。`ARRAY<INT64>` の列に `['a','b']` を INSERT できる | 静的に型を付けられない。§9 の決定 1 |
| STRUCT の列 | CREATE TABLE では作れない。CREATE TABLE AS だと JSON の文字列（VARCHAR）になる。`TO_JSON_STRING` は文字列としてもう一度エスケープする | 同上 |
| STRUCT の `=` | 位置で比べる。フィールド名は見ない。3 値論理（`(1,NULL) = (1,2)` は NULL、`(1,NULL) = (2,2)` は FALSE） | フィールドごとの比較に展開する |
| ARRAY の `=` | NULL どうしを等しいとみなす（`[1,NULL] = [1,2]` は FALSE、同じ `[1,2,NULL]` どうしは TRUE） | バイト列の等値と同じ |
| GROUP BY / DISTINCT | ARRAY も STRUCT も使える。NULL は 1 つの群 | 同上 |
| ORDER BY | ARRAY でも並ぶ（GoogleSQL では書けない） | §9 の決定 2 |
| UNNEST | NULL の配列と空の配列は 0 行。LEFT JOIN UNNEST は NULL を 1 行出す | `unnest {kind=inner\|left}` |
| UNNEST(ARRAY<STRUCT>) | フィールドが列になる。別名があれば、要素全体も別名で読める | `struct.get` で列にする |
| 最も外側の SELECT AS STRUCT | 普通の SELECT と同じ列を返す | 印を無視するだけで受けられる |
| ARRAY_AGG | NULL を残す。0 行なら NULL | 集約の規則 |
| ARRAY(SELECT …) | 0 行なら空の配列 | ARRAY_AGG と違う |

「普通の表でない FROM」で外れた 630 件の内訳は、UNNEST 530、LATERAL 73、JOIN USING 22、TABLESAMPLE 5。理由を分けて記録するよう組み立て器を直して数えた（3 つのテスト）。

## 3. 型

```
T ::= i64 | u64 | f64 | str | bool | date | timestamp | …   （今の ScalarType）
    | array<T>
    | struct<name: T, …>
```

- `ScalarType` に `kArray` と `kStruct` を足す。中身は別の表に 1 つずつ登録した形（`NestedShape`）へのポインタで持つ。`ScalarType` だけの型からは暗黙に変換できるようにして、型を単純な値として扱う今のコードの書き換えを減らす。
- フィールド名は型の一部だが、比較と UNION ALL では見ない。結果の名前は最初の枝のものにする。
- `[]` と `[NULL]` の要素は、実行器と同じく INT64 とする。UNION ALL や CAST で型が決まるときはそれに従う。
- 入れ子の深さは 32 まで（実行器の `kMaxArrayNestingDepth` と同じ）。超えたら外れる。
- PROTO、ENUM、JSON は含めない。要素やフィールドに 1 つでもあれば外れる。

## 4. 値の置き方

### 4.1 スロット形式

```
u32 要素数 | u32 旗（bit0: NULL の要素がある）
[ NULL のビット列、8 バイト単位 ]          旗が立つときだけ
8 バイト × 要素数                          整数レーンと f64 は値そのもの
                                           文字列レーンは u32 位置 + u32 長さ（先頭から数える）
可変長の中身                               要素の順に、すき間なく
```

- STRUCT も同じ形で、要素の代わりにフィールドを並べる。ARRAY の中の STRUCT や ARRAY は、文字列レーンの値として入る。
- NULL の要素のスロットは 0 で埋める。これで同じ値は必ず同じバイトになり、等値とハッシュはバイト列の比較で済む。
- 例外は f64（-0.0 と NaN）と NUMERIC（scale）。これらを含む型だけ、キーに使うときに正規化したバイト列を作る。出力には元の値が残る。
- 配列そのものの NULL は、今のベクタの NULL ビットで表す。
- 1 個が 4 GiB を超えたら `kTooBigData`。

### 4.2 ほかの案との比較

| 案 | 広げて足す（平均 4 / 16 要素） | 行をばらばらの順に読んで足す（4 / 16） | `a[OFFSET(k)]` | 変更の範囲 |
|---|---:|---:|---|---|
| A. スロット形式（採用） | 8.3 / 16.9 ms | 16.6 / 54.6 ms | 直接引ける | 小。今の文字列レーンに載る |
| B. 列に分解（位置の列＋要素の列、Arrow の形） | 6.1 / 11.7 ms | 9.0 / 17.0 ms | 直接引ける | 大。状態、合流、ソート、バッファのすべてが入れ子の列を扱う |
| C. 並び順を保つ符号 | 6.8 / 14.3 ms | 測っていない | 前から読む必要がある | 中 |

100 万行（要素 400 万 / 1,600 万）、INT64、1 スレッド、Ryzen 9 9950X3D、7 回の最小。配列の置き方だけを比べる小さな測定で、IR を通した時間ではない。

- B は広げる処理で 1.4 倍、行をばらばらに読む処理で 1.8〜3.2 倍速い。ただし、いまの目的は実行器の置き換えに必要な文を受けることなので、変更の小さい A から始める。
- 型と命令は置き方に依存しない。分析で配列の走査が遅いと分かったら、`scan.tlcs` から `unnest` までの間だけを B に替えられる。言語は変わらない。
- C は ORDER BY のためにしか役立たず、GoogleSQL では配列を並べ替えられない。

## 5. STRUCT を列へばらす（未実装）

段階 1 では STRUCT も必ずバイト列にした。この節は速さのための改良として残す。

組み立て器の式の値（`EV`）に「フィールドごとの値の組」を持てるようにする。

- `STRUCT(id AS x, s AS y).x` は `id` になる。命令は出ない。
- STRUCT 自体が NULL になりうる場合（CASE、外部結合）は、NULL かどうかの bool を 1 つ添える。
- `=` と `IN` はフィールドごとの `cmp` と `and` に展開する。3 値論理は今の `and` の規則と同じになる。`<` などの大小は、はじめは断る。
- 結果、配列の要素、グループのキー、バッファに出るときだけ `struct.make` でバイト列にする。

## 6. 命令

| 命令 | 意味 |
|---|---|
| `%v = array.make [%a, %b, …]` | 行ごとに配列を作る |
| `%v = struct.make [%a, %b, …]` | 行ごとに STRUCT を作る |
| `%v = struct.get %s, NAME` | フィールドを読む。NULL の STRUCT は NULL |
| `%v = array.length %a` | 要素数 |
| `%v = array.at %a, %i {base=0\|1, safe=false\|true}` | 1 要素。範囲外はエラー、`safe` なら NULL |
| `%u = unnest %s, %a {kind=inner\|left}` | `Matches`（元の行、要素の番号）。元の行の順、その中は要素の順 |
| `%v = unnest.elem %u, %a` | 要素の値。`left` で作った行は NULL |
| `%u = unnest %s, N`、`%v = unnest.elem %u, x0, …` | 配列を作らずに、N 個の要素を並べて渡す形（[70 §8.28](70-pipeline-ir-v0.1.md)） |
| `%v = unnest.offset %u` | WITH OFFSET の番号（0 から） |
| `%v = seg.agg %s, %u, %x {fn=sum\|count\|min\|max\|avg\|any}` | `%u` の行を元の行ごとに集約し、`%s` の行に並べる。行がなければ 0 行の集約の値 |
| `%v = seg.collect %s, %u, %x [order=[…]]` | 元の行ごとに配列へ集める。行がなければ空の配列 |

- 元の列を広げた行に並べるのは今の `carry`、絞り込みは今の `keep` を使う。
- `seg.*` は、1 つの元の行の要素がすべて同じ `Matches` に入っていることを前提にする。今の実装は `Matches` を途中で区切らないので満たしている。将来区切るときは、元の行の境目で区切る。
- ARRAY_CONCAT、ARRAY_REVERSE、ARRAY_TO_STRING、GENERATE_ARRAY などは、まず実行器への橋（`call {fn=sql.…}`）で受ける。
- 集約に `array_agg`、`array_concat_agg`、`elementwise_sum` / `avg` を足す。`array_agg` は要素と一緒に行の位置（§8.8）を持ち、最後に並べ直す。結果はワーカーの数によらない。

### 例

```sql
SELECT id, (SELECT SUM(e) FROM UNNEST(ai) AS e WHERE e > 1) FROM t
```

```
%s  = sel.all %b
%a  = gather (col %b, ai), %s
%u  = unnest %s, %a {kind=inner}
%e  = unnest.elem %u, %a
%u2 = keep %u, (cmp.gt %e, 1)
%e2 = carry %e, %u2
%v  = seg.agg %s, %u2, %e2 {fn=sum}          // %s の行に並ぶ
```

| SQL の形 | IR |
|---|---|
| `FROM t, UNNEST(t.a) e` | `unnest {kind=inner}` と `carry` |
| `FROM t LEFT JOIN UNNEST(t.a) e` | `unnest {kind=left}` |
| `FROM UNNEST([…])` | 1 行の `Values` から `unnest` |
| `x IN UNNEST(a)`、`= ANY` | `seg.agg {fn=any}`。NULL の規則は SQL の IN と同じ |
| `EXISTS (SELECT … FROM UNNEST(a) …)` | `seg.agg {fn=count}` が 0 より大きい |
| `ARRAY(SELECT f(e) FROM UNNEST(a) e ORDER BY …)` | `seg.collect` |
| 相関のない `ARRAY(SELECT …)` | 1 行の `array_agg`。0 行なら空の配列 |
| LATERAL（UNNEST 以外） | 今の相関副問い合わせと同じ書き換え。書けない形は外れる |

## 7. 実行器との境界

- `IrTypeOfColumn` は、要素の型まで記録された列だけを入れ子の型にする。型の分からない古い列は、これまでどおり外れる。
- 値を読むときに宣言と合わない要素に当たったら `kNotImplemented` を返し、その文を実行器に戻す（TIMESTAMP と同じ扱い）。
- 返すときは `Value::Array(要素, 要素の SQL 型)` と `Value::Struct(名前と値)` を作る。要素の型の書き方（`FLOAT64`、`STRUCT<INT64, STRING>` など）も実行器に合わせ、型名までテストで比べる。
- 入れ子の列を読むパイプラインは、はじめは行から読む（TLCS を使わない）。

## 8. 進める順

| 段階 | 内容 | 関係する外れ（件） |
|---|---|---:|
| 1 | 最も外側の SELECT AS STRUCT。型、スロット形式、リテラル、`array.make` / `struct.make`、結果への出力 | AS STRUCT 261、STRUCT などのリテラル 671、ARRAY のリテラル 約 1,200 |
| 2 | `unnest` と FROM の UNNEST（WITH OFFSET、LEFT JOIN、STRUCT の要素） | 530 |
| 3 | `seg.agg` / `seg.collect`：配列の上の副問い合わせ、IN UNNEST、ARRAY(SELECT …) | ARRAY(SELECT …) 74 と、段階 2 の一部 |
| 4 | カタログに要素の型を記録し、ARRAY の列を読む。INSERT の検査 | 読めない列の型 90 の一部 |
| 5 | `array_agg` などの集約とウィンドウ | 集約 125 の一部、ELEMENTWISE 82 |

- 件数は国勢調査 s17 の記録の数で、同じ文が 2 回記録されることがある。段階の間で重なりもある。ARRAY のリテラルは PROTO の要素（221 件）を除いた数。STRUCT などのリテラルには PROTO を含む文も入っている。
- 段階ごとに国勢調査と失敗の台帳を取る。
- 段階 4 は段階 1〜3 と独立している。決定 1 が「変えない」なら飛ばす。

**確認のしかた**

- `EngineResultsMatchWithIr` に、段階ごとの文を追加する（NULL の配列、空の配列、NULL の要素、-0.0 と NaN、STRUCT の中の ARRAY、1 行に 10 万要素）。
- スロット形式の往復と、「等しい値は同じバイト」の性質を乱数で確かめる。壊れたバイト列を読んでも範囲の外に出ないことも確かめる。
- インタプリタと 2 つのバックエンド、1 と 8 スレッドで同じ結果になること。

## 9. 決めたこと

2026-12-17 に、ユーザーが 3 点とも推奨どおりに決めた。

1. **ARRAY の列の要素の型をカタログに記録し、INSERT で検査するか。**
   - 推奨は「する」。記録しないと、表の ARRAY の列を IR で読めない。`ARRAY<INT64>` に文字列の配列が入る今の動きも直る。
   - 影響：カタログの形式が変わり、古いデータベースは開けなくなる（ADR-0011 の方針どおり）。今は通っている型違いの INSERT がエラーになる。STRUCT の列も本物の STRUCT として作れるようになる。
2. **ORDER BY に ARRAY / STRUCT を書いたとき、IR で並べるか。**
   - 推奨は「並べない」（外れて実行器に任せる）。GoogleSQL では書けない。実行器を外すときに、エラーにするかを改めて決める。
3. **値の置き方をスロット形式から始めてよいか。**
   - 推奨は「よい」。分析での配列の走査は、列に分解する案より 1.4〜3 倍遅い。必要になったら走査から `unnest` までを差し替える。

## 10. 実装で設計から変えた点

- **型の表し方**：`ScalarType` を 32 ビットに広げ、256 以上の値を入れ子の型の番号にした。形（要素やフィールドの型）はプロセスに 1 つの表に登録し、同じ型はいつも同じ番号になる。型は今までどおり `==` で比べられる値なので、既存の約 830 か所の使い方を変えずに済んだ。登録できる形は 65,536 個まで。超えた文は外れて実行器で動く。
- **作る・読む命令**：`array.make`、`struct.make`、`struct.get`、`array.length`、`array.at` は新しい命令にせず、`call {fn=array_make, ret=array<i64>}` などの関数にした。行ごとの関数なので、マスクやエラーの扱いを今の `call` と共有できる。型は検証器が調べる。新しい命令は `unnest`、`unnest.elem`、`unnest.offset` の 3 つだけ。
- **STRUCT の等値**：関数 `nested_eq`（3 値論理）にした。入れ子の値の `cmp`、`in`、並べ替え、MIN / MAX は検証器が断る。
- **STRUCT のフィールド**：`struct_get` の番号は定数そのもので書く。番号で結果の型が決まるので、パラメータは断る。
- **元の行の番号**（段階 3）：`seg.agg` は `%u` から元の行を直接たどらず、番号のベクタを受け取る。`%i = seg.id %s` が `%s` の行の番号で、`unnest` や `keep` を通るたびに `carry` で運ぶ。途中に何段はさんでも同じ命令で畳める。検証器は、`seg.id %s` から `carry` だけで来たベクタしか受け付けない。
- **`seg.agg` の関数**：`count`、`sum`、`min`、`max`、`avg`、`first`（最初の行の値）、`or`、`and`（3 値論理）。§6 の `any` は `or` にした。`seg.collect` には `distinct`、`limit`、`offset` も付く。
- **UNNEST の場所**：結合をすべて終えた根のパイプラインで広げる。ただし定数の配列が等値で結合されるとき（`t JOIN UNNEST([…]) e ON t.k = e`）は、導出表にしてハッシュ結合する。

- **カタログの要素の型**（段階 4）：列は「部分の列」の並びを持つ（ARRAY は名前のない要素の列 1 つ、STRUCT はフィールドの列）。部分の型はふつうの列と同じ属性（INT32、FLOAT32、STRING(n) など）まで持つ。INSERT・UPDATE・MERGE は要素ごとに、ふつうの列と同じ検査と変換をする。カタログの版は上げず、属性の空きビットで部分の有無を示す。古いデータベースはそのまま開け、部分のない列はこれまでどおり何でも受ける。古いプログラムは新しいカタログを開かない。
- **STRUCT の列**：CREATE TABLE で作れるようにした（§9 の決定 1 の影響どおり）。
- **CREATE TABLE AS**：選んだ列の部分を写す。値から作った ARRAY は、値の持つ要素の型の名前から部分を決める（空でない配列の名前がそろうときだけ）。値から作った STRUCT の列は型を記録しない。
- **IR で読める部分の型**：IR の型の名前がエンジンの名前と同じになる部分だけ。ARRAY<INT32>・ARRAY<FLOAT32> などは外れる。

- **ARRAY_AGG**（段階 5）：集約の種類 `array_agg` と `array_agg.ignore_nulls` にした。要素を行の順に集め、並列の範囲は順につなぐ。NULL の要素は残し、0 行なら NULL。新しい命令は足していない。
- **表から読む ARRAY(SELECT x …)**（段階 5）：相関のないものを `SELECT ARRAY_AGG(__x) FROM (SELECT x AS __x …)` に書き換え、スカラー副問い合わせと同じく 1 行の葉として結合する。0 行なら空の配列（`coalesce`）。

**まだ外れる形**

- 部分の型を記録しない列（古いデータベース、値から作った STRUCT）と、IR にない部分の型（INT32、FLOAT32、BIGNUMERIC、JSON など）。DISTINCT と ORDER BY が並ぶ集約、`LIMIT 0`、DISTINCT の引数が 2 つ以上の集約、配列の配列。相関のある ARRAY(SELECT …) のうち、等号以外で相関するもの、中に LIMIT・DISTINCT があるもの、GROUP BY・HAVING・ORDER BY に書いたもの。ARRAY(SELECT AS STRUCT …)。
- 配列の上の副問い合わせのうち、中に GROUP BY、HAVING、UNION ALL、WITH、ウィンドウがあるもの、STRING_AGG や分散などの集約、並べ替えや LIMIT のある導出表。
- WHERE に「エラーになりうる条件」と「エラーになりうる配列の副問い合わせ」が並ぶもの。
- 最も外側の FROM にある LATERAL。
- 別名のある ARRAY<STRUCT> の UNNEST への `*`。
- 名前のないフィールドを持つ STRUCT の UNNEST。
- `LEFT JOIN UNNEST` の ON に条件があるもの、UNNEST の列での IN（副問い合わせ）と外部結合。
- 要素の型が INT32、UINT32 などの配列。実行器は INT64 の配列と区別するが、IR に型がない。
- 実行時にしか中身の型が決まらない配列のうち、要素が BOOL、TIMESTAMP、DATETIME、TIME、INTERVAL のもの。
- `ORDER BY` と `PARTITION BY` に ARRAY / STRUCT を書いたもの。
