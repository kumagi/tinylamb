# TinylambIR が今の実行器を置き換えるまでに足りないもの（2026-12-14 調べ）

対象は SQL 標準の型・関数・結合の種類すべてと、tinylamb の既存テストが使う SQL。測り方は二つ。

- **国勢調査**：`TINYLAMB_IR=jit` で既存のテスト一式（googlesql_compliance_test、query_test、relational_regression_test、sql_session_fuzzer_test、sql_function_coverage_test、late_materialization_sql_test）を流し、`TINYLAMB_IR_REASON_LOG` で文ごとに「IR が受けたか、受けなかった理由」を記録した（`~/ir-data/census.sh`、`census_report.py`、`gap_classify.py`）。
- **標準プローブ**：`ir/testdata/sql_feature_probes.sql` に型・述語・関数・集約・ウィンドウ・結合・集合演算・副問い合わせ・入れ子型・文を 1 問ずつ書き（標準の綴りと、標準にないものは GoogleSQL の綴り）、今の実行器と IR の両方で流して、受けたか・理由・結果が合うかを表にした（`ir_sql_diff_test` の `FeatureProbeCensus`、出力 `~/ir-data/probe/p5.tsv`）。

## 全体

| | 件数 | IR が全部受けた |
|---|---:|---:|
| テスト一式の SELECT（入れ子の文を含む） | 21,258 | 12,719（60%） |
| うち googlesql_compliance | 10,706 | 4,299（40%） |
| テスト一式の SELECT 以外の文（IR に来ない） | 13,723 | 0 |
| 標準プローブ | 322 | 105（今の実行器が答えるのは 274） |

この調べの途中で直したもの：FROM のない SELECT（`Values` 状態を足した）、別名つきの表を元の表名でも解決していた誤り（相関副問い合わせを無相関として扱い、**結果が違っていた**）、`CAST(2.5 AS INT64)` の丸め（IR は偶数丸め、今の実行器は 0 から遠い側）、`-(0.0)` が `0` になっていたこと。最初の調べ（s1）では IR が受けた割合は 33% だった。

## 1. 言語（IR の型と値）に要るもの

IR の値は i64 / f64 / str / date / bool だけ。受けなかった SELECT 8,539 件のうち、型に起因するものが一番多い。

| 型 | 受けなかった件数（国勢調査） | 備考 |
|---|---:|---|
| ARRAY（列・リテラル・ARRAY 副問い合わせ・UNNEST・配列関数） | 約 1,600 + UNNEST の一部 | 標準の ARRAY / UNNEST / CARDINALITY を含む |
| NULL・型付きリテラル・定数だけの式 | 2,048 | 型のない NULL、BYTES / STRUCT のリテラル、定数どうしの演算・比較 |
| STRUCT / ROW（SELECT AS STRUCT、行値の比較・IN を含む） | 約 280 | 標準の ROW 型・行値構成子 |
| 符号なし・幅つき整数（INT32 / UINT32 / UINT64 …） | 約 400 | 標準では SMALLINT / INTEGER / BIGINT の幅 |
| BYTES（BINARY / VARBINARY） | 58 列 + 関数 | |
| NUMERIC / DECIMAL(p,s) | 23 列 + CAST | プローブで読み・比較・演算・集約・ROUND がすべて未対応 |
| INTERVAL | 日付演算・EXTRACT を含め多数 | `d + INTERVAL '10' DAY` も IR に来ない |
| TIMESTAMP / DATETIME / TIME | 読めるが文字列として扱っている | EXTRACT(HOUR …)、TIMESTAMP_TRUNC など時刻の意味を使う所で落ちる |
| BOOL 列 | 今の実行器が i64 で持つため `WHERE b` が通らない | `SUM(CASE WHEN b …)` も |
| JSON | 3（テストが少ないだけ） | JSON_VALUE / JSON_QUERY / JSON_EXISTS / JSON_OBJECT / JSON_ARRAY |
| 照合順序つきの文字列 | 3 | |
| PROTO / ENUM（GoogleSQL だけ） | 25 | 標準の外 |

## 2. 関数（組み立て器と実行）に要るもの

- **数値**：MOD、DIV、LN、EXP、POWER、SQRT、FLOOR、CEIL、TRUNC、SIN / COS / TAN と逆関数・双曲線関数、LOG、LOG10、SIGN、GREATEST / LEAST、WIDTH_BUCKET（今の実行器にもない）。
- **文字列**：CHAR_LENGTH、CHARACTER_LENGTH、OCTET_LENGTH、LENGTH、TRIM / LTRIM / RTRIM、REPLACE、LPAD / RPAD、REVERSE、NORMALIZE、STRPOS、列を位置に使う SUBSTR、正規表現（REGEXP_CONTAINS / REPLACE / EXTRACT）、SPLIT、STARTS_WITH / ENDS_WITH、CONTAINS_SUBSTR、FORMAT、BYTE_LENGTH。
- **CAST**：文字列への CAST（`||` と CONCAT もこれで落ちる。139 件）、DATE / BOOL / NUMERIC / 幅つき整数 / BYTES / TIMESTAMP への CAST、SAFE_CAST。
- **条件**：NULLIF、IF、IS [NOT] DISTINCT FROM（式として）、IS TRUE / IS NOT FALSE、IFERROR / ISERROR / NULLIFERROR、SAFE_DIVIDE などの SAFE_ 系。
- **日付・時刻**：EXTRACT（TIMESTAMP / TIME から）、INTERVAL の演算、DATE - DATE、DATE_ADD / DATE_DIFF / DATE_TRUNC / TIMESTAMP_DIFF / TIMESTAMP_TRUNC、FORMAT_DATE、PARSE_DATE、DAYOFWEEK など。
- **その他**：JSON 関数、ハッシュ（FARM_FINGERPRINT）、ビット演算、IS_NAN / IS_INF、RAND / GENERATE_UUID（非決定的）、BASE64 など。
- **集約**：DISTINCT 付き（SUM / AVG DISTINCT）、COVAR / CORR / REGR_*、STRING_AGG / ARRAY_AGG（ORDER BY 付き）、LOGICAL_AND / OR、COUNTIF、ANY_VALUE、APPROX_*、PERCENTILE_CONT / DISC。
- **ウィンドウ**：ROWS / RANGE の n PRECEDING / FOLLOWING 枠（330 件で最多）、EXCLUDE、PERCENT_RANK / CUME_DIST / NTILE / FIRST_VALUE / LAST_VALUE / NTH_VALUE、LAG / LEAD の既定値、ウィンドウの中の分散・共分散・STRING_AGG・ARRAY_AGG など。

## 3. 問の形

| 形 | 件数 |
|---|---:|
| OFFSET（OFFSET … FETCH を含む） | 640 |
| UNNEST / LATERAL / TABLESAMPLE / JOIN USING の FROM | 632 |
| ORDER BY のない LIMIT | 173 |
| 集合演算：枝ごとに型が違う（暗黙の型合わせ）、INTERSECT ALL / EXCEPT ALL、CORRESPONDING、FLOAT64 列 | 159 |
| FOR UPDATE | 65 |
| WITH RECURSIVE | 51 |
| FETCH … WITH TIES | 47 |
| LIMIT 0 | 30 |
| SELECT * EXCEPT / REPLACE（GoogleSQL） | 5 |

## 4. 結合

- 交差結合と非等値結合：`ON a.k < b.k`、`ON a.k + 2 = b.k`（式どうしの等号）、`ON … OR …`。いずれも nested loop か式キーのハッシュ結合が要る（59 件 + プローブ）。
- JOIN USING / NATURAL JOIN（NATURAL は今の実行器にもない）、LATERAL、UNNEST の結合。
- 外部結合：LEFT JOIN の ON にある左表だけの条件、非等値の ON、3 表以上の RIGHT / FULL、WHERE 付きの RIGHT / FULL、FULL の ON の片側条件。

## 5. 副問い合わせ

- select リストの相関スカラー副問い合わせ、算術の中の相関スカラー（TPC-DS q6 と同じ形）、`(SELECT COUNT(*) …) > 0`。
- 式どうしで相関する EXISTS（`jl.k * 10 = pt.i`）、select リストの EXISTS。
- 量化比較 `= ANY`、`> ALL`、`< SOME`。行値の比較・IN。HAVING の中のスカラー副問い合わせ。ARRAY 副問い合わせ。

## 6. 文

IR は SELECT だけを扱う。テスト一式では INSERT 7,232、UPDATE 2,000、DELETE 768、MERGE 39 件が IR に来ない（CREATE などの DDL は対象外）。UPDATE / DELETE / MERGE / INSERT … SELECT の読む側と、表へ書く出口が言語に要る。

## 7. 今の実行器にもない SQL 標準の機能（プローブで今の実行器がエラー）

GoogleSQL のフロントエンドが受け付けない標準の綴りと、実行器に実装がないもの：

- 構文：`SUBSTRING(s FROM 2 FOR 3)`、`POSITION('a' IN s)`、`TRIM(BOTH 'x' FROM s)`、`OVERLAY(… PLACING …)`、`LIKE … ESCAPE`、`SIMILAR TO`、`LIKE_REGEX`、`BETWEEN SYMMETRIC`、`UNIQUE (subquery)`、`OVERLAPS`、`IS JSON`、`X'0A'` のバイナリリテラル、`CAST(… AS DOUBLE PRECISION / CHARACTER VARYING / TIMESTAMP WITH TIME ZONE)`、ALL / DISTINCT を省いた `UNION` / `INTERSECT` / `EXCEPT`、`CORRESPONDING`、列リスト付きの `WITH RECURSIVE r (n)`、FROM の中の `VALUES`、`UNNEST … WITH ORDINALITY`、`arr[1]`、`ROW(1, 'a')`、`JSON_OBJECT('k' VALUE v)`、集約の `FILTER (WHERE …)`、`WITHIN GROUP`（PERCENTILE_CONT / DISC、LISTAGG、仮想集合関数の RANK）、ウィンドウの `GROUPS` 枠、真偽値の集約 `EVERY` / `SOME`、`LOCALTIMESTAMP`。
- 実装：`WIDTH_BUCKET`、`CARDINALITY`、`NATURAL JOIN`、`JSON_TABLE`、TIMESTAMP と INTERVAL の `+` / `-`、STRUCT 型の列を持つ CREATE TABLE。

## 優先順位の目安（件数順）

1. 定数・NULL・リテラルの扱い（2,048）と CAST（172）：言語の追加はほぼ要らない。 → NULL、定数、符号なし整数は済み（70 §8.25）。STRUCT / ARRAY のリテラルも済み（70 §8.26）。残りは PROTO / ENUM と、INT32 などの要素を持つ配列。
2. ARRAY と UNNEST（約 2,200）：言語に配列の型と「配列を行に開く」source / 命令が要る。 → 設計は [72](72-nested-types.md)。リテラル、生成、読み出し、UNNEST は済み（70 §8.26）。配列の上の副問い合わせ、IN UNNEST も済み（70 §8.27）。残りは表の ARRAY の列、ARRAY_AGG など。
3. OFFSET / LIMIT / TIES / FOR UPDATE（約 1,000）：TopN の拡張。 → OFFSET、ORDER BY のない LIMIT、LIMIT 0 は済み（70 §8.24）。残りは FOR UPDATE、WITH TIES。
4. ウィンドウの枠と関数（686）：`win` の拡張。
5. スカラー関数（約 500）と集約（210）：関数表と AggKind の追加。
6. 型（NUMERIC、BYTES、INTERVAL、TIMESTAMP / TIME、幅つき整数、STRUCT、JSON）：言語の値の型を増やす。
7. 結合・副問い合わせ・集合演算・WITH RECURSIVE：組み立て器と、nested loop・再帰の不動点などの言語の追加。
8. DML：書き込み先を言語に足す。
9. 今の実行器にもない標準機能：フロントエンドの拡張（GoogleSQL の文法を広げるか、前処理で書き換えるか）。

## 決定（2026-12-14 朝）

1. 今の実行器でも動かない標準の書き方は、GoogleSQL の書き方に**書き換えて**受け付ける（GoogleSQL の文法そのものは広げない）。
2. TIMESTAMP / TIME / INTERVAL / NUMERIC / BYTES は IR の値の型として正式に足す（文字列や整数に載せたままにしない）。
3. GoogleSQL だけの型（PROTO / ENUM / UINT32 / INT32 など）は、12 ベンチマークスイートに要らない限り当面は対象外。12 スイートの 206 問（TPC-H 22、TPC-DS 99、ClickBench 43、JOB / STATS-CEB / H2O / LDBC-SNB / BigBench 26、Cloud BI の評価スクリプトの SQL）を調べたところ、これらの型を使う問は 0 件だったので、対象外とする。
4. DML（INSERT / UPDATE / DELETE / MERGE）を今回から IR に取り込む。

## 決定 1 の実装：標準 SQL の書き換え層（2026-12-14）

`query/standard_sql_rewrite.{hpp,cpp}` の `RewriteStandardSql`。`ParseViaSubprocess` の正規化の一番手前で呼ぶ。SQL を、連結すると元に戻る字句の列（空白・コメント・文字列はそのまま残す）に切り、規則が当てはまらなくなるまで書き換える。GoogleSQL の文はそのまま通る。

| 標準の書き方 | 書き換え後 |
|---|---|
| `SUBSTRING(s FROM a FOR n)` / `POSITION(x IN s)` | `SUBSTR(s, a, n)` / `STRPOS(s, x)` |
| `TRIM([BOTH｜LEADING｜TRAILING] [c] FROM s)` | `TRIM` / `LTRIM` / `RTRIM(s[, c])` |
| `OVERLAY(s PLACING r FROM a [FOR n])` | `CONCAT(SUBSTR …, r, SUBSTR …)` |
| `DOUBLE PRECISION`、`CHARACTER VARYING(n)`、`NATIONAL CHAR…`、`BINARY VARYING`、AS の後の `VARBINARY` / `BINARY` / `BLOB` / `CLOB` | `FLOAT64` / `STRING` / `BYTES` |
| `TIMESTAMP WITH TIME ZONE` / `WITHOUT TIME ZONE`、`TIME WITH TIME ZONE` | `TIMESTAMP` / `DATETIME` / `TIME` |
| `X'0A0B'` | `b'\x0A\x0B'` |
| `CARDINALITY`、`EVERY`、集約の `SOME` / `ANY`、`ROW(…)`、`LOCALTIMESTAMP` / `LOCALTIME` | `ARRAY_LENGTH`、`LOGICAL_AND`、`LOGICAL_OR`、`STRUCT(…)`、`CURRENT_DATETIME()` / `CURRENT_TIME()` |
| `JSON_OBJECT('k' VALUE v)` | `JSON_OBJECT('k', v)` |
| `LIKE 'p' ESCAPE 'c'`（リテラルのみ） | バックスラッシュのエスケープに直した `LIKE` |
| `SIMILAR TO 'p'`（リテラルのみ）/ `LIKE_REGEX` | `REGEXP_CONTAINS` |
| `x IS [NOT] JSON` | `SAFE.PARSE_JSON(x) IS [NOT] NULL`（x が NULL なら NULL） |
| `BETWEEN SYMMETRIC a AND b` | `BETWEEN LEAST(a, b) AND GREATEST(a, b)` |
| `(s1, e1) OVERLAPS (s2, e2)` | 標準の定義どおりの比較式（e が INTERVAL だけなら s + e） |
| ALL / DISTINCT のない `UNION` / `INTERSECT` / `EXCEPT` | `… DISTINCT`（`SELECT * EXCEPT (…)` は除く） |
| `agg(x) FILTER (WHERE c)` | `agg(IF(c, x, NULL))`、`COUNT(*)` は `COUNTIF(c)` |
| `LISTAGG(x, sep) WITHIN GROUP (ORDER BY …)` | `STRING_AGG(x, sep ORDER BY …)` |
| `WITH r (c1, …) AS (…)` | 本体の最初の SELECT の項目に別名 c1, … を付ける |
| `(VALUES (…), (…)) [AS] v (c1, …)`、文としての `VALUES` | `UNNEST([STRUCT(… AS c1, …), …])` |
| `WIDTH_BUCKET(x, lo, hi, n)` | CASE 式 |

**書き換えない**もの：素の添字 `a[n]`。GoogleSQL では OFFSET（0 始まり）、標準では 1 始まりで、意味がぶつかる。GoogleSQL のコンプライアンス試験が `a[0]` などを多く使っているので、GoogleSQL の意味を優先して残した。標準の 1 始まりを受けたい場合は別の決定が要る。

**確認**：

- プローブ（370 文）で、実行器のエラーは 49 → 16 件になった。DIFF は 0 件。
- 残る 16 件の内訳：
  - 意図したエラー 3 件：0 除算、桁あふれ、MERGE の多重一致。
  - 後回しにした 13 件：STRUCT 列の DDL、`UNIQUE`、TIMESTAMP ± INTERVAL（型の実装待ち）、`PERCENTILE_CONT` / `PERCENTILE_DISC` / 仮想集合 `RANK` の WITHIN GROUP、`GROUPS` 枠、`NATURAL JOIN`、`WITH ORDINALITY`、`CORRESPONDING`、`JSON_TABLE`、`DATE(y, m, d)`。
  - `DATE(y, m, d)` は GoogleSQL の関数で、実行器側の不足。
- リポジトリ内のテストの SQL 32,704 文に書き換えを通した。変わったのは、書き換えの試験自身と、素の UNION / INTERSECT / EXCEPT がエラーになることを期待していた `sql_statement_sweep_test` の 4 文だけだった。この 4 文は決定 1 と食い違うので、DISTINCT 版と同じ結果になることを確かめるテスト `BareSetOperationsMeanDistinct` に移した。
- googlesql_frontend_test（40）と relational_regression_test（339）は全部通った。googlesql_compliance_test、sql_function_coverage_test、query_test に残る失敗は、書き換えが文を変えないテストでのもので、以前の計測（s3）にも出ていた。
- 書き換えと無関係の誤答を 1 件見つけた。`sql_statement_sweep_test` の PinnedDumpTable で、`WITH x AS (SELECT a FROM t), y AS (SELECT a*2 AS b FROM x) SELECT * FROM y` の重複行が 1 行落ちる。
  - このブランチの土台（2b926ba8）では書き換えを外しても、IR を切っても落ちる。
  - main の新しいビルド（build-rel、build-warning-clean）では通る。
