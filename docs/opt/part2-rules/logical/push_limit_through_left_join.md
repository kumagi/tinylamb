# push_limit_through_left_join

- 状態: done   /   執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`(`built.Add(Rule("push_limit_through_left_join", …)`)
  登録式。右側結合キーの一意性判定には `LogicalProperties::IsUniqueOn`
  (第 1 部 20 章)を使う

## 概要

`Limit` の下に LEFT OUTER JOIN があり、**右側の結合キーが右側の一意キー
(候補キー)である**とき、`count + offset` 行の Limit を左側へ押し込む Rule
です。登録前のコメント「Limit over LeftOuterJoin where right join keys form
a candidate key on the right side」が条件を一言で述べています。

## 変換前後の関係

`t1 LEFT JOIN t2 ON t1.fk = t2.id`(`t2.id` は PRIMARY KEY)で
`LIMIT 5` の例です。

```mermaid
graph TD
  subgraph before["変換前"]
    L1["Limit count=5 offset=0"] --> J1["LEFT OUTER JOIN<br>ON t1.fk = t2.id"] --> A1["t1"]
    J1 --> B1["t2(id は一意)"]
  end
  subgraph after["変換後: 全体 Limit は残し、左側に上限 5 を押し込む"]
    L2["Limit count=5 offset=0"] --> J2["LEFT OUTER JOIN"] --> LA["Limit count=5 offset=0"] --> A2["t1"]
    J2 --> B2["t2"]
  end
```

## 適用条件

LIMIT の押し込みは ON 述語の評価回数を減らします。揮発性関数を含む場合や、評価を省くとエラーが消える場合は適用しません。

パターンは `Limit(Any("input"))`、`target = kLimit` です。変換ラムダのガードは
次のとおりです。

(1) 式が `kLimit` で子を 1 個持ち、`total_limit = count + offset > 0`。
さらに順序要件のゲートがあり、順序付き Limit（`target_list`、`sort_ascending`、`sort_nulls_first` のいずれかが非空）と `WITH TIES` は弾かれる。これは本 Rule が
生成する Limit が順序情報を引き継がないためで、順序付き Limit を
 JOIN 下へ押し込むと上位で復元される順序が失われる(D5 監査表)。

```cpp
          if (expression.operation != LogicalOperator::kLimit ||
              expression.children.size() != 1) {
            return;
          }
          if (expression.with_ties || !expression.sort_ascending.empty() ||
              !expression.sort_nulls_first.empty()) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const Group& input_group = memo.Get(input_id);
          const size_t total_limit =
              expression.limit_count + expression.limit_offset;
          if (total_limit == 0) {
            return;
          }
```

(2) 入力グループに LEFT OUTER JOIN(`kOuterJoin` かつ `join_type == 0` = LEFT)
の代替があり、ON 条件を持つこと。

```cpp
            if (ojoin.operation != LogicalOperator::kOuterJoin ||
                ojoin.join_type != 0 || ojoin.children.size() != 2 ||
                !ojoin.predicate.has_value() || !*ojoin.predicate ||
                !SafeToReduceEvaluationCount(*ojoin.predicate) ||
                !ExpressionCannotThrowForPlanner(*ojoin.predicate)) {
              continue;
            }
```

(3) 左側が既に `total_limit` 以下の Limit を持てば発火しません(冪等性)。
判定は `limit_count <= total_limit` の比較だけで、`limit_count == 0`
(上限なしの意味)の Limit や Limit のオフセットは判定対象に含みません。

(4) ON 条件の等式から**右側に属する列**を集め、それが右側グループの
一意キーになっていること。

```cpp
            if (right_join_cols.empty() ||
                !memo.Get(right_id).logical_properties.IsUniqueOn(
                    right_join_cols)) {
              continue;
            }
```

(5) 派生グループ（`ojoin_limit_left:<total>:<left_id>:<right_id>:<predicate>` と `ojoin_limited_left:<total>:<left_id>:<right_id>:<predicate>`）が
循環を作る形（自分自身・入力・左側そのもの）ならスキップします。

発火しないケースには、左右いずれかが単一リレーションでない、右側キーの一意性や参照包含を証明できない、ON に等式以外の連言が混在する、等式が無い、LEFT JOIN 以外、順序付きまたは WITH TIES、左側が既に切られている、派生 Group が循環する場合があります。

## 意味論的根拠と一意キー制約

LEFT OUTER JOIN は「左側の行を 1 行も落とさず、各行につきマッチした右側の
行の数だけ(無マッチなら NULL 埋めの 1 行)出力する」演算子です。右側の
結合キーが一意なら、**各左側行につき出力は高々 1 行**になります。すると
出力の並びが左側の行の並びと 1:1 に対応するので、

> 全体の出力の先頭 `total_limit` 行は、左側の先頭 `total_limit` 行だけから
> 構成される

が言え、左側に `Limit(total_limit, 0)` を押し込んでも生存行は 1 行も失われ
ません。全体 Limit は上に残すので、オフセットと最終行数の意味も保たれます。

この条件を外したときの反例が、無効化済み Rule `push_down_limit_through_join`
の監査記録(docs/cascades_optimizer.md の D5 表)に正確に書かれています。
右キーの一意性だけでは「左側の各行のマッチ数が高々 1」ことしか言えず、
「全ての左側行がマッチする」ことは言えません。内部結合では、マッチしない
左側行が Limit の接頭辞に入っていると、押し込んだ側の出力が元のプランより
**少なく**なり、意味が変わります。LEFT JOIN では非マッチ行も NULL 埋めで
必ず 1 行出力されるため、この反例が成立せず、押し込みが許される — という
対比です。この Rule は「LEFT に限定する」ことで、証明できない前提
(referential integrity)を避ける設計ではありません。右側キーの一意性に加え、左側の非 NULL join key が右側 UNIQUE key に含まれることを `IsProvenOneToOne` で証明できる場合だけ発火します。

一意性の証明材料は `LogicalProperties`(カタログの PK / UNIQUE 制約から
派生されます。第 1 部 20 章)です。証明できない場合は発火しません。「証明
できないなら適用しない」という本プロジェクトの基本姿勢(第 1 部 60 章)の
実例です。

## 実装の詳細

右側結合キーの収集は、ON 条件を連言に分解し、等式の左右どちらかの辺が右側
グループのリレーションに属する列であるものを集めます。登録には
`InsertColumnMatcherNames` を用います。

```cpp
            std::unordered_set<std::string> right_join_cols;
            const auto& right_rels = memo.Get(right_id).relations;
            const std::vector<Expression> conjuncts =
                SplitConjuncts(*ojoin.predicate);
            right_join_cols.reserve(conjuncts.size() * 2);
            for (const auto& conjunct : conjuncts) {
              if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
                continue;
              }
              const auto& bin = conjunct->AsBinaryExpression();
              if (bin.Op() != BinaryOperation::kEquals) {
                continue;
              }
              if (bin.Left()->Type() == TypeTag::kColumnValue) {
                const auto& col = bin.Left()->AsColumnValue().GetColumnName();
                if (std::ranges::find(right_rels, col.schema) !=
                    right_rels.end()) {
                  InsertColumnMatcherNames(right_join_cols, col);
                }
              }
              if (bin.Right()->Type() == TypeTag::kColumnValue) {
                const auto& col = bin.Right()->AsColumnValue().GetColumnName();
                if (std::ranges::find(right_rels, col.schema) !=
                    right_rels.end()) {
                  InsertColumnMatcherNames(right_join_cols, col);
                }
              }
            }
```

`InsertColumnMatcherNames` は修飾名 `schema.name` と非修飾名 `name` の
**両方の綴り**を登録します（無修飾なら `name` のみ）。ON 等式に修飾名と
非修飾名が混在しても一意キー判定へ渡す列名が正規化され、`IsUniqueOn` が
同じ列を確実に認識できるためです。このヘルパー名を省くとガードの再実装が
壊れます。

集まった列に対して `IsUniqueOn` で一意性を確認したあと、左側 Limit と
書き換えた LEFT JOIN を構築し、外側グループには元と同じ count/offset の
Limit を被せます。両派生グループのタグ `ojoin_limit_left:<total>:<left_id>:<right_id>:<predicate>` と `ojoin_limited_left:<total>:<left_id>:<right_id>:<predicate>` は、`total_limit` に加えて左右の子 Group ID（`left_id`, `right_id`）と ON 述語文字列（`(*ojoin.predicate)->ToString()`）を指紋に含みます（異なる `total_limit`・左右ペア・ON 述語の押し込みが同じ派生グループに混線しないため）。
ON 条件と join_type は元の式からそのまま写されるため、NULL 補完の意味は
変わりません(`Memo::NewOuterJoin` の「WHERE の連言を ON に折り込まない」
規律はこの Rule には関係しません。条件を移動しないためです）。

## 最適化効果

- 左側の読み出しが `total_limit` 行で打ち切られ、結合の左入力が小さく
  なります。
- 全体 Limit が残るため `LIMIT/OFFSET` の意味は不変です。
- 左側がさらに結合・UNION ALL を含む場合、下位の押し込み Rule と連鎖
  できます。

## 関連 Rule との相互作用

- 無効化済み `push_down_limit_through_join` / `topn_push_through_inner_join`:
  同じ「右キー一意性」の証明で内部結合へ Limit を押す試みは、D5 監査で
  無効化されています(反例テスト `PushDownLimitThroughJoinSkipsNonUniqueJoin`,
  `TopNPushThroughInnerJoinOnForeignKey`)。本 Rule は LEFT JOIN 限定で
  同じ問題を回避します。
- `merge_limits` / `union_all_push_limit`: 押し込んだ先での Limit
  の合成・枝への再押し込み。

## 検証テスト

- `plan/cascades_test_part3.cpp` の `CascadesTest.PushLimitThroughLeftJoinRequiresContainmentProof` / `CascadesTest.PushLimitThroughLeftJoinRejectsUnprovenComparisonTypes` —
  包含・一意証明が成り立つ場合に左枝へ Limit を押し込み、型や証明が欠ける場合は押し込まないことを検証します。
- `CascadesTest.DefaultRulesIncludePredicateAndProjectionTransforms` が
  本 Rule の登録を確認します。
