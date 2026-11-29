# push_projection_through_aggregation

- 状態: done / 執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`(登録名
  `"push_projection_through_aggregation"`)

## 概要

`Projection(Aggregation(X))` について、集約の入力 `X` の上に「集約が必要とする
列だけを出す射影」を挟んだ `Aggregation(Projection(X))` 形を作る Rule です。
集約の前に行幅を削るのが目的で、外側の射影は元の出力を維持します。

## 変換前後の関係

`SELECT dept, SUM(salary) FROM emp GROUP BY dept` で、`emp` に無関係な幅広い
列がある例です。

```mermaid
graph TD
  subgraph before["変換前: Projection が Aggregation の上にあるだけ"]
    P1["Projection: dept, SUM(salary)"] --> A1["Aggregation: GROUP BY dept"] --> S1["Scan emp(全列)"]
  end
  subgraph after["変換後: 集約に必要な列だけ前倒し射影"]
    P2["Projection: dept, SUM(salary)"] --> A2["Aggregation: GROUP BY dept"] --> P3["Projection: dept, salary"] --> S2["Scan emp"]
  end
```

## 適用条件

パターンは `Projection(Aggregation(Any(), "agg"))` です。guard は次のとおり
です。

1. 外側の target list が空でないこと。
2. 外側の target list の**すべての出力が素の列参照**
   （`Type() == TypeTag::kColumnValue`）であること。式が一つでも混ざれば発火しません。
3. 集約 Group が自分自身でないこと（`agg_id != group`）。
4. 集約 Group 内の `kAggregation` 式が子を持ち、その子が集約 Group や
   `group` 自身でないこと（循環防止）。
5. 集約の入力 Group が本 Rule が生成した剪定射影でないこと（不動点
   ガード）。実装は
   `if (memo.Get(agg_child).tag.starts_with("proj_below_agg:")) { continue; }`
   で判定します。これがないと、既に剪定済みの集約入力を再び剪定して
   Projection をネストし、同じ変換が延々と適用されます。
6. 作る派生グループ `proj_below` / `new_agg` が特定の既存グループと
   一致しないこと（`proj_below != agg_child && proj_below != group &&
   new_agg != agg_id && new_agg != group`）。

なおループ末尾に `return` があるため、集約グループ内の最初の
`kAggregation` 代替だけが対象です。複数の集約代替がある場合も 1 形だけ
試します。

登録部のコメントに、この Rule の保守性が書かれています。

```cpp
    // push_projection_through_aggregation: Projection(Aggregate(X)) ->
    //   Aggregate(Projection(X)) when projection only references grouping
    //   keys and aggregate results. This is a conservative version that
    //   only fires when all projection targets are simple column references.
```

## 意味論的根拠と集約引数保存

条件 2 が核心です。下に置く射影は「集約への入力行から必要列を選ぶ」だけの
素の列射影でなければなりません。外側の target list に `a + b` や
`SUM(x) + 1` のような式があると、その式は集約の**結果**の上で評価されるべき
もので、集約の前(行ごと)に評価すれば値が変わります。たとえば
`SUM(salary) + 1` を集約の下に押し込めば、行ごとの `salary + 1` の合計という
別の計算になります。この Rule が作るのは「必要列だけを選ぶ素の射影」に限定
した形なので、式を含む target list では発火を禁止しています。

条件 4・5 の循環チェックを外すと自分自身を子に持つ式がメモに入り、
`Memo::AddExpression` の契約検査(CHECK 失敗)に到達します。

## 実装の詳細

集約が必要とする列(下の射影の出力)は grouping sets、集約 target list、
HAVING 述語から集めます。`*` は物理列ではないため除外します。なお
`partition_by` は `grouping_sets` が存在する段階ではパーティショニング用の
メタデータに過ぎず(`Memo::AddExpression` が旧来の `partition_by` のみの表現を
`grouping_sets` へ昇格させ、集約実装側も `partition_by` を無視するため)、
その列を下の射影へ持ち込むと集約入力が無駄に広がるため意図的に収集対象から
外しています。

```cpp
            std::unordered_set<ColumnName> needed_cols;
            const auto collect_needed = [&](const Expression& e) {
              if (!e) {
                return;
              }
              for (const auto& c : e->TouchedColumns()) {
                if (c.name != "*") {
                  needed_cols.insert(c);
                }
              }
            };
            for (const auto& g : agg.grouping_sets) {
              collect_needed(g);
            }
            for (const auto& t : agg.target_list) {
              collect_needed(t.expression);
            }
            if (agg.predicate) {
              collect_needed(*agg.predicate);
              if (*agg.predicate) {
                tag += "|having=" + (*agg.predicate)->ToString();
              }
            }
```

グルーピングキー、集約引数、HAVING が参照する列は下に残します。
HAVING にしか現れない列も落とせません。派生グループのタグには入力グループ、
両 target list、および HAVING 述語の指紋を含めます。

```cpp
            // The derived-group tag must identify the meaning, not just the
            // rule: a bare count-style tag would collide across distinct
            // (outer, aggregation) target lists over the same relations and
            // pollute one group with another site's projection.
```

タグが入力・両 target list・HAVING の意味を識別するのは、第 20 章の D1(1 グループ 1 意味)
の実践です。タグが曖昧だと、別のクエリ部位が作った「同じリレーション集合の
別の中間結果」グループに式が混入します。実際に追加される式は 3 個です。

1. `proj_below` グループに `Projection(agg_child, below_targets)`
   — 必要列だけの前倒し射影。
2. `new_agg` グループに `Aggregation(proj_below)` — 集約の target list、
   `output_schema`、`grouping_sets` を元の集約から引き継ぐ。`partition_by`
   は `grouping_sets` が空の場合のみ引き継ぎ、非空の場合は空にする。
3. `group` に `Projection(new_agg, expression.target_list)` —
   外側の射影を維持。

## 最適化効果

適用後は上図のとおり、集約に入る前に必要列だけの行幅になります。集約の
ハッシュ表とグループ化バッファのメモリ使用量は 1 行あたりの幅に比例するため、
幅の広いテーブルの GROUP BY で効果が大きい Rule です。行数は集約後も
変わりません(射影は行ごとの関数で、グルーピングキーと集約引数を落とさない
ため集約結果も不変です)。

## 関連 Rule との相互作用

- `merge_projections`: 適用後に外側射影と下流の射影が隣接すれば合成されます。

- `push_selection_through_aggregation`: フィルタを集約の下へ押し込む兄弟
  Rule です。

## 検証テスト

- `plan/cascades_test_part*.cpp` の
  `PushProjectionThroughAggregationMovesProjectionBelow` — 射影が集約の下へ
  移動した等価式が生まれることを検査します。
