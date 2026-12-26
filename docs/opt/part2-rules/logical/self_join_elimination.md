# self_join_elimination

- 状態: draft / 執筆基準リビジョン: W6-8（旧狭域版の撤去後）
- 定義位置: `plan/normalize/rbo_passes.cpp` の Stage 1b RBO パス
  `simplify_selections_and_joins`（コメント `self_join_elimination`）

## 概要

`self_join_elimination` は、同一の実表に対する INNER 自己結合
`Join(K, T AS d)` において、削除側 `d` が単一のベーススキャンであり、結合述語の
同名列等値の組が `d` 上で NULL 拒否の一意キー（単一列・複合キーのいずれも可）を
成す場合に、`d` を削除して保持側 `K` の列へ付け替える論理変換です。
保持側の関係 `k` は `K` の部分木内で同じ実表のベーススキャンから値が直接届く
必要があります（`RelationValuesDirectFromBaseScan`）。

W6-8 で、`Join(Scan, Scan)` かつ結合ノード自身がターゲットリストを持つ形だけを
扱っていた旧狭域版（左右フィルタの同値性・単一 NOT NULL キー・削除側列の非参照を
要求）を撤去しました。その形は本規則がすべて包含します。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前"]
    J1["Join: k.id = d.id AND residual"] --> A1["K (k を含む部分木)"]
    J1 --> B1["Scan T AS d (scan_filter)"]
  end
  subgraph after["変換後"]
    P2["Projection (結合が target_list を持つ場合のみ)"] --> S2["Selection: residual / scan_filter / IS NOT NULL を k へ付け替え"]
    S2 --> A2["K"]
  end
```

## 適用条件

1. 結合は述語付き INNER `kJoin` で、`sample_barrier` を持たず、述語が
   `SafePlannerExpression` を満たすこと。
2. 削除側の子が単一関係の `kScan`（`sample_barrier`・`demand_guard` なし）で、
   その `scan_filter` も安全な式であること。
3. 保持側と削除側の物理表名が一致すること（別名の除去による緩い一致ではない）。
4. 同名列の等値 `k.c = d.c` の組が、削除側のプロパティで NULL 拒否の一意キー
   （PRIMARY KEY / UNIQUE、複合可）を成すこと。キー列は反射的なスカラー等値を
   持ち（`DOUBLE` は `NaN` のため除外）、照合順序を持たないこと
   （`SelfJoinKeyColValid`）。
5. 残りの結合連言と削除側の `scan_filter` が `d` から `k` へ付け替え可能であること
   （サブクエリや、削除側の列名と衝突する未修飾列を含まない）。
6. 出力の付け替え:
   - 結合ノードがターゲットリストを持つ場合、結合自身が射影境界です。その
     ターゲットリストだけを付け替え、保持側の上に同じ出力スキーマの
     `kProjection` を置きます。
   - 持たない場合、最も近い射影境界までの祖先を `ValidateAndRemapSelfJoinAncestors`
     で検証・付け替えします（境界の外側は削除側の列を参照してはいけません）。

## 意味論的根拠

- 一意キーの等値で同じ表を結合すると、保持側の各行はキーが非 NULL のとき
  ちょうど自分自身とだけ一致します。したがって結合は「保持側の行 ∧ 削除側の
  フィルタ（同じ行に対して評価）∧ 残りの連言」に等しくなります。
- NULL キーの行は `NULL = NULL` が UNKNOWN のため一致しません。保持側でキーが
  非 NULL と証明できない列には `IS NOT NULL` を追加して行を落とします。
- 削除側のフィルタは保持側の同じ行へ付け替えて評価するため、左右のフィルタが
  異なる場合も（積として）正しく扱えます。

## 検証テスト

- `plan/cascades_test_part2.cpp`:
  `SelfJoinEliminationReplacesJoinWithSingleScan`（結合がターゲットリストを持つ形）、
  `SelfJoinEliminationRequiresProvenUniqueKey`、
  `SelfJoinEliminationRejectsNullableUniqueKey`。
- `plan/cascades_test_part3.cpp`: `SelfJoinEliminationRejectsDistinctRealTables`。
- `plan/cascades_rules_coverage_test.cpp`: `SelfJoinEliminationOnUniqueKey`。
