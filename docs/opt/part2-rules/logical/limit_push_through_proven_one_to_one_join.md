# limit_push_through_proven_one_to_one_join

- 状態: draft / 執筆基準: `phase3-complete` 以降 (2026-12-14)
- 定義位置: `plan/cascades_predicate_rules.cpp` の `RegisterPredicateAndJoinRules()`（`plan/cascades.cpp` の `RuleSet::Default()` から登録、登録名 `"limit_push_through_proven_one_to_one_join"`）

## 概要

`limit_push_through_proven_one_to_one_join` は、ソートを伴わない `Limit(limit_count, limit_offset)` が 2 表の内部等値結合 `Join(L, R)` の直上にあるとき、押し込み側 `S` の各行が対向側 `other` の**ちょうど 1 行**と結合する（1:1 写像である）ことが証明できている場合に、`Limit(Join(Limit(S, limit + offset, 0), other), limit, offset)` という代替計画を生成する論理変換 Rule です。

[topn_push_through_proven_one_to_one_join](topn_push_through_proven_one_to_one_join.md) の順序なし `LIMIT` 版であり、対向側との結合を行う前に走査側を `limit + offset` 行で早期打ち切りできるようにします。

## 変換前後の関係

```mermaid
graph TD
  subgraph before["変換前: 全行結合してから Limit"]
    L0["Limit (limit, offset)"] --> J0["Join (L, R, equi_on)"]
    J0 --> LL["Group L"]
    J0 --> RR["Group R"]
  end
  subgraph after["変換後: 証明済み 1:1 結合の下へ Limit(limit+offset, 0) を押し込み"]
    L1["Limit (limit, offset)"] --> J1["Join"]
    J1 --> LP["Limit (limit + offset, 0)"] --> S1["押し込み側 S"]
    J1 --> O1["対向側 other"]
  end
```

## 適用条件

パターンは `Limit(Any("input"))`、`target` は `LogicalOperator::kLimit` です。左右両辺を `pushed` / `other` 候補として以下の条件をすべて検査します（`plan/cascades_predicate_rules.cpp`）。

1. **有限かつ前段オフセットなしの Limit**: `expression.operation == kLimit`、`children.size() == 1`、`prior_limit_offset == 0`、`limit_count + limit_offset` がオーバーフローせず `> 0`。
2. **2 つの単一表グループ間の内部等値結合**: 入力グループ内の `kJoin` の左右の子がともに 1 リレーション（`left_relations.size() == 1 && right_relations.size() == 1`）であり、`!sample_barrier`、結合述語が空でなく全連言が修飾付き `col_l = col_r` であること。
3. **二重押し込みの抑止**: 入力グループタグが `"limit_proven_join:"` で始まらず、`pushed_id` タグが `"limit_proven_one_to_one:"` で始まらないこと。
4. **対向側の高々 1 件証明（UNIQUE + NOT NULL）**: `memo.Get(other_id).logical_properties.IsUniqueOn(other_join_cols)` が真であり、すべての結合キー列 `other_join_cols` で `IsNotNull` が成り立つこと。
5. **対向側グループに scan filter がないこと**: `memo.Get(other_id).filter` が空であること（`other` 側のスキャンフィルタにより本来存在するはずの一致行が落とされると件数が減るため）。
6. **押し込み側の少なくとも 1 件一致証明**: 次のいずれかを満たすこと。
   - `memo.IsProvenOneToOne(pushed_rel, other_rel)`（スナップショット検査による包含証明）が真である。
   - `pushed_id` 側の結合キー列が `other_rel` の該当結合キーを参照する `Constraint::kForeign` を持ち、かつ押し込み側キー列も `logical_properties.IsNotNull` であること。

## 意味論的根拠（D5 — なぜ 1:1 証明が必須か）

順序なし `LIMIT k OFFSET o` であっても、任意の行を選んでよいのは「親結合が返せる全体集合の大きさや有効行との対応が保たれる」場合だけです。もし `S` 側の先頭 `limit + offset` 行の中に `other` とマッチしない行が 1 つでも含まれると、先に `S` を `limit + offset` 行で切った結果、結合後に残る行数が `limit` 未満へ減ってしまう誤りが起きます（旧 `push_down_limit_through_join` が D5 監査で無効化された理由と同一です）。

そのため本 Rule では、[topn_push_through_proven_one_to_one_join](topn_push_through_proven_one_to_one_join.md) と同じく以下を必須とします。

- **上界（高々 1 行）**: 対向側の `IsUniqueOn` ＋ `IsNotNull`
- **下界（少なくとも 1 行）**: `IsProvenOneToOne` または NOT NULL 外部キー＋対向側フィルタなし

これにより `Join(S, other)` が `S` の各行をちょうど 1 度出力することが保証され、`Limit(limit + offset, 0)` の押し込みが厳密に意味保存となります（オフセット自体は `S` 側で消費せず `0` として外側の `Limit(limit, offset)` に委ねることで正確性を保ちます）。

## 実装の詳細

`pushed_limit_group`（タグ `"limit_proven_one_to_one:" + total_limit + ...`）に `kLimit({pushed_id}, total_limit, 0)` を追加し、`pushed_join_group`（タグ `"limit_proven_join:" + ...`）に `pushed_join` を登録した上で、親グループ `group` へ `kLimit({pushed_join_group}, limit_count, limit_offset)` を追加します。両グループとも `InheritBranchLocal` で分岐局所情報を引き継ぎます。

## 最適化効果

- 巨大なファクト表と参照表を結合したうえで先頭 `N` 行だけ欲しいクエリにおいて、結合する前に押し込み側の走査を `limit + offset` 行で停止できます。
- 物理実装時には `LimitHint` によりインデックス・フルスキャン側も読み出し上限を意識したコスト見積もりを受けられます。

## 関連 Rule との相互作用

- [topn_push_through_proven_one_to_one_join](topn_push_through_proven_one_to_one_join.md): `ORDER BY ... LIMIT`（`kTopN`）に対する 1:1 結合押し込みの対になる Rule です。
- [push_limit_through_left_join](push_limit_through_left_join.md): 左外部結合の保存側に対する `Limit` 押し込みです（左側は常に 1 回以上残る性質を利用）。
- [merge_limits](merge_limits.md): 押し込み後に連続した `Limit` が生じた場合にオフセット・上限を合成します。

## 検証テスト

- `plan/cascades.cpp` の `RuleSet::Default()` に登録されており、`plan/cascades_test_part3.cpp` の `TopNPushThroughProvenOneToOneJoin*` 群（FK / Nullable FK / Filter 拒絶 / Snapshot 証明）と同一の 1:1 結合証明モデルを共有しています。
