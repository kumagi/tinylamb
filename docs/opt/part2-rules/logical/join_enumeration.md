# join_enumeration

- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)
- 定義位置: `plan/cascades.cpp` の `RuleSet::Default()`（登録名 `"join_enumeration"`）

## 概要

`join_enumeration` は、Group に属する関係集合の二分割（bipartition）を生成し、`Join(左集合, 右集合)` を列挙する論理変換 Rule です。3 表以上の結合で、探索候補の大半を生成します。分割面（cut）を結合述語（連接詞）がまたがない直積分割は `CutConnected` で除外し、関係数が 16 を超える場合は候補数の急増を避けるため列挙を停止します。

## 変換前後の関係

例として、3 表 `{a, b, c}` を含む Group に対し、連接詞 `a.x = b.y`（関係 `{a, b}` を参照）のみが存在する場合を取り上げます。このとき、分割面を連接詞が跨ぐ分割のみが等価式として追加されます。

```mermaid
graph TD
  subgraph before["変換前: root Group {a, b, c} の初期式"]
    J0["Join {a} | {b,c} (初期 connected split)"] --> L0["Group {a}"]
    J0 --> R0["Group {b, c}"]
  end
  subgraph after["変換後: 生存した分割の Join が等価式として追加"]
    J1["Join {a,c} | {b} (a.x=b.y が cut を跨ぐ)"] --> AC["Group {a, c}"]
    J1 --> B["Group {b}"]
    JX["Join {a,b} | {c} — 連接詞が cut を跨がないため枝刈り"] -.-> AB["Group {a, b}"]
    JX -.-> C["Group {c}"]
  end
```

## 適用条件

パターンは `Join()`（子ノード制約なしの任意結合）です。DSLの既定引数により `Join(Any(), Any())` と等価に扱われます。ガード条件は変換ラムダの冒頭で評価されます（`plan/cascades.cpp`）。

```cpp
  const std::vector<std::string> relations = memo.Get(group).relations;
  if (relations.size() < 3 || relations.size() > kMaxJoinEnumerationRelations ||
      relations.size() >= std::numeric_limits<uint64_t>::digits) {
    // Keep the shift below well-defined even if the enumeration ceiling is
    // raised past the width of the bit mask in a future change.
    return;
  }
  if (!HasCanonicalStoredJoinPredicate(memo, expression.children[0],
                                       expression.children[1], expression)) {
    return;
  }
  if (!memo.ClaimJoinEnumeration(group)) {
    return;
  }
```

適用条件は以下の5点です。

1. **関係数が3以上**: 関係集合のサイズが2以下の場合は適用されません。2 表の左右入替は `join_commutativity` が担当します。
2. **関係数が上限以下かつ 64 ビットシフト安全範囲内**: 関係数が `kMaxJoinEnumerationRelations`（定数値 16）以下、かつ `std::numeric_limits<uint64_t>::digits` 未満である必要があります。これは、$2^{16}$ 通りを超えるマスク走査と再帰的な Group 生成、および将来の定数引き上げ時のビットシフト未定義動作を避けるためです。
3. **正規の格納結合述語を持つこと**: `HasCanonicalStoredJoinPredicate` が真である必要があります。手動構築や列リネーム等で Memo 上の正規結合述語と一致しない結合ノードに対する誤発火を抑止します。
4. **結合列挙の排他権を獲得できること**: `memo.ClaimJoinEnumeration(group)` が真を返す必要があります。同一 Group に対する他経路からの結合列挙と相互排他にするためのゲートです。
5. **有効な二分割マスク**: 分割ループ内で、最下位ビットが立っていないマスク、片側が空集合となるマスク、および非連結なマスクはスキップされます。

## 意味論的根拠と刈り込み方針

16 表上限は探索効率とメモリ消費を両立させる境界です。関係数 $N$ に対して二分割の組合せは $2^{N-1}$ 通り存在し、各分割で `EnsureGroup` が部分 Group を生成するため、16 表を超える結合では列挙を行わず、貪欲法を用いる `GreedyConnectedSplit（Memo 初期構築）` に処理を委ねます。

最下位ビットが0のマスクをスキップする処理（`(local & 1U) == 0`）は、二分割の対称性を利用した冗長性排除です。マスクとその補集合は左右を入れ替えた同一の二分割を表すため、最下位ビット（最初の関係）を常に左側に固定することで、`{a}|{b,c}` と `{b,c}|{a}` の一方のみを生成します。左右を反転させた形状は `join_commutativity` によって網羅されます。

分割面が連結かどうかの判定（`CutConnected` による枝刈り）は、探索空間の質を保つ重要な機構です（`plan/cascades.cpp`）。

```cpp
          const uint64_t within = memo.Get(group).relation_mask;
          const bool connected = memo.InducedSubgraphConnected(within);
          const bool prune_open_cuts = !memo.JoinGraphDisconnected();
```

結合グラフ全体が連結である場合、分割面を跨ぐ連接詞が存在しない分割は実質的なクロス積（直積結合）となります。このような結合順序は一般にコストが高く、最適解となる可能性が低いため列挙から除外されます。ただし、クエリ自体に結合述語が存在しない非連結グラフの場合は、枝刈りを行うと計画が生成できなくなるため、すべての二分割を網羅的に列挙します。

## 実装の詳細

二分割を列挙するメインループは以下のとおりです（`plan/cascades.cpp`）。

```cpp
          const uint64_t limit = uint64_t{1} << relations.size();
          std::vector<uint64_t> global_bit(relations.size());
          for (size_t i = 0; i < relations.size(); ++i) {
            global_bit[i] = memo.RelationMask({relations[i]});
          }
          // ...(省略: 連結性の高速枝刈り用 adjacent / locally_connected の準備)
          for (uint64_t local = 1; local + 1 < limit; ++local) {
            if ((local & 1U) == 0) {
              continue;
            }
            if (connected && (!locally_connected(local) ||
                              !locally_connected((limit - 1) & ~local))) {
              continue;
            }
            uint64_t left_global = 0;
            // ...(省略: local の各ビットを left / right へ振り分け、
            //        left_global にグローバルビットを累積)
            if (prune_open_cuts && !memo.CutConnected(left_global, within)) {
              continue;
            }
            if (connected) {
              const uint64_t right_global = within & ~left_global;
              if (!memo.InducedSubgraphConnected(left_global) ||
                  !memo.InducedSubgraphConnected(right_global)) {
                continue;
              }
            }
```

`local` の各ビットは、対応する関係を左側の子 Group に含めるかどうかを示します（`global_bit` がローカルビットからグローバルビットへの対応表です）。0（左側が空）および全ビット点灯（右側が空）を除く範囲を走査します。

`Memo::CutConnected` は、登録済みの連接詞マスク集合（`conjunct_masks_`）のうち、root-only の述語を除き、全体が `within_mask` の内側に収まった上で左側と右側の双方にまたがる述語が 1 つ以上存在するかを検査します（ハイパーエッジが `within_mask` 外のリレーションにも触れている場合、その部分結合内だけで評価・連結判定すると偽の連結になるため `(mask & ~within_mask) == 0` を要求します）。

```cpp
bool Memo::CutConnected(uint64_t left_mask, uint64_t within_mask) const {
  const uint64_t right_mask = within_mask & ~left_mask;
  if (left_mask == 0 || right_mask == 0) {
    return false;
  }
  for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    const uint64_t mask = conjunct_masks_[i];
    if ((mask & left_mask) != 0 && (mask & right_mask) != 0 &&
        (mask & ~within_mask) == 0) {
      return true;
    }
  }
  return false;
}
```

枝刈りを通過したマスクに対しては、左右の関係リストを構築して Group を確保します。

```cpp
            uint64_t left_global = 0;
            std::vector<std::string> left;
            std::vector<std::string> right;
            left.reserve(relations.size());
            right.reserve(relations.size());
            for (size_t i = 0; i < relations.size(); ++i) {
              if (((local >> i) & 1U) != 0) {
                left_global |= global_bit[i];
                left.push_back(relations[i]);
              } else {
                right.push_back(relations[i]);
              }
            }
            if (prune_open_cuts && !memo.CutConnected(left_global, within)) {
              continue;
            }
            // ...(省略: connected の場合の InducedSubgraphConnected 枝刈り)
            const GroupId left_group = memo.EnsureGroup(std::move(left));
            const GroupId right_group = memo.EnsureGroup(std::move(right));
            memo.AddExpression(group, memo.NewJoin(left_group, right_group));
```

`EnsureGroup` は関係の集合を一意キーとして Group を検索または生成するため、異なるマスクから同一の部分関係集合が得られた場合でも単一の Group に統合されます。また `NewJoin` は、左右の Group 間にまたがる連接詞を `JoinConditionFor` により自動的に結合条件として付与します（第20章 20-6節）。

## 最適化効果

`join_enumeration` を適用すると、分割面をまたぐ連言を持つすべての二分割結合式が親 Group に登録されます。1 回の適用で、左深木だけでなく右深木やブッシー木（bushy tree）も探索候補になります。そのため、結合則（associativity）を何段階も適用して同じ形を導出する必要がありません。

## 関連 Rule との相互作用

- `join_commutativity`: 左右反転の鏡像ペアを生成。メモへの登録時に指紋照合（`Expression::Fingerprint`）によって重複が排除されます。
- `join_associativity_left` / `join_associativity_right`: 部分 Group の内部で局所的な結合順序を組み替えます。`join_enumeration` が無効化された場合でも、結合則と交換則の組合せによって全順序を探索可能な冗長設計となっています。
- `GreedyConnectedSplit（Memo 初期構築）`: 16 表を超える結合において、貪欲法により初期結合順序を補正します。
- `join_to_cross_if_no_predicate`: 連接詞を持たない結合に対し、物理実装のためのCrossJoin代替式を供給します。

## 検証テスト

- `plan/cascades_test_part*.cpp`:
  - `JoinEnumerationPrunesDisconnectedBipartitions`: 連結グラフにおいて非連結な分割が枝刈りされ、非連結グラフでは網羅的に列挙されることを検証。
  - `AssociativityRulesEnumerateJoinOrdersWithoutEnumeration`: `join_enumeration` を除外した状態でも結合則により全結合順序が導出可能であることを検証。
  - `ExploreConvergesOnWideJoinGraphsWithoutPassCap`, `ExpressionCapDegradesGracefully`: 多表結合における探索収束性と式上限による縮退動作を検証。
- `plan/optimizer_test_part*.cpp`:
  - `JoinChainMatchesGoldenResultUnderRuleSubsets`: 結合順序系 Rule の一部を無効化しても最終的な出力結果が一致することを検証。
