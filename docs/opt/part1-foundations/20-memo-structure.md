# 第20章 Memo / Group / LogicalExpression — メモのデータ構造

- 状態: draft / 執筆基準リビジョン: `3880673` (2026-09-12)

第 1 章で示した「 Group による同値式の共有」を実現する C++ データ構造を整理します。対象は構造定義を行う `plan/cascades.hpp` と、Memo 管理の実装を担う `plan/cascades.cpp` です。

## 20-1. Memo の基本概念と C++ 実装の対応

Cascades の主要概念と、tinylamb における対応型の一覧を以下に示します。

| 概念 | C++ 型 | 定義位置 |
|---|---|---|
| グループの識別子 | `GroupId`（`size_t` の別名） | `plan/cascades.hpp` |
| グループ（等価表現の束） | `Group` 構造体 | 同上 |
| グループ内の論理式 1 件 | `LogicalExpression` 構造体 | 同上 |
| 論理演算の種類 | `LogicalOperator` 列挙型 | 同上 |
| Memo 全体（グループの管理簿） | `Memo` クラス | `plan/cascades.hpp`, `plan/cascades.cpp` |
| 一意性・非 NULL などの推論知識 | `LogicalProperties` 構造体 | `plan/cascades.hpp` |

```mermaid
graph TD
  subgraph memo["Memo（グループ配列 groups_ ＋ 索引 groups_by_key_）"]
    subgraph g0["Group {id: 0, relations: [t1, t2]}"]
      e01["LogicalExpression #0<br>kJoin, children: [4, 5]<br>predicate: t1.a = t2.b"]
      e02["LogicalExpression #1<br>kJoin, children: [5, 4]"]
    end
    subgraph g1["Group {id: 4, relations: [t1]}"]
      e10["kScan, table: t1"]
      filter1["filter（グループ所有のスキャン述語）"]
    end
    subgraph g2["Group {id: 5, relations: [t2]}"]
      e20["kScan, table: t2"]
    end
    e01 -->|"GroupId 4"| g1
    e01 -->|"GroupId 5"| g2
    e02 --> g2
    e02 --> g1
  end
```

式ノードは下位の式への生ポインタではなく、その式が属する `GroupId`
（整数添字）を保持します。このため、複数の親式が一つの Group を共有しても、
部分式を複製する必要がありません。

## 20-2. 論理識別子と演算子型

識別子と演算子の定義は以下のとおりです（`plan/cascades.hpp`）。

```cpp
using GroupId = size_t;
constexpr GroupId kInvalidGroup = static_cast<GroupId>(-1);
```

`GroupId` は `groups_` 配列へのインデックスであり、未割り当てや無効値は
`kInvalidGroup` で表されます。式を複製または移動するときは、この整数値だけを
扱います。

論理演算子の種類を表す列挙型は以下のとおりです（`plan/cascades.hpp` の `LogicalOperator`）。

```cpp
enum class LogicalOperator : uint8_t {
  kScan,
  kJoin,
  kOuterJoin,
  kCrossJoin,
  kSemiJoin,
  kAntiJoin,
  kSelection,
  kProjection,
  kAggregation,
  kSort,
  kTopN,
  kDistinct,
  kUnion,
  kUnionAll,
  kIntersect,
  kIntersectAll,
  kExcept,
  kExceptAll,
  kLimit,
  kEmpty,
  kValues,
  kDummyScan,
  kWindow,
  kUnnest,
  kRecursiveCte,
  kApply,
  kSample,
  // Opaque relational IR (outer/semi/anti joins, subqueries and CTEs). The
  // memo can cost/select it while its internal lowering remains specialized.
  kRelational,
};
```

これらは役割ごとに以下の系統に整理できます。

- **データソース**: `kScan` / `kValues` / `kDummyScan`（葉ノードであり子を持たない）
- **結合演算**: `kJoin`（内側結合）/ `kCrossJoin` / `kSemiJoin` / `kAntiJoin` / `kOuterJoin`（LEFT / RIGHT / FULL を `join_type` で区別）
- **単項の変換演算**: `kSelection` / `kProjection` / `kAggregation` / `kSort` / `kTopN` / `kDistinct` / `kLimit` / `kEmpty` / `kWindow` / `kUnnest`（子を 1 つ持つ）
- **集合演算**: `kUnion` / `kUnionAll` / `kIntersect` / `kIntersectAll` / `kExcept` / `kExceptAll`（子を 2 つ以上持つ）
- **中間表現**: `kRelational`（外部結合や CTE 等を含む未分解の関係式を包括する特殊演算子）

`kRelational` は、Cascades 内部でまだ個別の論理式へ分解されていない複雑な文構造（相関サブクエリや再帰 CTE など）を単一ノードとして内包するための不透明（opaque）な演算子です。Memo はこのノードに対してもコスト評価とプラン選択を行うことができ、実際の物理化は専用の変換パスへ委ねられます。

## 20-3. `LogicalExpression` — グループ内の式ノード

Group 内に保持される式 1 件の実体は `LogicalExpression` 構造体です（`plan/cascades.hpp`）。

```cpp
// One logical expression inside a memo group. `predicate` carries the
// Selection predicate or the Join condition; `target_list` carries the
// Projection / Aggregation outputs; the limit fields configure kLimit.
// Scans keep their filter on the owning Group (see Group::filter) so every
// alternative of the group stays semantically consistent.
struct LogicalExpression {
  LogicalOperator operation{LogicalOperator::kScan};
  std::vector<GroupId> children{};
  std::string table{};
  std::optional<Expression> predicate{std::nullopt};
  std::vector<NamedExpression> target_list{};
  std::vector<bool> sort_ascending{};
  std::vector<std::optional<bool>> sort_nulls_first{};
  std::vector<Row> values{};
  size_t limit_count{0};
  size_t limit_offset{0};
  size_t prior_limit_offset{0};
  bool with_ties{false};
  uint8_t join_type{0};
  std::shared_ptr<const SelectStatement> relational_statement{};
  Schema output_schema{};

  // Extended payload fields for Window / Grouping / Marker / Assertion:
  std::vector<Expression> partition_by{};
  std::vector<Expression> grouping_sets{};
  std::string unnest_alias{};
  std::string offset_alias{};
  std::string cte_name{};
  TableSampleMethod sample_method{TableSampleMethod::kBernoulli};
  TableSampleUnit sample_unit{TableSampleUnit::kPercent};
  Expression sample_size{};
  std::optional<Expression> sample_seed{};
  bool sample_with_weight{false};
  std::string sample_weight_alias{};
  size_t depth_limit{0};
  std::optional<RecursiveDepthSpec> depth_spec{};

  [[nodiscard]] std::string Fingerprint() const;
};
```

この構造体における重要な設計要素は以下のとおりです。

- **`children` は `GroupId` の列である**: 式の直接の子ノードは常に別のグループを指す。単項演算子であれば要素数は 1、結合であれば 2、集合演算であれば 2 以上となります。
- **`predicate` の役割の限定**: `kSelection` のフィルタ条件、または `kJoin` の結合述語を保持します。テーブルスキャンのフィルタ述語はここに格納せず、グループ自身（`Group::filter`）が所有します。
- **演算子固有フィールドの集約**: 演算子の種類ごとに構造体を派生させず、射影列リスト（`target_list`）、整列方向（`sort_ascending`）、上限行数（`limit_count`）などを単一の構造体に平坦化して保持しています。これにより、Memo 内における式の値としての移動や複製が容易になっています。
- **`Fingerprint()` による同一性判定**: 演算子種別、子の GroupId、述語、射影列、ソート方向、LIMIT パラメータなどを文字列として直列化し、式の指紋（fingerprint）を生成します。この指紋は Memo への重複登録を検知して排除するために使用されます。

## 20-4. `Group` — 等価な論理式の束と述語の管理

Group の実体は `Group` 構造体です（`plan/cascades.hpp`）。

```cpp
struct Group {
  GroupId id{kInvalidGroup};
  std::vector<std::string> relations{};
  LogicalExpressionList expressions{};
  // Single-relation conjuncts of the query predicate, applied by every scan
  // implementation of this group (D1: the group, not the expression, owns the
  // scan filter so all alternatives filter identically).
  Expression filter{};
  // Bitset over the memo-wide relation index (join-graph metadata; not design.md D5).
  uint64_t relation_mask{0};
  // Non-empty for derived root-layer groups (Selection/Projection/
  // Aggregation/Limit chains); distinguishes groups that share a relation set.
  std::string tag{};
  std::vector<ColumnName> dynamic_filter_keys{};
  std::vector<ColumnName> semi_reduction_probe_keys{};
  bool sample_barrier{false};
  bool branch_local{false};
  LogicalProperties logical_properties{};
  std::optional<size_t> logical_properties_expression_count{};
  bool logical_properties_stale{true};
  std::vector<GroupId> logical_property_dependents{};
};
```

各フィールドの設計上の意味は以下のとおりです。

- **`relations`**: このグループが参照する関係（テーブル名またはエイリアス）のリストです。ソートおよび重複排除された正規化形式で保持されます。自己結合クエリ `FROM t AS a, t AS b` の場合、参照名は `["a", "b"]` となり、同一の物理テーブルであってもエイリアス単位で区別されます。
- **`expressions`**: このグループに属する等価な `LogicalExpression` の配列です。規則の適用によって新たな等価表現が発見されるたびに、この配列へ追記されます。
- **`filter`**: このグループが単一テーブルの走査を表す場合に適用されるスキャン述語（連言）です。同じ Group に全表走査とインデックス走査が含まれていても、どの物理計画も同じフィルタを評価する必要があります。述語を Group が所有することで、アクセスパスごとの不一致や欠落を防ぎます。
- **`relation_mask`**: 参照関係の集合を 64 ビット整数で表現したビットセットです。Memo 全体の関係索引（`relation_index_`）におけるビット位置に対応します。「述語がどのテーブル間にまたがっているか」の交差判定や結合木の分割判定を、ビット演算で高速に評価するために用いられます。このため、同時に Memo 最適化の対象とできる最大テーブル数は 63 個に制限されます。
- **`tag`**: 派生グループ（derived group）を識別する補助文字列です。同一のリレーション集合を参照していても、射影後、集約後、ソート後では関係の意味論や出力スキーマが異なります。タグを付与することで、同一リレーション集合に対する別階層のグループを分離して管理します。
- **`logical_properties`**: 演算結果における一意性制約や非 NULL 制約など、論理特性の推論結果を保持します。

## 20-5. `Memo` — グループの管理構造

`Memo` クラスは、Group の配列、検索用インデックス、述語情報を一元管理します（`plan/cascades.hpp`）。

```cpp
 private:
  // ...(省略: 論理特性の再計算・依存無効化の private メソッド)...
  [[nodiscard]] static std::string GroupKey(
      const std::vector<std::string>& relations);

  std::vector<Group> groups_;
  std::unordered_map<std::string, GroupId> groups_by_key_;
  std::unordered_map<std::string, size_t> relation_index_;
  std::vector<Expression> conjuncts_;
  // ...(省略: 各フィールドの説明コメント)...
  std::vector<uint64_t> conjunct_masks_;
  std::vector<uint8_t> conjunct_root_only_;
  std::vector<GroupId> touched_groups_;
  std::unordered_map<std::string, Schema> table_schemas_;
  std::unordered_set<std::string> proven_one_to_one_;
  std::unordered_map<std::string, double> relation_rows_;
  // Parallel to groups_: 1 after join_enumeration has partitioned that group.
  std::vector<uint8_t> join_enumerated_;
  const size_t expression_cap_;
  size_t revision_{0};
  bool degraded_{false};
```

各内部メンバの役割は以下のとおりです。

- `groups_` と `groups_by_key_`: `groups_` が実体の配列であり、`groups_by_key_` が関係集合キーから `GroupId` を引くハッシュマップです。
- `relation_index_`: クエリ内の各テーブル名（エイリアス）に 0 から始まる一意のビット位置を割り当てる対応表です。
- `conjuncts_` と `conjunct_masks_`: WHERE 句から抽出された連言述語のリストと、各述語が参照するテーブル群のビットマスクです。Memo 全体でどのテーブル間に結合条件が存在するかを示す結合グラフのメタデータを構成します。
- `touched_groups_`: 探索中に新たな式が追加されたグループの記録であり、探索エンジンの作業リスト（ワークリスト）へ渡されます。
- `expression_cap_` と `degraded_`: 各グループに登録可能な式数の上限（`target.expressions.size() >= expression_cap_` でグループ単位に判定）と、上限到達による探索打ち切り（縮退）を示すフラグです。
- `proven_one_to_one_` と `relation_rows_`: 1:1 結合の証明と結合行数見積もりのキャッシュです。`join_enumerated_` はグループごとに結合列挙を実行済みかを示すフラグ、`revision_` は Memo の変更検知に使うカウンタです（第 40 章）。

### 20-5.1 初期 Memo の構築 — `Memo::TryBuild`

クエリ全体の結合グラフから Memo の初期状態を組み立てる関数が `Memo::TryBuild` です（`plan/cascades.cpp`）。

```cpp
StatusOr<GroupId> Memo::TryBuild(const std::vector<std::string>& relations,
                                 const std::vector<ConjunctInfo>& conjuncts) {
  if (relations.empty()) {
    return StatusError(StatusCode::kInvalidArgument, "empty join graph");
  }
  if (Normalize(relations).size() != relations.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "duplicate relation in join graph");
  }
  if (relations.size() >= std::numeric_limits<uint64_t>::digits) {
    return StatusError(StatusCode::kInvalidArgument,
                       "join graph is too large for enumeration");
  }
  const std::vector<std::string> normalized = Normalize(relations);
  if (relation_index_.empty()) {
    for (size_t i = 0; i < normalized.size(); ++i) {
      relation_index_.emplace(normalized[i], i);
    }
  } else {
    // Reuse the first build’s bit positions; a known subset is allowed.
    if (!std::ranges::all_of(normalized, [this](const std::string& r) {
          return relation_index_.contains(r);
        })) {
      return StatusError(StatusCode::kInvalidArgument,
                         "join graph relations differ from the existing memo");
    }
  }
  conjuncts_.clear();
  conjunct_masks_.clear();
  conjunct_root_only_.clear();
  for (const ConjunctInfo& info : conjuncts) {
    uint64_t mask = 0;
    bool outside = false;
    for (const std::string& relation : info.relations) {
      const auto found = relation_index_.find(relation);
      if (found == relation_index_.end()) {
        outside = true;
        continue;
      }
      mask |= uint64_t{1} << found->second;
    }
    // A conjunct that references something outside the join graph stays at
    // the root join (it can never be pushed below).
    conjunct_masks_.push_back(mask);
    conjunct_root_only_.push_back(outside ? 1 : 0);
    conjuncts_.push_back(info.conjunct);
  }
  return EnsureGroup(relations);
}
```

この処理は以下の順序で進行します。

1. **制約の検証**: テーブルリストが空でないこと、重複テーブル名（同名エイリアス）が存在しないこと、テーブル数が 63 以下であることを検証します。テーブル数が 64（`uint64_t` のビット幅）以上の場合は、ビットマスクによる探索管理が行えないためエラーを返し、フォールバック経路へ誘導します。
2. **関係インデックスの構築**: 正規化されたテーブル名列に対して 0 からの連続整数をビット位置として割り当てる。
3. **述語ビットマスクの算出**: 各連言述語が参照するテーブルのビットを立てて `conjunct_masks_` に記録します。サブクエリ由来などで FROM 句の外側を参照する述語は、`conjunct_root_only_` に印を付け、根の結合グループで保持します。
4. **グループの再帰生成**: `EnsureGroup(relations)` を呼び出し、初期の結合木に対応する Group 群を生成します。

### 20-5.2 グループの検索と生成 — `EnsureGroup` と `EnsureDerivedGroup`

`EnsureGroup` は、指定されたテーブル集合に対応する Group を取得または新規作成します（`plan/cascades.cpp`）。

```cpp
GroupId Memo::EnsureGroup(std::vector<std::string> relations) {
  relations = Normalize(std::move(relations));
  if (relations.empty()) {
    CHECK_MSG(false, "empty memo group");
  }
  const std::string key = GroupKey(relations);
  if (const auto found = groups_by_key_.find(key);
      found != groups_by_key_.end()) {
    return found->second;
  }

  const GroupId id = groups_.size();
  groups_by_key_.emplace(key, id);
  const uint64_t mask = RelationMask(relations);
  groups_.push_back(Group{.id = id,
                          .relations = relations,
                          .expressions = {},
                          .filter = nullptr,
                          .relation_mask = mask,
                          .tag = "",
                          .logical_properties = {}});
  if (relations.size() == 1) {
    groups_.back().filter = ScanFilterFor(groups_.back());
    AddExpression(id, LogicalExpression{.operation = LogicalOperator::kScan,
                                        .table = relations.front()});
    return id;
  }

  auto [left, right] = relations.size() > 16
                           ? GreedyConnectedSplit(*this, relations)
                           : ConnectedSplit(*this, relations);
  const GroupId left_group = EnsureGroup(std::move(left));
  const GroupId right_group = EnsureGroup(std::move(right));
  AddExpression(id, NewJoin(left_group, right_group));
  return id;
}
```

この実装における設計判断は以下のとおりです。

- **キーによる同一性の一元管理**: `GroupKey` はテーブル名一覧を決定論的な区切り文字形式で結合した文字列であり、同一のテーブル集合に対する要求は必ず同一の `GroupId` に解決されます。
- **単一テーブルにおけるスキャン述語の束縛**: 対象テーブルが 1 つである場合、そのテーブルのみを参照する述語群を `ScanFilterFor` で集約して `Group::filter` へ格納し、`kScan` 式を登録して終了します。
- **初期結合における接続性の維持**: テーブル数が 2 以上の場合はテーブル集合を 2 分割して再帰呼び出しを行います。このとき `ConnectedSplit` は、両グループ間に結合述語が存在するような分割を優先して選択します。結合条件のないクロス積を初期プランとして生成することを避けるためです。テーブル数が 16 を超える場合は、組み合わせ数の急増を避けるため、多項式時間の貪欲分割（`GreedyConnectedSplit`）へ自動的に切り替えます。

タグ付きの派生 Group を作る関数は `EnsureDerivedGroup` です（`plan/cascades.cpp`）。

```cpp
GroupId Memo::EnsureDerivedGroup(const std::vector<std::string>& relations,
                                 std::string_view tag) {
  const std::vector<std::string> normalized = Normalize(relations);
  std::string key(tag);
  key.push_back('|');
  key.append(GroupKey(normalized));
  if (const auto found = groups_by_key_.find(key);
      found != groups_by_key_.end()) {
    return found->second;
  }
  const GroupId id = groups_.size();
  groups_by_key_.emplace(std::move(key), id);
  groups_.push_back(Group{.id = id,
                          .relations = normalized,
                          .expressions = {},
                          .filter = nullptr,
                          .relation_mask = RelationMask(normalized),
                          .tag = std::string(tag),
                          .logical_properties = {}});
  return id;
}
```

検索キーは `"タグ|GroupKey"` の形式で構築されます。これにより、同一のテーブル集合を対象とする場合であっても、タグが異なれば独立した別の Group として Memo に登録されます。第 1 章で確認した射影グループ `EnsureDerivedGroup(query.from_, "projection")` は、この機構によって結合グループと分離されています。

## 20-6. 述語の配置決定 — `ScanFilterFor` と `JoinConditionFor`

分解された連言述語は、その参照先テーブルのビットマスクに応じて、スキャンフィルタまたは結合条件のいずれか一方に決定論的に配置されます。

**1. 単一テーブルに対する述語の割り当て**: 述語のマスクが Group の `relation_mask` と完全に一致する場合、その述語はテーブル走査時のスキャンフィルタ（`Group::filter`）へ格納されます（`plan/cascades.cpp` の `Memo::ScanFilterFor`）。

```cpp
Expression Memo::ScanFilterFor(const Group& group) const {
  std::vector<Expression> matching;
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) continue;
    if (conjunct_masks_[i] == group.relation_mask) {
      matching.push_back(conjuncts_[i]);
    }
  }
  if (matching.empty()) {
    return nullptr;
  }
  return CanonicalizeConjuncts(CombineConjuncts(matching));
}
```

**2. 2 つの Group にまたがる述語の割り当て**: 左右の子 Group の境界（カット）をまたぐ述語は、結合ノードの条件（`LogicalExpression::predicate`）として抽出されます（`plan/cascades.cpp` の `Memo::JoinConditionFor`）。

```cpp
Expression Memo::JoinConditionFor(const Group& left, const Group& right) const {
  const uint64_t union_mask = left.relation_mask | right.relation_mask;
  std::vector<Expression> spanning;
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) continue;
    const uint64_t mask = conjunct_masks_[i];
    if ((mask & ~union_mask) != 0) {
      continue;  // 結合外部のテーブルを参照しているため除外
    }
    if (mask == 0) {
      continue;  // テーブルを参照しない定数条件
    }
    if ((mask & ~left.relation_mask) == 0) {
      continue;
    }
    if ((mask & ~right.relation_mask) == 0) {
      continue;
    }
    spanning.push_back(conjuncts_[i]);
  }
  if (spanning.empty()) {
    return nullptr;
  }
  return CanonicalizeConjuncts(CombineConjuncts(spanning));
}
```

新たな結合式を作る際は、`LogicalExpression` を直接組み立てず、ヘルパー関数 `NewJoin` を使います（`plan/cascades.cpp`）。

```cpp
LogicalExpression Memo::NewJoin(
    GroupId left, GroupId right, const Expression& inherited_condition) const {
  LogicalExpression join{.operation = LogicalOperator::kJoin,
                         .children = {left, right}};
  const Expression condition = inherited_condition
                                   ? CanonicalizeConjuncts(inherited_condition)
                                   : JoinConditionFor(Get(left), Get(right));
  if (condition) {
    join.predicate = condition;
  }
  return join;
}
```

結合生成を `NewJoin` に統一する設計意図は、`plan/cascades.hpp` のコメントに明記されています。左右の和集合が包括し、かつ左右いずれか一方のみでは包括できない連言のみを結合条件として割り当てることで、**すべての述語が実行木の各走査経路において重複なく、ちょうど 1 回だけ評価される**ことが保証されます。

これにより、結合順序の交換規則（`join_commutativity` など）によってプラン木の構造がどのように組み替えられても、個々の規則が述語の移動処理を個別に行う必要がなくなり、述語の評価漏れや二重適用を構造的に防止できます。

```mermaid
graph TD
  subgraph q["WHERE t1.a = t2.b AND t3.c > 10"]
    c1["t1.a = t2.b(mask: {t1, t2})"]
    c2["t3.c > 10(mask: {t3})"]
  end
  subgraph root["Group {t1, t2, t3}"]
    j["kJoin children: [{t1, t2}, {t3}]<br>predicate: t1.a = t2.b(カットを跨ぐ)"]
  end
  subgraph g12["Group {t1, t2}"]
    j12["kJoin children: [{t1}, {t2}]<br>predicate: t1.a = t2.b(カットを跨ぐ)"]
  end
  subgraph g1["Group {t1}"]
    f1["kScan t1(filter: なし)"]
  end
  subgraph g2["Group {t2}"]
    f2["kScan t2（filter: なし）"]
  end
  subgraph g3["Group {t3}"]
    f3["kScan t3（filter: t3.c > 10）"]
  end
  j --> g12
  j --> g3
  j12 --> g1
  j12 --> g2
  c1 -.-> j12
  c2 -.-> f3
```

`t1.a = t2.b` は `{t1}` と `{t2}` の境界をまたぐため、図の Group `{t1, t2}` にある結合述語に
割り当てられます。根の `{t1, t2}` と `{t3}` の境界では左側だけを参照するため、
根の結合条件には含まれません。`t3.c > 10` は `{t3}` だけを参照するため、
スキャン Group の `filter` に配置されます。

外部結合には、WHERE 句の連言とは独立した生成関数 `NewOuterJoin` を使います（`plan/cascades.cpp`）。

```cpp
LogicalExpression Memo::NewOuterJoin(GroupId left, GroupId right,
                                     Expression on_condition,
                                     uint8_t join_type) {
  LogicalExpression join{.operation = LogicalOperator::kOuterJoin,
                         .children = {left, right}};
  if (on_condition) {
    join.predicate = std::move(on_condition);
  }
  join.join_type = join_type;
  return join;
}
```

この処理において重要な制約は、**WHERE 句の連言述語を ON 句の条件へ混入させない**ことです。LEFT JOIN において ON 条件は NULL 拡張の適用前に評価され、WHERE 条件は NULL 拡張の適用後に評価されるため、両者を混同するとクエリの意味論が変化します。外部結合に関する最適化規則が厳格な事前条件ガードを要求するのはこのためです。

スキャン述語の押し下げ規則（`push_selection_into_scan` など）によって既存グループのスキャン述語を更新する際は、`MergeScanFilter` を呼び出します（`plan/cascades.cpp`）。

```cpp
bool Memo::MergeScanFilter(GroupId group, const Expression& predicate) {
  Group& target = Get(group);
  if (target.sample_barrier) {
    return false;
  }
  if (target.relations.size() != 1) {
    LOG(WARN) << "MergeScanFilter: expected a single-relation group, got "
              << target.relations.size() << " (tag=" << target.tag << ")";
    return false;
  }
  const Expression next = CanonicalizeConjuncts(
      target.filter
          ? BinaryExpressionExp(target.filter, BinaryOperation::kAnd, predicate)
          : predicate);
  if ((!target.filter && !next) ||
      (target.filter && next &&
       ExpressionIdentity(target.filter) == ExpressionIdentity(next))) {
    return true;
  }
  target.filter = next;
  // Adding a predicate to the scan filter changes what this group proves
  // (IS NOT NULL / equality conjuncts); stale logical properties would keep
  // an older uniqueness or not-null verdict. Mirror AddExpression's
  // invalidation so DeriveLogicalProperties rebuilds and notifies dependents.
  target.logical_properties_expression_count.reset();
  target.logical_properties_stale = true;
  ++revision_;
  touched_groups_.push_back(group);
  DeriveLogicalProperties(group);
  return true;
}
```

まず `sample_barrier` が立っているグループや単一テーブルでないグループ（`target.relations.size() != 1`）は `false` を返して拒否します（呼び出し側は `false` を受けたら即座に中止し、フィルタ無しの `kScan` 代替式を結果グループへコピーしません）。通常の単一関係グループでは、既存の述語と引数の述語を AND 結合して正規化（`CanonicalizeConjuncts`）し、結果が変わらない場合（両方が空、または `ExpressionIdentity` が一致）は書き込みを行わず `true` を返します。この明示的な冪等チェックにより、同じ述語が繰り返し押し下げられても無駄な更新が起きません。述語が実際に変わったときは論理特性を無効化して再導出させ、リビジョンを進めて探索側へ変更を通知し、`true` を返します。

## 20-7. `AddExpression` — 不変条件の検証・重複排除・縮退制御

探索 Rule が生成した新しい論理式は、すべて `Memo::AddExpression` を介して Group に追加されます。この処理は 3 段階で構成されます（`plan/cascades.cpp`）。

**1. 演算子契約の検証**: 追加される論理式が、対象グループの制約や意味論に適合しているかを静的に検査します。代表例として `kScan` と `kJoin` の検証コードを抜粋します。

```cpp
    switch (expression.operation) {
      case LogicalOperator::kScan:
        if (expression.table.empty() || !expression.children.empty() ||
            expression.predicate ||
            (target.relations.size() == 1
                ? (target.relations.front() != expression.table &&
                    !IsSameTable(target.relations.front(), expression.table))
                : !std::ranges::all_of(
                      target.relations, [&](const std::string& rel) {
                        return IsSameTable(rel, expression.table);
                      }))) {
          CHECK_MSG(false, "scan does not belong to memo group");
        }
        break;
      case LogicalOperator::kJoin:
      {
        if (expression.children.size() == 1) {
          if (expression.children[0] == target.id) {
            CHECK_MSG(false, "logical operator references its own group");
          }
          break;
        }
        if (expression.children.size() != 2) {
          CHECK_MSG(false, "apply must have one or two child groups");
        }
        const Group& left = Get(expression.children[0]);
        const Group& right = Get(expression.children[1]);
        std::vector<std::string> intersection;
        std::ranges::set_intersection(left.relations, right.relations,
                                      std::back_inserter(intersection));
        if (!intersection.empty() ||
            UnionRelations(left.relations, right.relations) != target.relations) {
          CHECK_MSG(false, "apply children are not equivalent to group");
        }
        break;
      }
    }
```

次の不変条件を検証します。

- `kScan`: 子ノードおよび述語を持たず、参照テーブル名がグループの関係定義と一致すること。
- `kJoin`: 左右の子グループが参照する関係集合に共通部分が存在せず（交差が空）、かつ両者の和集合が対象グループの関係集合と完全に一致すること。
- 単項演算子・集約・ソート等: 述語の有無、射影出力リストの整合性、ソートキーと整列方向の要素数の一致などが確認されます。

これらの不変条件検査に抵触した場合は `CHECK_MSG` によって停止します。例外として `MergeScanFilter` は想定外のグループ形状や `sample_barrier` に対して警告のうえ `false` を返し、呼び出し側（`push_selection_into_scan` 等）がフィルタ無しスキャン代替式の追加を中止することで元の Selection に述語を残します。

**2. 指紋による重複排除**: 同一の式が既に登録されていないかを判定します。

```cpp
  // ...(省略: 重複棄却を上限チェックより前に置く理由と、Fingerprint の接頭辞による事前ふるいの説明)...
  std::optional<std::string> fingerprint;
  const bool duplicate =
      std::ranges::any_of(target.expressions, [&](const auto& existing) {
        if (existing.operation != expression.operation ||
            existing.table != expression.table ||
            existing.children != expression.children) {
          return false;
        }
        if (!fingerprint) {
          fingerprint = expression.Fingerprint();
        }
        return existing.Fingerprint() == *fingerprint;
      });
  if (!duplicate && target.expressions.size() >= expression_cap_) {
    degraded_ = true;
  }
  if (duplicate || target.expressions.size() >= expression_cap_) {
    return false;
  }
  if (target.logical_properties_expression_count != target.expressions.size()) {
    target.logical_properties_expression_count.reset();
    target.logical_properties_stale = true;
  }
  for (const GroupId child : expression.children) {
    if (child >= groups_.size() || child == group) {
      continue;
    }
    auto& dependents = groups_[child].logical_property_dependents;
    if (std::ranges::find(dependents, group) == dependents.end()) {
      dependents.push_back(group);
    }
  }
  target.expressions.PushBack(std::move(expression));
  ++revision_;
  touched_groups_.push_back(group);
  DeriveLogicalProperties(group);
  return true;
}
```

まず `operation` / `table` / `children` の接頭辞が一致しない式をふるいにかけ、残った候補に対してだけ `Fingerprint()` を `std::optional` で遅延計算します。指紋が一致する式を既に登録している場合、追加処理は `false` を返します。
左右の結合律 Rule（`join_associativity_left` と
`join_associativity_right`）が同じ結合形状を導出しても、指紋検査が重複を
除くため、式数上限を消費しません。追加が成功すると `PushBack` で登録され、
`++revision_` が探索側の変更検知に使われます。

**3. 式数上限の監視と縮退制御**: グループ内の式数が `expression_cap_`（既定値 4096、`Memo::kDefaultExpressionCap`）に達した場合、以降の式の追加を停止し、`degraded_` フラグを有効化します。探索処理全体を中断するのではなく、その時点で収集された候補群から最良のプランを選択して処理を完了します。

正常に追加された Group は `touched_groups_` に追記されます。探索エンジンは `DrainTouchedGroups()` で更新された Group を取得し、新しい式へ Rule を適用するためにワークリストへ再投入します（第 40 章）。

## 20-8. `LogicalProperties` — 論理特性の伝播と事前条件への利用

各 Group は、演算結果の行集合が満たす論理的制約を `LogicalProperties` 構造体に保持します（`plan/cascades.hpp`）。

```cpp
struct LogicalProperties {
  std::vector<std::unordered_set<std::string>> candidate_keys{};
  std::unordered_set<std::string> not_null_columns{};
  std::vector<std::unordered_set<std::string>> equivalence_classes{};
  bool max_1_row{false};

  [[nodiscard]] bool IsUniqueOn(
      const std::unordered_set<std::string>& columns) const;
  [[nodiscard]] bool HasKey(const std::string& column) const;
  [[nodiscard]] bool IsNotNull(const std::string& column) const;
  [[nodiscard]] bool AreEqual(const std::string& col_a,
                              const std::string& col_b) const;
};
```

各フィールドの定義は以下のとおりです。

- `candidate_keys`: 行を一意に特定できる列の組み合わせ（候補キー）の集合。
- `not_null_columns`: NULL 値を取り得ないことが保証されている列の集合。
- `equivalence_classes`: 等価結合条件によって互いに等しいことが確定している列の集合（同値類）。
- `max_1_row`: 演算結果の行数が最大 1 行であることを示す真偽値。

これらの特性値は、式が追加されるたびに `Memo::DeriveLogicalProperties` がボトムアップに更新します（`plan/cascades_search.cpp`）。

```cpp
    switch (expr.operation) {
      case LogicalOperator::kScan: {
        // Catalog constraints describe the scan, not every derived group
        // whose relation set happens to contain this table. Projection,
        // aggregation and NULL extension can invalidate those guarantees.
        const auto found = table_schemas_.find(expr.table);
        const Schema* schema = expr.output_schema.ColumnCount() != 0
                                   ? &expr.output_schema
                               : found != table_schemas_.end() ? &found->second
                                                               : nullptr;
        if (schema == nullptr) {
          break;
        }
        std::unordered_set<std::string> primary_key;
        for (size_t i = 0; i < schema->ColumnCount(); ++i) {
          const Column& column = schema->GetColumn(i);
          const std::string name = column.Name().schema.empty()
                                       ? expr.table + "." + column.Name().name
                                       : column.Name().ToString();
          const auto constraint = column.GetConstraint().ctype;
          if (constraint == Constraint::kPrimaryKey) {
            primary_key.insert(name);
          }
          if (constraint == Constraint::kPrimaryKey ||
              constraint == Constraint::kNotNull) {
            props.not_null_columns.insert(name);
          }
        }
        if (!primary_key.empty()) {
          props.candidate_keys.push_back(std::move(primary_key));
        }
        break;
      }
      // ...(省略: 他の演算子の伝播則)...
    }
```

単一テーブルのスキャン式（`kScan`）では、式が保持する出力スキーマ、またはカタログのスキーマから PRIMARY KEY と NOT NULL 制約だけを読み取って候補キーと非 NULL 列の初期値を設定します。UNIQUE 制約由来の単列候補キーや外部キー由来の NOT NULL 推論は行いません。結合や射影、集約のグループでは、子グループの特性と演算子の性質（集約の GROUP BY 列は出力の候補キーとなる、GROUP BY のない集約は最大 1 行となる、など）を組み合わせて新たな特性を導出します。

この推論情報は、第 2 部で詳述する削除・簡約系規則（`self_join_elimination` や `outer_to_inner_join_on_null_rejecting_filter` など）における事前条件（guard）の検証に用いられます。一意性や非 NULL 性を証明できない場合の削除を防ぎ、最適化の安全性を論理レベルで保証します。

この論理特性を条件に使うことで、一意性や非 NULL 性を証明できない場合は
簡約 Rule を適用せず、元の式を残せます。第 30 章では、Rule の適用対象を
記述する `Pattern` DSL と `Bindings` の実装を説明します。
