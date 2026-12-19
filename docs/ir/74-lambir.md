# 74. LambIR — 単一の上位 IR とパス基盤（設計案）

**状態: 案（2026-12-19）**。未実装。

上位の IR は **LambIR の 1 層だけ**にする。その土台は master の `HighProgram` である。最適化はすべて LambIR のパスとして積み上げ、LLVM-IR のようにパスを足していける形にする。今は Plan、HighProgram、RelProgram（`ir/relprogram-core` ブランチ）、Low と上位の層が重なっているので、これを整理する。

## 1. 方針

**「単一」とは、命令の種類が 1 つという意味ではない。仕組みが 1 つという意味である。** 仕組みとは、値と命令の表し方、検証、書き換え、分析、パスの並びを指す。

LLVM も IR は 1 つだが、ベクタ型や intrinsic で低いレベルの処理まで同じ IR に載せている。MLIR も段階的に下ろすときに入れ替えるのは命令の集合（dialect）だけで、仕組みは変えない。LambIR でも、関係演算からパイプライン、圧縮列までの段階を**同じ IR の中の命令の種類**として表す。別々のデータ構造にはしない。

```
Statement IR ─→ Cascades（memo、コストで候補を探す）
                  │ 物理プラン（Plan）
                  ↓ ImportLamb … Plan を読むのはここだけ。ここで捨てる
┌──────────────────── LambIR（1 つの仕組み） ────────────────────┐
│ 関係の命令   scan / filter / map / join / reduce / window / …   │
│   ↓ パス（重複したフィルタ、上限の押し込み、RPT の配置、…）     │
│   ↓ ステージ分け（命令の種類を下ろすパス）                      │
│ ステージの命令  sel / vec / gather / join.probe / agg.upsert / … │
│   ↓ パス（融合、選択の表し方、状態の型、…）                     │
│ 圧縮列の命令    For / Dict / Rle / … への述語と集約の押し込み    │
└───────────────────────────────────────────────────────────────┘
   ↓ 出口 1: PipelineGraph（実行時のオブジェクト。最適化しない）
   ↓ 出口 2: コード生成（Low → LLVM ORC。最適化しない）
```

### 1.1 境界を残す箇所と、その理由

上の図で LambIR の外に残す境界は 3 つだけである。どれも LambIR とは作るものの性質が違う。

| 境界 | 理由 |
|---|---|
| Cascades の memo → LambIR | memo は「同じ結果になる候補の集合」をコストで探すためのデータ構造で、LambIR は「決まった 1 本のプログラム」をその場で書き換えるものである。LambIR を e-graph にすれば一体にできるが、それは別の判断として扱う |
| LambIR → PipelineGraph | PipelineGraph は状態を持つシンク、メモリの割り当て、スピルを抱えた実行時のオブジェクトである。LLVM でいえば機械語の側に当たる |
| LambIR → Low → LLVM | LLVM IR は出力先である。Low は LLVM の版の違いを吸収し、インタプリタでも動かせるようにするための、コード生成の内部の形として残す（[80](80-low-spec-v0.1.md)）。**Low には最適化のルールを足さない**（[00](00-index.md) の「Low は生成しながら畳み込む＋DCE だけ」をそのまま守る） |

### 1.2 なくす重なり

| 重なり | 今の状態 | 一本化した後 |
|---|---|---|
| Plan が取り込みの後も読まれている | `PipelineLowering::Bind` が `ExtractRptForwardPlan(plan)`、`EstimatePlanMemoryBytes`、`IsKnownZeroRowPlan` を、`BindOutput` が `ChildOrderedOnAllColumns(plan)` を直接読む（[high_ir.cpp](../../executor/high_ir.cpp)） | 必要な情報は `ImportLamb` で命令に写す。それより後で Plan を読まない |
| 上位 IR が 2 つある | master の `HighProgram`（関係の命令。PipelineGraph へ下ろす）と、ブランチの `RelProgram`（`ir/rel_program.hpp`。ステージの命令。インタプリタ・JIT で動かす） | `HighProgram` を LambIR の土台にする。`RelProgram` の命令はステージの命令の種類として LambIR に移す（6 章） |
| High と Low、圧縮列の層とパイプラインの層を別の IR として設計している | [00](00-index.md)、[40](40-high-spec-v0.1.md)、[50](50-pipeline-layer.md)、[70](70-pipeline-ir-v0.1.md) | 圧縮列とパイプラインは LambIR の命令の種類にする。Low は出口の内部の形にする |

master は [73](73-execution-contract.md) で「別ブランチの SQL ビルダー、インタプリタ、JIT への切り替えは設けない」と決めている。AGENTS.md の「一つの正規経路」もある。ブランチの実行経路を master に並べて置くことはしない。

## 2. 現状

### 2.1 HighProgram

LambIR の土台になる `HighProgram` は、SELECT のすべての経路で作られる。

- 通常のクエリ: `PipelineLowering::Lower` → `Bind` → `LowerHigh`（[high_ir.cpp](../../executor/high_ir.cpp)）
- 集約: `TryLowerGroupedStatementToPipeline` → `PipelineLowering::Bind` → `LowerHigh`（[grouped_pipeline_lowering.cpp](../../query/grouped_pipeline_lowering.cpp)）
- 副問い合わせ・CTE の領域: 領域のバインダーが `ImportHigh` を呼ぶ（[sql_engine.cpp](../../query/sql_engine.cpp)）
- 文: [sql_engine_statements.cpp](../../query/sql_engine_statements.cpp) で `LowerHigh`

ただし、パスを積み上げていける形にはなっていない。

| 問題 | 箇所 |
|---|---|
| パスは 2 本だけで、コンストラクタに直接書かれている（`EliminateRedundantFilters`、`AnalyzeLiveness`）。パスを登録する場所も、パスの順序を決める場所もない | [high_program.cpp](../../executor/detail/high_program.cpp) |
| 構築後は書き換えられない。`nodes_` は private で、外には `std::span<const Node>` しか出していない | [high_program.hpp](../../executor/detail/high_program.hpp) |
| 命令は約 50 個のフィールドを持つ 1 つの構造体（`Node`）で、命令の種類ごとに使うフィールドが違う。値は「命令番号」だけで、関係（行の集まり）以外の型を表せない | 同上 |
| 書き換えが lowering の中にある。`TryPushSelectionRankingLimit`、`TryPushTopNHintToGroupAgg`、`TryBuildSplitVectorScan` は、下ろし終えた `PipelineGraph` を `FindUpstreamSink` と `TraceColumnThroughOperators` で後ろ向きにたどり、High IR の入力辺を見れば分かる事実を導き直している | [pipeline_lowering.cpp](../../executor/pipeline_lowering.cpp) |
| RPT の受け渡しは、lowering 中にグローバルな `g_rpt_tracker` で葉のソースを集めて結んでいる | `HighLowering::LowerHigh` |

### 2.2 RelProgram（ブランチ）

`ir/relprogram-core` の `ir/` はテストを除いて約 1.9 万行ある。

- `rel_program.*`: ステージの命令。値の種類（`ValueKind`: `kBlock`、`kEncCol`、`kSel`、`kVec`、`kCodes`、`kHash`、`kMatches`、`kGroupIds`、`kRF`）と状態の種類（`StateKind`: 結合表、集約表、TopN、バッファ、ソートなど）を持つ。命令は `sel.*`、`filter.*`、`gather`、算術、`join.build` / `join.probe`、`agg.upsert` / `agg.update`、`seg.*`、`unnest`、`win`、`stage`、`call` など
- `interpreter.*`: RelProgram のインタプリタ
- `exec/compiled_program.*`、`exec/runtime.*`: コンパイルしたプログラムの実行と実行時の部品
- `low/`: Low IR（`low_ir.*`）、RelProgram からの下ろし方（`lower.*`）、LLVM の出口（`llvm_backend.*`）
- `segment.*`、`nested.*`、`ordered_agg.*`: 区間ごとの集約、入れ子の型、順序付きの集約

RelProgram は HighProgram と同じ段にある IR ではない。**HighProgram より 1 段低い「ステージの中」の IR** である。そのため一本化は「どちらかを捨てる」ことではなく、「HighProgram の中で関係の命令からステージの命令へ下ろせるようにし、RelProgram の命令をその種類として移す」ことになる。

## 3. 役割分担

同じ書き換えを二か所に書かない。次の基準で置き場所を決める。

| 層 | 決め手 | 例 |
|---|---|---|
| Cascades（`plan/cascades*.cpp`、`implementation_rules.cpp`） | 統計とコストモデルが要る。複数の候補から選ぶ | 結合順、ハッシュかマージか、索引を使うか、述語を結合の下へ押すか |
| LambIR のパス | 物理演算子が決まった後でしか分からない事実で決まり、どの候補でも得になるか損をしない。列の幅、列の生存、順序、入力辺の形、状態にできること、圧縮の形 | 重複したフィルタの除去、列の生存、順位の上限をウィンドウへ、TopN の上限を集約へ、ベクトルの範囲をスキャンへ、RPT の配置、ステージ分けと融合、圧縮列への述語の押し込み |
| 出口（PipelineGraph、Low） | 1 命令を実行時の部品やコードへ機械的に対応させるだけ。判断はしない | `reduce` → `OocGroupAggSink`、ステージの命令の列 → Low の関数 |

パスを足す前に、Cascades の規則に同じものがないかを確かめる。コストに依存するものは Cascades に書く。

## 4. 仕組み

### 4.1 値と命令

今の `Node` は関係の命令にしか使えない。ステージの命令（RelProgram の命令）を載せるには、型の付いた値と、命令の汎用の形が要る。

```cpp
// 値: 命令の結果。型で段を区別する
enum class LambType : uint8_t {
  kRelation,                      // 関係（今の HighProgram の値）
  kBlock, kSel, kVec, kCodes,     // ステージの値（RelProgram の ValueKind）
  kHash, kMatches, kGroupIds, kRF,
  kEncCol,                        // 圧縮列（40 の部品の木）
  kState,                         // 結合表・集約表など（RelProgram の StateKind）
};
struct LambValue { uint32_t op; uint16_t result; };

struct LambOp {
  LambOpcode opcode;                  // 関係・ステージ・圧縮列の命令を 1 つの列挙に
  std::vector<LambValue> operands;
  std::vector<LambType> results;
  LambAttrs attrs;                    // 命令の種類ごとの中身（std::variant）
  std::vector<LambRegion> regions;    // 副問い合わせ・再帰 CTE・ステージの本体
};
```

- **命令の種類ごとの中身は `std::variant` に分ける。** 今の `Node` のフィールドは、命令の種類ごとの構造体へ振り分ける。
- **領域（region）で段を入れ子にする。** 今の HighProgram はすでに副問い合わせと再帰 CTE を領域として持っている（`HighRegion`）。ステージも、ステージ分けのパスが作る `stage` 命令の領域として表す。中にはステージの命令が並ぶ。
- 関係の命令の値は今と同じく「命令番号と出力の位置」で、列ごとの生存などの情報もそのまま持つ。

### 4.2 検証

コンストラクタの検査（入力が使用より前にあること、オペランドの数、`BindOperands`、集約状態の束縛）を `VerifyLamb` として取り出す。命令の種類ごとの検査は、命令の種類ごとの構造体に持たせる。ブランチの RelProgram の検証も、ステージの命令の検査としてここに移す。

- 失敗のメッセージには、どのパスの後で壊れたかを入れる（`"LambIR %3 filter after RankingLimit: ..."`）。
- 本番でもパイプラインの最後に 1 回検証する。各パスの後の検証は、テストとデバッグビルドで行う。どちらも環境変数は足さず、ビルドの種類で切り替える。

### 4.3 編集

`LambProgram`（今の `HighProgram`）は不変のまま残し、書き換えには `LambEditor` を使う。

```cpp
class LambEditor {
 public:
  explicit LambEditor(LambProgram program);
  [[nodiscard]] const LambOp& Op(uint32_t id) const;
  [[nodiscard]] const std::vector<uint32_t>& Users(LambValue v) const;  // def-use
  LambOp& Mutable(uint32_t id);
  uint32_t InsertAfter(LambValue producer, LambOp op);  // 利用者を付け替える
  void ReplaceAllUses(LambValue from, LambValue to);
  void Erase(uint32_t id);
  [[nodiscard]] StatusOr<LambProgram> Finish(std::string_view pass);  // 番号の振り直しと検証
};
```

- 編集中は番号が後ろ順でなくてもよい。`Finish` で後ろ順（postorder）に並べ直し、オペランド、状態の参照（`HighState`）、行対応（`HighRows`）、領域の `caller` / `begin` / `root` を付け替える。
- 編集の回数を記録する（`revision`）。分析の使い回しに使う。

### 4.4 分析

分析は `LambAnalyses` が持ち、`revision` が変わったものだけを計算し直す。パスは壊さない分析を宣言する（LLVM の `PreservedAnalyses` に当たる）。

| 分析 | 今の場所 | 移した後 |
|---|---|---|
| 利用者（def-use） | なし | `LambEditor` が持つ |
| 列の生存（`live`、`required`、`last_use`、`projection`、`repeat`） | `AnalyzeLiveness`（コンストラクタ） | 分析にする。出口が必要とするので、パイプラインの最後に必ず計算する |
| 成り立つ述語 | `EliminateRedundantFilters` の中の `guaranteed` | 分析 `FilterFacts` と、それを使うパス `RedundantFilter` に分ける |
| 順序 | Plan の `ChildOrderedOnAllColumns` / `ChildHasAnyOrder` | 順序の性質を下から上へ伝える分析 `OrderFacts`。初期値は `ImportLamb` が写す |
| メモリと行数の見積り | Plan の `EstimatePlanMemoryBytes` など | `ImportLamb` が各命令に写し（`working_set_bytes` はすでにある）、分析 `MemoryEstimate` が集計する |
| 結果が 0 行と分かっている | Plan の `IsKnownZeroRowPlan` | 分析 `KnownEmpty` |

### 4.5 パス

```cpp
struct LambPassContext {
  const LambPassOptions& options;  // 並列度、文の種類、state_plan の有無など
  LambAnalyses& analyses;
};
class LambPass {
 public:
  virtual ~LambPass() = default;
  [[nodiscard]] virtual std::string_view Name() const = 0;
  // true: 書き換えた。false: 何もしなかった（分析はすべて保たれる）
  [[nodiscard]] virtual StatusOr<bool> Run(LambEditor&, LambPassContext&) = 0;
  [[nodiscard]] virtual LambAnalysisSet Preserves() const { return {}; }
};
```

- パスの並びは 1 か所（`DefaultLambPipeline()`）にだけ書く。登録表や環境変数で並びを変える仕組みは作らない。
- 並びの中のパスはすべて既定で有効にする（AGENTS.md: 既定で無効の機能を足さない）。無効化できるのは、今すでに環境変数があるものだけにする（`TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN`、`TINYLAMB_DISABLE_RPT`、`TINYLAMB_DISABLE_RPT_BACKWARD`）。
- 収束するまで繰り返す組には、回数の上限を置く。
- 領域（副問い合わせ、ステージ）の中にも同じパイプラインを回す。パスは、どの段の命令を扱うかを宣言する。

### 4.6 局所的な書き換え規則

書き換えの多くは「ある命令とその入力の形」を見るだけである。このような書き換えは規則として書き、1 本のパス `LocalRewrite` がまとめて回す（MLIR の greedy rewrite や LLVM の InstCombine に当たる）。[40](40-high-spec-v0.1.md) 5 章の圧縮列の書き換え規則も、この形で書く。

```cpp
struct LambRule {
  std::string_view name;
  LambOpcode root;  // この種類の命令から照合を始める
  // 書き換えたら true。照合と書き換えを分けない（照合の結果を作り直さないため）
  bool (*apply)(LambEditor&, uint32_t id, LambPassContext&);
};
```

- 書き換えた命令の利用者と入力を作業リストに戻し、作業リストが空になるまで回す。
- 規則が 3 本以上になってから作る。それまでは普通のパスとして書く。

### 4.7 パスから出口への伝え方

パスは結果を命令の属性に書き、出口はそれを読むだけにする。出口が `PipelineGraph` を後ろ向きにたどって判断することはやめる。

| 属性（案） | 書くパス | 読む出口 |
|---|---|---|
| `window` の `ranking_limit: optional<{slot, limit}>` | `RankingLimit` | `OocWindowSink::TryEnableRankingLimit` |
| `reduce` の `topk_hint: optional<TopKHint>` | `TopNIntoReduce` | `OocGroupAggSink::SetTopKHint` |
| `scan` の `vector_range: optional<CosineRangeFilter>` | `VectorRangeIntoScan` | `FullScan::SetVectorRangeFilter` |
| 受け渡しの命令（`rf.build` / `rf.apply`） | `RptTransfer` | 今の `LowerHigh` の RPT 部分（`g_rpt_tracker` はなくす） |

## 5. 関係の段のパス（lowering と Plan から移すもの）

| 今の場所 | パス | 照合する形 | 注意 |
|---|---|---|---|
| `EliminateRedundantFilters`（コンストラクタ） | `RedundantFilter` | `filter` の連言のうち、入力で成り立つもの | 今の条件をそのまま移す（揮発性の呼び出し、パラメータ、`predicate_enforced`） |
| `AnalyzeLiveness`（コンストラクタ） | 分析 | — | パイプラインの最後に必ず計算する |
| `TryPushSelectionRankingLimit` | `RankingLimit` | `filter(順位列 ≤ / < / = 定数)` ← 多重度を保つ `map` / `alias` ← `window` | 間に別の述語や計算する射影があれば適用しない（同順位の組を丸ごと捨てるため） |
| `TryPushTopNHintToGroupAgg` | `TopNIntoReduce` | `topn` ← `map` / `alias` ← `reduce` | WITH TIES、HAVING、すでに上限があるもの、グループキーのないものは対象外 |
| `TryBuildSplitVectorScan` | `VectorRangeIntoScan` | `filter(コサイン距離の範囲)` ← `alias` ← `scan` | `filter` は残す。`state_plan` でパラメータを含む述語は対象外（プランキャッシュの再利用で値が変わる） |
| `BindOutput` の `ChildOrderedOnAllColumns(plan)` | 規則 `DistinctToUniqueAdjacent` | `distinct` の入力が全列で順序付き | `OrderFacts` を使う。照合順序が一致する場合だけ |
| `Bind` の `ExtractRptForwardPlan(plan)` | `RptTransfer` | 結合の命令とキーの辺 | 最も大きい。結合グラフを LambIR から作り直す |

## 6. ステージと圧縮列の段（ブランチから移すもの）

| ブランチの部品 | LambIR での扱い |
|---|---|
| `RelProgram` の値と命令 | ステージの値の型（4.1）とステージの命令の種類。`stage` 命令の領域の中に置く |
| RelProgram の組み立て（物理プラン → RelProgram） | パス `StageFormation`。関係の命令を、ステージの命令を持つ `stage` 命令へ下ろす。今の PipelineGraph のステージ分け（`pipeline_lowering.cpp`）と同じ規則で切る。切り方を 2 通り持たない |
| RelProgram の検証 | `VerifyLamb` のステージの命令の検査 |
| `interpreter.*` | 移さない。ステージは、PipelineGraph の部品（Proxy）か、コード生成で動かす。インタプリタを残すなら Low のインタプリタ（[80](80-low-spec-v0.1.md)）の 1 つにする |
| `low/`、`exec/compiled_program.*`、`exec/runtime.*` | 出口 2（コード生成）。ステージの領域を Low に下ろし、LLVM でコンパイルして PipelineGraph のステージに差し込む |
| `segment.*`、`nested.*`、`ordered_agg.*` | ステージの命令とその実行時の部品。master にすでに同じものがあれば master のものを使う（70 §8.38 と同じ扱い） |
| 圧縮列の部品の木（[40](40-high-spec-v0.1.md)） | `kEncCol` の値と圧縮列の命令。書き換え規則は `LocalRewrite` の規則として書く |

移すときは、master の実行エンジンの部品を置き換える分だけを移す（一つ入れたら一つ消す）。ブランチの 1.9 万行をそのまま足すと、コード量の上限（25 万〜30 万行）を超える。

## 7. 正しさの規約

パスは AGENTS.md 2.2 の 2 項（不完全な最適化の禁止）に従う。特に次を守る。

- NULL と 3 値論理、`NaN` と `-0.0`、照合順序（`und:ci`）、符号の有無。
- 揮発性の呼び出しと、エラーが起きる順序・短絡評価の順序を変えない。式を消してよいのは、エラーを出し得ないと分かる場合だけである（`map` の `projection` の扱いと同じ）。
- `ORDER BY` の同順位、外部結合の NULL 拒否。
- プランキャッシュ: パスの判断はパラメータの値に依存してはならない。依存する場合は `ContainsParameterSlot` で適用をやめる。計測した物理的な並び（`LayoutGeneration`）にも依存しない。
- OOC: ステージの命令が作る状態は `QueryMemoryGrant` の下で数え、`SpillStore` でスピルできること（AGENTS.md 3 章 10 項）。
- パスは決定的にする（同じ入力から同じ出力）。

## 8. テスト

- パスごとに、手で組んだ LambIR を入力にした単体テストを置く（[high_ir_test.cpp](../../executor/high_ir_test.cpp) の書き方に合わせる）。適用する形と、適用しない形（境界の条件）の両方を書く。
- テストでは各パスの後に `VerifyLamb` を回す。
- EXPLAIN の `column_flow`（今の `HighProgram::Explain`）に、適用したパスの名前を出す。
- 書き換えを移した後は、SQL の結果が変わらないことを SQL オラクルファザーと `sql_ooc_fuzzer` で確かめる。コード生成の出口は `expression/differential_test.cpp` と同じく、出口なしの実行と比べる。

## 9. コード量と規約

- 一つ入れたら一つ消す。移した書き換えは、同じコミットで `pipeline_lowering.cpp` から消す。
- 新しい環境変数は足さない。
- 1 コミットに 1 つの意図（パス 1 本の移動ごとに 1 コミット）。
- `executor/detail/` に置く（`tinylamb_executor` の層）。Plan に依存するのは `ImportLamb` だけにする。
- 名前の変更（`HighProgram` → `LambProgram` など）は、中身の変更とは別のコミットにする。

## 10. 進める順

| 段階 | 内容 | 完了の条件 |
|---|---|---|
| P0 | 今の `Node` のまま、`VerifyLamb` の取り出し、`LambEditor`、`LambAnalyses`、`RunLambPipeline` を作る。コンストラクタの 2 本をパイプラインへ移す | 挙動が変わらない。既存のテストがすべて通る |
| P1 | `RankingLimit`、`TopNIntoReduce`、`VectorRangeIntoScan` を移す（1 本 1 コミット） | `pipeline_lowering.cpp` から `FindUpstreamSink` と `TraceColumnThroughOperators` による判断がなくなる |
| P2 | `OrderFacts`、`MemoryEstimate`、`RptTransfer` を LambIR の上に作る | `ImportLamb` より後で Plan を読まない。`g_rpt_tracker` がなくなる |
| P3 | 命令を汎用の形（4.1 の `LambOp` と型の付いた値）に変える | `Node` の大きな構造体がなくなる。挙動は変わらない |
| P4 | ステージの値と命令、`StageFormation` を入れる。PipelineGraph へはステージの領域から下ろす | ステージ分けの規則が 1 か所になる |
| P5 | ブランチのコード生成（`low/`、`exec/`）を出口 2 として移す | ブランチの実行経路を消せる。`ir/relprogram-core` を閉じる |
| P6 | 圧縮列の値と命令、[40](40-high-spec-v0.1.md) の書き換え規則を入れる | — |

P0〜P2 は今の HighProgram のままでも価値がある。P3 は、ステージの命令を載せる前に必ず済ませる。

## 11. 未決事項

1. **物理演算子の命令。** `merge_join`、`band_join`、`zigzag_join`、`index_skip_scan` などは残す。LambIR は物理プランの後に置く層だからである。「結合ならどれでも」の規則は `IsJoin(op)` のような補助関数で書く。
2. **領域をまたぐ最適化。** 相関副問い合わせの本体を呼び出し側と合わせて最適化するかは決めていない。
3. **Low を残すか。** ステージの領域から LLVM IR を直接出せば Low はいらない。Low を残す理由（LLVM の版の吸収、インタプリタ）が今も成り立つかを P5 の前に確かめる。
4. **パスにかかる時間。** プランキャッシュが `PipelineGraph` と `HighProgram` のどちらを再利用するかを確かめていない。再利用しないなら、パイプラインの時間は毎回の実行時間に乗る。P0 で計測する。
5. **Cascades との重なり。** 上限の押し下げなど、Cascades の規則と重なるものがないかを P1 の前に確かめる。
6. **他の文書の扱い。** [00](00-index.md) の層の図と決定事項、[40](40-high-spec-v0.1.md)、[50](50-pipeline-layer.md)、[70](70-pipeline-ir-v0.1.md)、[80](80-low-spec-v0.1.md) の冒頭に、この案での位置づけを書いた（2026-12-19）。本文は当時の設計と実装の記録として残している。
