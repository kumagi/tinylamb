# 74. LambIR — 単一の上位 IR とパス基盤（設計案）

**状態は段階実装中（2026-12-20）。** 現行の適用範囲は 2.1 と 6.1 に記す。10 章の各段階は完了条件を満たすまで継続する。

上位の IR は **LambIR の 1 層だけ**にする。その土台は master の `HighProgram` である。物理プランを選んだ後の最適化は LambIR のパスに集める。JIT 対象のステージは `CodegenBuilder` を通して直接 LLVM IR に変換する。ブランチの汎用 Low IR は挟まない（6.1）。

## 1. 方針

LambIR は物理プランの取り込み時と実行中の両方で最適化できる。実行中は公開済みの状態を入力として、未着手部分の新しい世代を作る。通常実行と JIT は同じ観測・中断・再開の規約を使う（4.12、4.13）。

物理特性、列の表現、集約状態の能力、実行時ガード、費用、最適化の記録をパスで共有する（4.14〜4.17）。CPU キャッシュの共有範囲に応じてチャンク内の処理行数と区画を決める（4.16）。出力先、書き込み順、並列構築の所有権、Software Write Combining を `WritePlanning` で扱う（4.18〜4.20）。導入順は 10.2、10.3、候補は付録 A.6 に示す。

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
  ├─ 出口 1 → PipelineGraph（全ステージ、通常実行を含む）
  └─ 出口 2 → CodegenBuilder → LLVM IR → ORC JIT（対象ステージのみ）
                                      ↓ 生成関数を対応するステージに接続
             PipelineExecutor が同じ PipelineGraph を実行
```

### 1.1 境界を残す箇所と、その理由

上の図で LambIR の外に残す境界は 3 つだけである。どれも LambIR とは作るものの性質が違う。

| 境界 | 理由 |
|---|---|
| Cascades の memo → LambIR | memo は「同じ結果になる候補の集合」をコストで探すためのデータ構造で、LambIR は「決まった 1 本のプログラム」をその場で書き換えるものである。LambIR を e-graph にすれば一体にできるが、それは別の判断として扱う |
| LambIR → PipelineGraph | PipelineGraph は状態を持つシンク、メモリの割り当て、スピルを抱えた実行時のオブジェクトである。LLVM でいえば機械語の側に当たる |
| LambIR → `CodegenBuilder` → LLVM IR | LLVM の型、版差、ターゲット固有の命令をコード生成側に閉じ込める。LLVM がない場合も同じ LambIR と PipelineGraph で実行できる |

### 1.2 なくす重なり

| 重なり | 今の状態 | 一本化した後 |
|---|---|---|
| Plan が取り込みの後も残る | RPT、順序の伝播、並列度の初期値は命令から求める。EXPLAIN は説明用の値を保存する。通常・集約 SELECT の再実行は HighQuery を使う。集約入力の Plan は同じ文の計画中に限って共用する | 必要な情報を取り込み時に写し、SELECT の再実行は最適化済み Program から始める（4.8、4.9） |
| 上位 IR が 2 つある | master の `HighProgram`（関係の命令。PipelineGraph へ下ろす）と、ブランチの `RelProgram`（`ir/rel_program.hpp`。ステージの命令。インタプリタ・JIT で動かす） | `HighProgram` を LambIR の土台にする。`RelProgram` の命令はステージの命令の種類として LambIR に移す（6 章） |
| High と Low、圧縮列の層とパイプラインの層を別の IR として設計している | [00](00-index.md)、[40](40-high-spec-v0.1.md)、[50](50-pipeline-layer.md)、[70](70-pipeline-ir-v0.1.md) | 圧縮列とパイプラインは LambIR の命令の種類にする。汎用 Low IR の構築と解釈は移植せず、LLVM IR を直接生成する |
| 式の中間表現が 3 重にある | `AST`（意味の基準）の下に、スタック VM の [`BytecodeProgram`](../../expression/bytecode.hpp)、分岐なし式 JIT の `LowProgram`（[`JitBranchlessProgram`](../../expression/jit.hpp)）、LambIR のステージ命令が並立している | `AST`（意味の基準・定数畳み込み・差分試験オラクル）から LambIR のステージ SSA 命令へ一本化し、未対応式をなくす。全式対応と短命クエリの通常実行速度を確認した後に `LowProgram` → `BytecodeProgram` の順で廃止する（6.5） |

master は [73](73-execution-contract.md) で「別ブランチの SQL ビルダー、インタプリタ、JIT への切り替えは設けない」と決めている。AGENTS.md の「一つの正規経路」もある。ブランチの実行経路を master に並べて置くことはしない。

## 2. 現状

### 2.1 HighProgram

LambIR の土台になる `HighProgram` は、SELECT のすべての経路で作られる。

- 通常のクエリ: `PipelineLowering::Lower` → `Bind` → `LowerHigh`（[high_ir.cpp](../../executor/high_ir.cpp)）
- 集約: `TryLowerGroupedStatementToPipeline` → `PipelineLowering::Bind` → `LowerHigh`（[grouped_pipeline_lowering.cpp](../../query/grouped_pipeline_lowering.cpp)）
- 副問い合わせ・CTE の領域: 領域のバインダーが `ImportHigh` を呼ぶ（[sql_engine.cpp](../../query/sql_engine.cpp)）
- 文: [sql_engine_statements.cpp](../../query/sql_engine_statements.cpp) で `LowerHigh`

現在の取り込み時の編集と検証は [73](73-execution-contract.md) に記す。以下は移行中の課題である。

| 問題 | 箇所 |
|---|---|
| `RunLambPipeline` が述語の分析と書き換え、束縛、生存列の分析、検証を順序付ける。汎用の分析管理と再生は未実装 | [high_program.cpp](../../executor/detail/high_program.cpp) |
| `LambEditor` は取り込み中の単一領域を扱う。領域の追加後に安定 ID を保って再構成する仕組みは未実装 | [high_program.hpp](../../executor/detail/high_program.hpp) |
| `LambOp` は命令ごとの入力属性とステージ属性を `LambAttrs` で区別する。値は命令番号と結果番号で参照する。順序や結合キーなど一部の属性はまだ共通領域にある | 同上 |
| 順位上限、集約への TopN、ベクトル範囲は生存列分析後に利用者から入力へ伝える。候補の費用比較と選択理由の記録が残る | [high_program.cpp](../../executor/detail/high_program.cpp) |
| RPT は命令の入力辺から転送を決める。通常の結合フィルタとの統合と公開順序の明示が残る | [rpt_transfer_pass.cpp](../../plan/rpt_transfer_pass.cpp) |

符号付き INT64 の列と定数の比較では、[LambFilterStage](../../executor/detail/high_program.cpp) が入力列と比較演算を決める。関係の結果 0 と同じ命令の結果 1 を区別し、フィルタの結果 1 は入力ブロック内の順序付き選択（`kSel`）とする。集約の結果 1 以降は状態（`kState`）である。射影では `LambProjectionStage` が対象とする出力列 i のみが結果 i+1（`kVec`）を持つ。検証器は出力列番号の昇順と一意性、入力列、型、演算と元の式の一致を検査する。

### 2.2 RelProgram（ブランチ）

`ir/relprogram-core` の `ir/` はテストを除いて約 1.9 万行ある。

- `rel_program.*`: ステージの命令。値の種類（`ValueKind`: `kBlock`、`kEncCol`、`kSel`、`kVec`、`kCodes`、`kHash`、`kMatches`、`kGroupIds`、`kRF`）と状態の種類（`StateKind`: 結合表、集約表、TopN、バッファ、ソートなど）を持つ。命令は `sel.*`、`filter.*`、`gather`、算術、`join.build` / `join.probe`、`agg.upsert` / `agg.update`、`seg.*`、`unnest`、`win`、`stage`、`call` など
- `interpreter.*`: RelProgram のインタプリタ
- `exec/compiled_program.*`、`exec/runtime.*`: コンパイルしたプログラムの実行と実行時の部品
- `low/`: Low IR（`low_ir.*`）、RelProgram からの下ろし方（`lower.*`）、LLVM の出口（`llvm_backend.*`）
- `segment.*`、`nested.*`、`ordered_agg.*`: 区間ごとの集約、入れ子の型、順序付きの集約

RelProgram は HighProgram と同じ段にある IR ではない。**HighProgram より 1 段低い「ステージの中」の IR** である。そのため一本化は「どちらかを捨てる」ことではなく、「HighProgram の中で関係の命令からステージの命令へ下ろせるようにし、RelProgram の命令をその種類として移す」ことになる。

## 3. 役割分担

**Cascades が物理プランを選び、LambIR がその実現方法を決め、実行時に実測値に合わせて調整する。** コストを使う判断は各段にある。同じ候補を複数の段で選び直さない。

| 層 | 決めること | 例 |
|---|---|---|
| Cascades | 関係式の変形、物理アルゴリズム、アクセスパス。memo で候補を比較する | 結合順、ビルド側、ハッシュとマージ、索引、述語の押し込み、CTE の共有 |
| LambIR | 選んだ物理プランの範囲で、意味を保存する実装を選ぶ。行数・幅・生存期間を使った局所的なコスト比較を許す | 遅延実体化する列、選択ベクトルの表現、融合、圧縮の維持、フィルタの配置と容量、並列度の上限、JIT の候補 |
| 出口 | 決定を実行部品とコードに写す | `reduce` を `OocGroupAggSink` に対応させ、生成した関数をステージに接続する |
| 実行時 | 計画が許す範囲で実際の資源と入力に適応する | ワーカー数、偏りによる再分割、スピル、フィルタの迂回、生成コードへの切り替え |

例えば Cascades が選んだ結合の向きは LambIR で反転しない。LambIR はそのビルド側からどのフィルタを作れるかを証明し、効果を見積もって配置する。実行時には効きが悪ければ迂回できる。統計が外れても正しい結果を返せる候補だけを比較する。

`merge_join`、`band_join`、`zigzag_join`、`index_skip_scan` など、Cascades が選んだ物理演算子を命令として保持する。結合一般に適用できる規則は `IsJoin(op)` などで対象を選び、必要な性質を個別に検査する。既存の Cascades 規則との重複は各パスの移行前に確認する。

**コストと能力定義の共有、および分散交換の遅延決定。** レイヤ順で `plan/` の下位にある `executor/detail/` に `PhysicalFacts`、`AggregateCapabilities`、データ移動のコスト係数を置き、Cascades（物理演算子・結合順・ビルド側の選択）と LambIR（`groupjoin` や `HighRepeat` 重み伝播、表現選択、並列計画）が同一の成立条件とコスト式を参照する。分散実行（[75](75-distributed.md)）では、結合順は Cascades が決めつつ、小さい側が 1 台のメモリに収まり得る結合の交換方式は `adaptive_exchange(broadcast | shuffle)` として残し、LambIR（および実測サイズを見たコーディネータ）がステージ台数 `D*` と同時に最終選択することで循環依存を防ぐ。

**上流の単一 Memo 統合と一般非相関化（ウォーム実行の論理前提）。** キャッシュが温まった 2 回目以降の実行であらゆるクエリ形の構造的死角をなくすため、上流の Cascades 側では複数表の `GROUP BY` / `HAVING` / `WINDOW` / `QUALIFY` / `DISTINCT` / `ORDER BY` を結合後付け（`core_plan` + `BindGroupedTail`）から単一の `Memo` 内へ統合し、関数従属性・一意キーを利用した多段結合をまたぐ Eager / Partial Aggregation 押し下げ（`EagerAggOverJoin`）および `groupjoin` を結合順と同時にコスト比較する。あわせて、`OR`・`CASE`・射影内の相関、多段相関、非等値条件、`GROUP BY` / `HAVING` 付きの相関副問い合わせに対する Neumann-Kemper 型の一般非相関化（`kApply` 押し下げ）と Magic Sets（外側相関キーの重複排除集合による内側集約・結合の事前絞り込み）を上流で完結させ、LambIR の `active_mask` 付き `PipelineCall`（6.5）は真に非相関化不能な揮発性・再帰形のみに限定する（[optimizer_improvements.md Phase 10](../optimizer_improvements.md)）。

## 4. 仕組み

### 4.1 値と命令

以下のコード例は意味を示す擬似コードである。`OpId` はプログラム内で領域をまたいで一意とし、領域ごとに参照可能な値を検査する。値の型情報は結果ごとに参照できればよく、全結果に `Column` の実体を複製する必要はない。

現行の `LambOp` は、結果 0 が関係、集約の結果 1 以降が個別の更新状態を表す。複数の最終化式は同じ状態を参照できる。`VerifyLamb` は関係を状態として使う参照とその逆、範囲外の結果を拒否する。以下はステージや圧縮列への拡張も含む。

```cpp
// 値: 命令の結果。型で段を区別する
enum class LambType : uint8_t {
  kRelation,                      // 関係（今の HighProgram の値）
  kBlock, kSel, kVec, kCodes,     // ステージの値（RelProgram の ValueKind）
  kHash, kMatches, kGroupIds, kRF,
  kEncCol,                        // 圧縮列（固定サイズの値型ディスクリプタ、4.14・6.6）
  kState,                         // 状態の定義。実体は実行ごとに確保
  kDone, kReady,                   // 書き込み完了、公開済みの読み取り権
};
struct LambValue { OpId op; uint16_t result; };
struct LambValueInfo {
  LambType kind;
  std::optional<Column> element;    // 要素型、NULL 許容性、符号、照合順序など
  std::optional<DomainId> domain;  // 順序と重複を含む行対応
  std::optional<DictionaryId> dictionary;
};

struct LambOp {
  LambOpcode opcode;                  // 関係・ステージ・圧縮列の命令を 1 つの列挙に
  std::vector<LambValue> operands;
  std::vector<LambValueInfo> results;
  LambAttrs attrs;                    // 命令の種類ごとの中身（std::variant）
  std::vector<LambRegion> regions;    // 副問い合わせ・再帰 CTE・ステージの本体
};
```

- **命令の種類ごとの中身は `std::variant` に分ける。** 旧 `Node` のフィールドを命令の種類ごとの構造体へ振り分ける。
- **領域（region）で段を入れ子にする。** 今の HighProgram はすでに副問い合わせと再帰 CTE を領域として持っている（`HighRegion`）。ステージも、ステージ分けのパスが作る `stage` 命令の領域として表す。中にはステージの命令が並ぶ。
- **時刻・期間などに独立した型を持たせ、文字列への相乗りをやめる。** `TIMESTAMP`、`DATETIME`、`TIME`、`INTERVAL` を [`ValueType`](../../common/value_type.hpp) と [`Type`](../../type/type.hpp) の独立した型として分離し、`VARCHAR` の値を見て実行時にタイムスタンプ比較へ切り替える動的規則を廃止する（[ADR-0011](../adr/0011-no-on-disk-compatibility.md)、6.5）。
- 関係の命令の値は今と同じく「命令番号と出力の位置」で、列ごとの生存などの情報もそのまま持つ。

#### 行対応と値の同一性

**単一入力の実装範囲。** [LambStage](../../executor/detail/high_program.hpp) は整数比較・射影・集約の属性を `std::variant` で区別し、その入力の `HighRows` を保存する。領域の追加時は入力辺と行対応を同じだけ再採番する。`VerifyLamb` は生成元の異なる入力への接続を拒否する。同じ CTE を別々の領域から読む場合、列の型と実行行数だけでは互換性を証明できない。EXPLAIN の `domain=%N` はそのステージが読み取る行の生成元を指す。これは単一入力での検査に限る。複数入力、辞書、選択の合成は次の `DomainId` の対象になる。

`DomainId` は、どの入力のどの行をどの順で何回参照するかを識別する。`HighRows`、`HighMultiplicity`、`HighRepeat` の情報を保持し、自己結合の左右は同じ CTE を指しても入力の位置で区別する。`kVec`、`kCodes`、`kHash`、`kGroupIds` には行対応を必須とする。`kRelation` の列型は引き続きスキーマで表す。

```text
%s1 = filter %block, %p            // 入力の行 0, 2
%s2 = filter %block, %q            // 入力の行 1, 2
%x  = gather %column_x, %s1
%y  = gather %column_y, %s2
%z  = add %x, %y                   // 検証エラー。長さは同じでも行が違う
```

要素ごとの演算では同じ行対応を要求する。定数の展開や行対応の変更は `expand`、`gather`、`carry` などの命令で表す。異なる辞書のコードを直接比較しない。同じ辞書でも、演算に必要な等値性や順序が照合規則と一致することを確かめる。実行時にしか辞書の同一性が分からない場合は、検査に失敗したときの通常の値による演算も計画する。

**MVCC 可視性マスクの第一級化。** スキャンおよびブロック入力は、SQL の `NULL` ビットマップ（validity）とは独立したスナップショット可視性 `visibility: AllVisible | Bitmask` を持つ（6.6）。削除行・未コミット行などスナップショットから不可視な行は `NULL` ではなく存在しない行であり、`COUNT(*)` への計上も算術例外や揮発性評価の発火も許さない。部分的に不可視行を含むブロックでは、スキャン入口で選択を `visibility` で初期化してから述語・射影・集約へ渡す。`Const -> v * n` やブロック要約（B.3）などの閉じた集約は `visibility == AllVisible` が証明された範囲（または `visibility` を反映した有効件数）にのみ適用し、`VerifyLamb` で前提を検査する。

#### 状態と実行順序

状態ごとに所有者、書き込みを許す範囲、公開点を定義する。状態の参照だけでは書き込みの完了を表せない。完了と公開を値の辺で表す。

```text
%s  = hash.create
%da = stage.build %s, %a           // 区画 A への全書き込みが完了
%db = stage.build %s, %b           // 区画 B への全書き込みが完了
%h  = hash.finalize %s, %da, %db   // Combine を経て読み取り専用で公開
%m  = hash.probe %h, %c
```

`kDone` は対象の状態と書き込み元を識別する。動的な個数のタスクでは、全タスクの正常終了をまとめた完了を渡す。`kReady` は同じ状態の公開済み世代を指す。Finalize が別の状態へ書くときは、その状態の書き込み元にも数える。`RelProgram` の `after`、`rf.publish`、`finalize` の依存を移し、出力値を使わない書き込み、文の効果、観測可能なエラーを消さない。

**ブロッキング演算の完了。** `kReduce` は関係（結果 0）、独立した更新状態（結果 1〜N）、全更新の完了（結果 N+1、`kDone`）、公開（結果 N+2、`kReady`）を定義する。状態を共有する複数の最終化式は N に重複して数えない。キーだけの集約では結果 1 が完了になる。全体ソート（`kOrder`）、`kTopN`、`kDistinct`、`kWindow` も結果 1 が完了になる。いずれも完了の直後の結果番号が公開を表す。EXPLAIN の `done=%操作番号.結果番号` と `ready=%操作番号.結果番号` は静的な参照を示す。

これらの命令が出力を一旦蓄積する場合、`BreakWithSink` は書き込みステージに完了値を、結果を受ける `DeferredPipelineSource` に対応する公開値を束縛する。書き込み元や結果番号の不一致、出力元の欠落、同じ実行での二重公開を拒否する。実行ごとの `StageFrame` がワーカーの正常終了後に完了を記録し、Combine と Finalize の成功後に限って参照を照合し、読み取り元を公開する。入力行数だけで結果が確定した場合は、確定結果の取得をもって完了と最終化を満たす。失敗時には公開しない。順序付きストリーム集約、隣接行の重複排除、増分ソートは全体の完了を待たずに出力を返すため、この公開境界を設けない。

**等値ハッシュ結合の公開。** 二入力の `kJoin` がハッシュ表を構築する場合、結果 0 は探索結果の関係、1 は構築状態、2 は全ワーカーの書き込み完了（`kDone`）、3 は探索に必要な公開済み状態（`kReady`）である。空の構築側と退避済みの区画にも同じ規約を適用する。EXPLAIN の参照は静的な依存関係を示す。

`PipelineGraph::Verify` は書き込みステージ、完了値、探索側が要求する結果番号と状態の同一性を検査し、同じ並列実行単位での読み書きを拒否する。Combine と Finalize が成功した後に限り、Executor がその実行の `OocHashJoinContext` に一度だけ読み取り許可を記録する。直列・並列の探索と多重度の準備は公開前に開始できない。同期はステージ間の合流で行い、繰り返し呼び出す領域には公開済みの値を引き継がない。索引参照から実行時に切り替えるハッシュ結合や、別の計画世代のハッシュ表の再利用はこの契約の対象外である。

**公開済み関係の取り込み。** 現在の `kPublishedInput` は、確定済みの共有 CTE 一つを表す。結果 0 は関係で、結果 1（`kReady`）が参照する公開物は命令が保持する同一の `OocSharedCteState` に限る。公開フラグを acquire で確認した後、行数とスキーマ全体（列順、符号、照合などを含む）を照合する。取り込み・最適化後の検証と実行グラフの生成時に不一致を拒否する。確認済みの件数は 0 行を含めて `kExact` とし、未公開の入力を空とみなさない。キャッシュには保持しない。任意の書き込み元に対する `kDone` の検証、ハッシュ表・辞書の互換性や計画世代の切り替えは引き続き未実装である。

**再帰 CTE の既出行。** `UNION DISTINCT` のソート済み退避領域は反復中の実行フレームが専有する。先頭キーが符号付き整数で、新候補の最小キーが既出行の最大キーを厳密に超えるときは候補内の重複を除いて追記できる。境界が同値の場合、比較規則の変更直後、境界値が不明の場合は全列でマージする。追記中に失敗した場合は実行を中止して領域を破棄する。途中の状態を `kReady` として公開しない。

#### 命令の意味と確定単位

各命令の仕様には、入出力の型・行対応・NULL・表現、`EffectSummary`、必要な証明、通常実行の処理、JIT の対応範囲、処理済み位置を記す。通常実行は検証済みの領域を既存の C++ バッチ処理に束縛する。複数命令を一つのシンクに束縛してもよい。例えば `hash.compute → agg.upsert → agg.update` では、計画したハッシュの受け渡し、選択順、更新範囲を保つ。実現できない組み合わせは候補選択時に除き、通常実行可能な計画を必ず残す。命令を逐次解釈する実行器は追加しない。

**フィルタの評価回数。** `LambEditor::AnalyzeFilters` は入力の列名をスロットへ置換する前に `SafeToReduceEvaluationCountWithSchema` を確認する。重複除去の証明をここに集約し、走査への配置時にも残った条件を維持する。`LambEvaluation` は評価の省略が許される単位（行またはグループ全体）、例外の可能性、揮発性、未確認の効果を区別する。RPT とハッシュ結合では、グループキーの転送で省く集約引数・更新・最終化の安全性も要求する。この検査は状態の読み書きや外部出力を含む効果の一部を扱う。

`EffectSummary` は読み書きする状態と範囲、例外の可能性、揮発性、入力の破壊的消費、公開、外部出力を表す。領域では条件付き実行と順序を保って合成する。未知の効果は移動・複製・削除を禁止する。純粋でも例外を起こす式は空入力や短絡で評価されない場合がある。融合、共通化、遅延、SIMD 化、再実行の可否を同じ情報で判定する。

| 操作 | 確定したとみなす範囲 |
|---|---|
| `filter` / `project` | タイル（または確定済みの論理行接頭辞）単位で完結させる。命令途中の状態は保持しない |
| `join.probe` / `unnest` | 1 対多の出力展開に限り、`(入力論理行位置, 一致列または要素内の次オフセット)` と未一致行の出力済みフラグを `Continuation` に保持する |
| `join.build` / `sort.append` / `buffer.append` | 追記型（[50 §4](50-pipeline-layer.md)）。タイル開始前の水位を記録し、途中で予算を超えた場合は水位まで巻き戻してタイル先頭から再開する |
| `agg.upsert` / `agg.update` | 更新型（[50 §4](50-pipeline-layer.md)）。タイル開始前の予約先払い、または全スロットの検査・更新が完了した論理行接頭辞で確定する。新規グループ ID 取得直後のような途中状態を保持して中断しない |
| `partition.scatter` / `spill.append` | `Yield`・ワーカー交代・退避・公開の前に未排出の SWC バッファを必ずカーネル内で排出し（4.20）、宛先に反映済みの位置だけで再開する |

**エラーのデータフロー伝播と評価規約。** 失敗し得る演算の結果は即座にカーネルを脱出せず、`(値ベクタ, NULL マスク, エラーマスクと先頭エラー情報)` としてデータフローで運ぶ（6.5）。`IFERROR`、`ISERROR`、`NULLIFERROR`、`SAFE_CAST` はエラーマスクを参照・消去するマスク演算として表し、通常評価への復帰なしに完結させる。[式評価の規約](../expression_evaluation.md) と [73](73-execution-contract.md) に従い、述語の評価規約は命令属性（`ErrorRegime`）で区別する。`WHERE` と内部結合の残余条件のトップレベル連言は寛容評価とし、いずれかの連言が正常に `FALSE` または `NULL` となったレーンのエラーマスクを打ち消す。外部・準・反結合の `ON` 条件と射影式は厳密伝播とし、観測可能な順序を論理入力位置、反復・展開位置、行内の式・スロット順で表す（行 1 の第 2 式のゼロ除算は行 3 の第 1 式の桁あふれに先行する）。危険な除算などは実行前に無効レーンを保護し、確定前の揮発性評価や外部出力を繰り返す可能性があれば、その範囲は順序どおりに実行する。

### 4.2 検証

`VerifyLamb` は読み取り専用とする。`BindInstructions` 内の `BindOperands` や集約状態の束縛は、取り込みと編集の確定時に行う。検証中に壊れた参照を補正しない。公開する出力と各領域の戻り値を起点に、命令の逆順で入力辺の `required` の和集合を再構成する。各生成元の `live` と照合し、後続に読者のいる列への `last_use`、最終利用の欠落、出力列の欠落を拒否する。さらに直接生成するフィルタと射影について、ステージの読み取り列が入力辺の `required` に含まれることを検証する。同じ命令が共有入力を複数回読む場合は、入力辺の並び順を `AnalyzeLiveness` と一致させる。

| 対象 | 拒否する例 |
|---|---|
| 値と列 | 未定義の結果番号、命令と属性の不一致、異なる行対応の加算、並べ替えた入力に対する古い列位置 |
| 領域 | 未宣言の外部参照、型の違う捕捉、領域外への値の漏出、再帰 CTE の明示的な帰還辺以外の循環 |
| 状態 | 初期化前の利用、全書き込み元に依存しない公開、公開前の読み出し、公開後の変更、許可のない並列書き込み |
| 実行順序 | フィルタ公開とスキャン開始の循環、同じ区画への重複書き込み、効果を落とす書き換え |

取り込み直後と出口へ渡す前に検証する。テストとデバッグビルドでは各パスの後にも行う。失敗はパス名、領域、命令番号、原因を含む `Status` で返す。実行時にしか確定しない区画の所有権や世代は実行時にも検査する（4.10）。

### 4.3 編集

公開した `LambProgram` は不変とする。編集は `LambEditor` を通し、利用箇所を「利用者の命令 ID とオペランド位置」の組で管理する。これで同じ値を左右に使う結合でも片方だけを付け替えられる。

```cpp
class LambEditor {
 public:
  explicit LambEditor(const LambProgram& program);
  const LambOp& Op(OpId id) const;
  std::span<const Use> Users(LambValue value) const;
  [[nodiscard]] StatusOr<OpId> InsertAfter(OpId id, LambOp op);
  [[nodiscard]] Status ReplaceOperand(OpId user, size_t index, LambValue to);
  [[nodiscard]] Status ReplaceOp(OpId id, LambOp op);
  [[nodiscard]] Status ReplaceAllUses(LambValue from, LambValue to);
  [[nodiscard]] Status Erase(OpId id);
  [[nodiscard]] StatusOr<LambProgram> Finish(std::string_view pass);
};
```

- 編集中の `OpId` は安定させ、消した ID は再利用しない。参照と `span` は次の編集まで有効。`InsertAfter` は挿入だけを行う。元の利用者をつなぎ替えるときは挿入前の利用箇所を保存し、新命令自身の入力を巻き込まない。
- 各操作は変更可能性を先に検査し、命令・def-use・`revision` を一緒に更新する。失敗時は変更しない。利用中の値、出力、必要な効果を持つ命令の単純削除は拒否する。パスが失敗したら編集全体を破棄する。
- `Finish` だけが領域ごとに決定的な後順で番号を詰め直す。主出力、領域の根、効果を持つ命令を根として保持する。入力、状態、行対応、帰還辺、`caller` / `begin` / `root` を一括で付け替える。列位置や集約の束縛は新しい入力から再構築する。領域を追加した後も主出力を末尾の命令と仮定しない。

### 4.4 分析

`LambAnalyses` は同じプログラム・領域・`revision` の結果だけを再利用する。P0b では編集が成功するたびに派生分析をすべて無効化する。パスの途中でも古い分析結果を参照し続けず、必要な時点で再取得する。def-use は Editor が即時更新する。番号を詰め直した後も旧 ID の分析を持ち越さない。

部分的な無効化は、再分析の時間を測ってから導入を判断する。導入する場合は、全再計算との一致をテストし、ある分析が無効になったら、それを使う分析も無効にする。

| 分析 | 今の場所 | 移した後 |
|---|---|---|
| 利用者（def-use） | `LambEditor::Users` | 挿入・削除・再採番時にも整合性を保つ |
| 列の生存（`live`、`required`、`last_use`、`projection`、`repeat`） | `AnalyzeLiveness`（`RunLambPipeline`） | 分析にする。出口が必要とするので、パイプラインの最後に必ず計算する |
| 成り立つ述語 | `LambEditor::AnalyzeFilters` の `guaranteed` | 分析 `FilterFacts` と、それを使うパス `RedundantFilter` に分ける |
| 順序 | 取り込み時のアクセス順と明示ソートのキー | `HighProgram::AnalyzeOrder` が入力辺から保証できる先頭部分だけを伝える。射影で失ったキーより後の順序は使わない |
| 行数の見積り | `LambEditor::Cardinalities` が取り込んだ統計と編集後の入力から計算 | 全命令に共通の見積り（4.8）。出力の行数は分析 `Cardinality` が計算する |
| メモリの見積り | `WorkingSet` が各命令の作業領域を計算し、`PipelineLowering::Bind` が主領域の分を合算 | 分析 `MemoryEstimate`。`Cardinality` と行の幅から計算する |
| 結果が 0 行と分かっている | `LambCardinality::KnownEmpty` | 見積りの「0 行と分かっている」の印（4.8） |

### 4.5 パス

P2b の導入前はキャッシュヒット時にも取り込みとパスを実行する。P0c から初回と再利用時を分け、取り込み・分析・書き換え・検証にかかった時間を記録する。

```cpp
struct LambPassContext {
  const LambPassOptions& options;  // 並列度、文の種類、state_plan の有無など
  LambAnalyses& analyses;
};
class LambPass {
 public:
  virtual ~LambPass() = default;
  [[nodiscard]] virtual std::string_view Name() const = 0;
  [[nodiscard]] virtual bool Accepts(LambPhase phase) const = 0;
  [[nodiscard]] virtual Status Run(LambEditor&, LambPassContext&) = 0;
};
```

- 変更の有無は実行前後の `revision` で判定する。変更のないパスでは番号を振り直さない。
- パスの並びは 1 か所（`DefaultLambPipeline()`）にだけ書く。登録表や環境変数で並びを変える仕組みは作らない。
- 並びの中のパスはすべて既定で有効にする（AGENTS.md: 既定で無効の機能を足さない）。無効化できるのは、今すでに環境変数があるものだけにする（`TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN`、`TINYLAMB_DISABLE_RPT`、`TINYLAMB_DISABLE_RPT_BACKWARD`）。
- 収束するまで繰り返す組には、回数の上限を置く。
- 各領域には `Accepts` でその段を扱うと宣言したパスだけを、共通の順序で適用する。`StageFormation` が作ったステージ本体に再び `StageFormation` を適用しない。

#### パスの依存と解析的な計画確定（直積探索の廃止と OLTP 短絡）

LambIR の中に第 2 の探索エンジン（直積列挙）を作らない。表現・融合・書き込み方式と並列・粒度の決定は、次の 1 パスの段階的・解析的決定で行う。

| 順 | 入力 | 生成する情報と決定方法 |
|---|---|---|
| 1. 関係の書き換え | 束縛済みの命令、効果、述語 | 4.8 の推定、`PhysicalFacts`、生存列。編集したら 4.4 に従って再取得する |
| 2. 表現・融合・出力の決定 | 行数、要求特性、生存列、実行部品の対応範囲 | `RepresentationPlanning`、`StageFormation`、`WritePlanning` が局所コスト規則と下流の要求から表現・融合境界・出力方式を 1 回で決める（組み合わせの直積列挙は行わない） |
| 3. 資源・粒度の解析計算 | 確定したステージ構造と資源上限 | `BatchSizePlan` は L2 予算からの閉じた式でタイル長を、`ParallelPlan` は `MemoryEstimate`（SWC・併合・変換・退避の最低予約を含む）からの解析式で区画数と並列度上限を 1 パスで求める |
| 4. 確定と検証 | 予算内に収めた計画 | `stage`、`task` と属性に反映して分析を再取得し、最低予約（退避を含めて成立しなければメモリ不足）と `VerifyLamb` を検査する。確定後に別パスが融合や区画を独立に変更しない |

**少行数証明時の O(1) 短絡（OLTP 低遅延経路）。** `LambRowFacts::upper_bound` が小さな定数以下と証明できたプログラム（一意索引の点検索 `upper_bound == 1` や小さな `LIMIT` など）では、`BatchSizePlan`、`RuntimeFilterPlan`、SWC 判定、JIT 昇格判定などの OLAP 向けパスを O(1) で短絡し、単一正規経路を保ったまま計画遅延を最小化する。L1a の再計画も同じ 1 パス手順を使う。

### 4.6 局所的な書き換え規則

書き換えの多くは「ある命令とその入力の形」を見るだけである。このような書き換えは規則として書き、1 本のパス `LocalRewrite` がまとめて回す（MLIR の greedy rewrite や LLVM の InstCombine に当たる）。[40](40-high-spec-v0.1.md) 5 章の圧縮列の書き換え規則も、この形で書く。

```cpp
struct LambRule {
  std::string_view name;
  LambOpcode root;  // この種類の命令から照合を始める
  // 不一致は変更なしで成功。編集の失敗は呼び出し元に返す。
  Status (*apply)(LambEditor&, OpId id, LambPassContext&);
};
```

- 変更前後の利用者と入力を作業リストに戻す。削除済み ID は飛ばす。処理順は決定的にし、書き換え回数の上限を超えた場合は規則名を含むエラーを返す。
- 規則が 3 本以上になってから作る。それまでは普通のパスとして書く。

### 4.7 パスから出口への伝え方

パスは結果を命令の属性に書き、出口はそれを読むだけにする。出口が `PipelineGraph` を後ろ向きにたどって判断することはやめる。

| 属性（案） | 書くパス | 読む出口 |
|---|---|---|
| `window` の `ranking_limit: optional<{slot, limit}>` | `RankingLimit` | `OocWindowSink::TryEnableRankingLimit` |
| `reduce` の `topk_hint: optional<TopKHint>` | `TopNIntoReduce` | `OocGroupAggSink::SetTopKHint` |
| `scan` の `vector_range: optional<CosineRangeFilter>` | `VectorRangeIntoScan` | `FullScan::SetVectorRangeFilter` |
| ランタイムフィルタの命令（`rf.build` / `rf.merge` / `rf.apply`） | `RuntimeFilterPlan`（4.11） | フィルタを作るシンクと、使うスキャンの設定（`RuntimeFilterTarget` はなくす） |

#### 共有した生産者への制約

利用者から得た制約を生産者へ移すには、**すべての利用箇所で結果、重複、順序、エラーが保存されること**を証明する。別の領域からの参照や同じ入力を二度使う場合も数える。証明できなければ元の入力辺に残す。利用者が一つでも、途中の式や演算を越えるための個別の条件は必要である。

例えば `c` に 1、2、3 の 3 行があるとき、`SELECT k, (SELECT COUNT(*) FROM c) FROM c WHERE k = 1` の結果は `(1, 3)` である。共有する `c` の生産者に条件を移すと `(1, 1)` になる。[既存の回帰テスト](../../query/query_test_part3.cpp) と [RPT の共有 CTE 境界](../../plan/rpt_transfer_pass.cpp) を引き継ぐ。

`RankingLimit`、`TopNIntoReduce`、`VectorRangeIntoScan`、`RuntimeFilterPlan` にこの条件を適用する。列の生存は全利用箇所の要求の和集合を取る。遅延実体化では、各利用者が必要とする時点まで列または有効な行 ID を保持する。

**結合条件に必要な列。** 等価キーのない内部結合と左右・完全外部結合では、結合後に利用する列と条件式が読む列の和集合を左右の入力に分配する。出力の列位置を再束縛できる場合に、各入力の列を絞ってから物理スキーマ上で条件を束縛し直す。外部結合の NULL 補完と出力列の順序は縮約後の左右の幅に合わせる。副問い合わせの捕捉、解決できない参照、別のスキーマで評価する残余条件では入力列を保持する。右入力を退避した場合も、読み出した一つのチャンクが確定済みの右入力全体を覆えば、同じ `NextBatch` 内の次の左行からそのチャンクを読み直せる。借用ビューは呼び出しをまたがない。

### 4.8 見積り

**証明できる性質と、資源の見積もりを分ける。** `LIMIT 10` の出力は最大 10 行と証明できる。統計が 0 行を示しても、空であるとは限らない。入力が空でもキーなし集約は 1 行を返し得る。空の証明だけを根拠にエラーを出し得る入力の評価を省略してもいけない。

```cpp
struct LambRowFacts {
  std::optional<uint64_t> upper_bound;  // 0 は空の証明。未設定は上限不明
  std::optional<uint64_t> exact_rows;   // VALUES など。上限と矛盾してはならない
};
struct LambEstimate {
  enum class Basis { kUnknown, kStatistics, kDerived, kExact };
  Basis basis{Basis::kUnknown};
  std::optional<double> rows, access_rows;
  std::optional<uint32_t> row_bytes;
  EstimateSource source;  // 統計の出所、入力、適用済みの述語と推定の前提
  Confidence confidence;  // 実測統計、仮定を含む推定などを区別
};
struct LambColumnEstimate {
  std::optional<double> distinct, null_fraction;
};
```

`ImportLamb` は [HighProgram](../../executor/detail/high_program.hpp) の `input_rows` / `group_domain`、スキャンと結合の統計、Plan の出力行数とアクセス行数を、由来とともに取り込む。`EmitRowCount() == 0` だけなら不明とし、演算の意味から空と証明できる場合に限り上限を 0 にする。未設定と数値 0 を列統計でも区別する。検証では負数、非有限値、範囲外の NULL 比率、証明間の矛盾を拒否する。

#### 分析の順序

```text
ImportLamb → FilterFacts → RedundantFilter
           → FilterFacts の再取得 → Cardinality → 基本の並列度上限
           → 4.5 の候補ごとの MemoryEstimate・ParallelPlan → 確定
```

1. **FilterFacts** は入力のどの列にどの述語が成立するかを追う。列の束縛と比較規則を含めて同一性を判定する。外部結合で NULL が補われる側の事実はそのまま伝えない。述語の成立と、統計に選択率を織り込んだことは別々に記録する。
2. **RedundantFilter** は、意味上の証明があり評価を省ける連言だけを消す。推定の重複を直すために実行時の検査を落とさない。編集後は新しい入力に対して分析し直す。
3. **Cardinality** は Cascades が使った統計と推定規則を共有する。同じ入力分布と適用済み述語が保たれる場合だけ元の係数を使う。すでに織り込んだ条件は再度掛けない。入力が変われば共通の推定規則で再計算し、前提を復元できなければ `kUnknown` とする。出力を入力で割った比率を移動先で無条件に使わない。元の物理プランの誤推定は Cascades 側でも直す。
4. **MemoryEstimate** はグループ数、行幅、ワーカーごとの部分状態、同時に生きる共有状態と併合時のピークを考慮する。共有状態の実体は一度だけ数える。信頼度が低い場合は既存の未知入力向けの見積もりを使い、割り当てを超えれば退避する。推定値でキーや行を除外しない。
5. **ParallelPlan** は推定と必要な最低予算から並列度の上限を決める。ステージ分けで状態の寿命や幅が変わった場合はメモリを再評価する。実際の割り当ては実行時に決まる（4.10）。

**回帰例。** [SF10 の Q65 の測定](../../BenchmarkHistory.md) では結合の推定 6,245,729 行に対して、両入力で適用済みの日付範囲と NULL 検査を上で再び数え、34,892 行と推定した。実際は 5,443,210 行で、集約も推定 8,723 組に対して 2,311,243 組だった。テストでは小さな合成データで、同じ条件を再掲しても推定が再び縮まず、独立した条件の選択率は反映されることを確かめる。

EXPLAIN は推定行数、由来、信頼度、証明済み上限を区別して表示する。EXPLAIN ANALYZE では実測行数と退避量を対応付ける。

### 4.9 Plan の破棄

P2 で取り込み後の最適化と実行から Plan への参照を外す。P2b でキャッシュの所有も解消し、呼び出し元は `ImportLamb` が返った時点で Plan を手放せるようにする。

| 対象 | 移行状況と完了条件 |
|---|---|
| `PipelineLowering::Bind` | メモリ見積もり、RPT、空の判定は入力辺と `LambCardinality` から求める（4.4、5 章） |
| 集約経路のメモリと並列度 | SQL が追加した集約の入力時点の行数と列幅を使い、実行ごとに grant とワーカー数を決める |
| EXPLAIN | [集約の説明](../../query/sql_engine.cpp) は取り込み前に診断用の文字列を保存する。通常の説明はルール・物理特性・推定行数を値で保存する。後から読む実行統計には実行器の弱参照を使う |
| `BoundFragment`: Plan の派生クラスを、集約の命令列を取り込みに運ぶ入れ物に使っている | 集約のバインダーが LambIR の命令を直接返す |
| [SELECT の実行キャッシュ](../../query/plan_cache.hpp) | 通常・集約ともに最適化済みの `CompiledPlan::program` を保持する。再実行は `LowerHigh` で現在のトランザクションに束縛する。集約入力のスレッドキャッシュを廃止し、文内の共用参照は準備の終了時に解放する。DML は別に扱う |

#### キャッシュと実行の寿命

| 所有者 | 保持するもの | 解放する時点 |
|---|---|---|
| `LambProgram` | 不変の命令、型、分析結果、パラメータの番号と型、表・統計の保持参照、コード生成条件 | キャッシュと実行中の全参照がなくなったとき |
| `CodeCache` | `CompiledKernel` の機械語、ABI、対象 CPU、ORC の資源。コードの実体を一度だけ課金する | 追い出しで検索対象から外し、実行世代、ワーカー、継続位置の最後の参照が消えてから回収する |
| `ExecutionFrame` | 計画世代、観測値、継続位置、実行ごとのパラメータ値、トランザクションへの参照、捕捉値、`PipelineGraph`、grant、ハッシュ表・集約表、フィルタ、CTE のカーソル、退避領域、キャンセル状態 | 実行終了後、配下のタスクと読み手が参照を返したとき |

`ExecutionFrame` は既存の実行コンテキストと起動ごとの状態をまとめる所有境界である。相関副問い合わせや再帰呼び出しの捕捉値とカーソルは起動ごとに分ける。公開済み CTE の実体は公開元が保持し、実行側は読み取り参照を持つ（[73](73-execution-contract.md)）。実行固有の参照をキャッシュ済み命令や生成コードに埋め込まない。

- スロットの型・符号・照合などを検査してから実行ごとの値を束縛する。共有する式のスロットを直接変更しない。値に依存する変形はパラメータを含む場合に適用しない。
- 現行のデータベース、epoch、最適化設定、メモリ設定、物理順序に関する再利用条件を維持する。`retained_tables` / `retained_stats` と分析結果をプランの予算に含める。`CodeCache`（ORC の `ResourceTracker`）は [`ProcessMemoryBudget`](../../common/memory_budget.hpp) の `ScopedReclaimHook` に接続し、低予算 OOC 実行のメモリ圧迫時に実行中・再開待ちでないカーネルを自動回収して `RSS - tracked` の乖離を防ぐ。追い出し後も参照中の実体は解放までコード予算に残す。
- PGWire Extended Query（`Prepare` / `Bind` / `Execute`）などの反復実行では、完了後に状態と予約を解放したうえで `ExecutionFrame` のスロット配列を再利用できるようにし、点検索など短命クエリの起動負荷を抑える。
- 大判のハッシュ表・`TupleRowLayout` バッファ・区画作業領域の確保と破棄による 2 回目以降の OS ページフォールト税（`mmap` / `munmap`、マイナーフォールト、カーネルゼロ埋め、[60 §3.1](60-operator-inventory.md)）をなくすため、[`ProcessMemoryBudget`](../../common/memory_budget.hpp)（`kQuery`）配下に**フォールト済み大判スラブ再利用プール**を置く（6.7）。クエリ終了時は OS へ即座に返却せずフリーリストに保持し、使用中は `QueryMemoryGrant` で厳密に課金し、他プールや OOC の圧迫時にのみ `ScopedReclaimHook` で OS へ解放する。
- 実行側は開始時に Program の強参照を取る。無効化や追い出しは新規利用を止め、進行中の実行の寿命を縮めない。

**完了条件。** 呼び出し元の Plan 参照を手放した後、通常実行・EXPLAIN・キャッシュ格納の各場合で Plan の `weak_ptr` が失効する。`InstructionsOwnDataFlowAfterPlanDestruction`（[high_ir_test.cpp](../../executor/high_ir_test.cpp)）を拡張し、同じ Program を使う並行実行の独立性も検証する（8 章）。

### 4.10 並列とタスクの計画

並列の**計画**は LambIR のパスが見積り（4.8）から決め、**実際のワーカー数**は実行時に決める（2026-12-19 の決定）。

| 誰が | 決めるもの |
|---|---|
| LambIR のパス `ParallelPlan` | 確定したステージごとの並列度の上限、`BatchSizePlan` が許すタイル長とモーセルの範囲（4.16）、ハッシュ結合・集約・ソートの区画の数、ステージ・タスク間の完了・公開依存グラフ（従来の `StageWaveEnd` 全体バリアを置き換える `kDone` / `kReady` 依存）。結果は `stage` 命令と `task` 命令の属性に書き、EXPLAIN にも出す |
| 実行時（`PipelineExecutor`） | 上限の中での実際のワーカー数（メモリの割り当ての残り、同時に動く他のクエリ、cgroup、CPU の割り当て）と、タイル長、モーセルの配り方。見積りが外れた場合もここで吸収する |
| 生成したコード（LLVM） | 1 つのタスクを 1 スレッドで処理するループだけ。スレッドを立てたり、タスクを投げたりはしない |

**タスクも LambIR で表す。** スレッドプールに投げる粒度は、すべて LambIR の命令として見えるようにする。

- `stage` 命令: 1 モーセル分の「ソース → 演算子 → シンクの Consume」。モーセルごとに 1 タスクになる。
- `task` 命令（案）: ステージ以外で並列に動く処理。集約の Finalize、Grace ハッシュ結合の区画ごとの結合、外部ソートの併合など。区画ごとに 1 タスクになる。今はシンクの中に隠れている並列（master の並列 Grace など）を、ここに出す。
- `PipelineExecutor` は、下ろした後の PipelineGraph を通して `stage` と `task` を動かす。PipelineGraph はなくさない（2026-12-19 の決定）。

**実行の境界と細粒度 Work-Stealing。** `StageFormation` がステージの境界と融合範囲を確定する。`ParallelPlan` はデータ、状態の完了・公開、領域の呼び出し、フィルタの依存を合わせて実行依存グラフを作る。従来の wave 単位の一斉バリア（`StageWaveEnd`）は廃止し、状態ごとの `kDone` → Finalize・公開 → `kReady` の依存カウンタが満了した時点で後続ステージ・タスクを即時解放し、実行可能な全ステージのモーセルと全タスクの区画を単一の細粒度 Work-Stealing キューから供給する（6.7。L1a の再計画境界が有効な点でのみ明示的な同期点を置く）。実行時は上限より少ないワーカーでも全区画を処理する。区画数とワーカー数を同一視しない。

- 状態の並列更新は、区画の排他的な所有、ワーカー別の部分状態と Combine、または検証済みの同期方式がある場合だけ許す。未完了のタスクや失敗したタスクから `kReady` を生成しない。
- スピルで所有権を移すときは、処理済み位置、区画、世代、未読の出力を引き継ぐ。旧所有者と新所有者が同じ範囲を処理しない。再分割した場合は子区画の完了を待って親を完了にする。
- 再開は最初の未処理位置から行う。生成コードから通常実行に戻る場合も、反映済みの更新を再実行しない。キャンセル・失敗時にはタスクを終了させ、最後の読み手が手放すまで公開状態と予約を保持する。[73 の実行契約](73-execution-contract.md) に従う。

**SIMD は明示的なベクタ型で出す。** `CodegenBuilder` が対象 CPU に適した幅の LLVM ベクタ型、マスク、Gather、ビット展開を生成する。自動ベクトル化だけに依存せず、AVX2 と NEON で同じ SQL の意味と端数処理を保つ。対応できない場合は通常実行を使う（6.1、6.2）。

**今あるものとの関係。**

| 今 | 一本化した後 |
|---|---|
| `LambCardinality::RequestedDop` | アクセス行数と出力行数の大きい方から基本上限を求める。未知と空を区別し、強制退避、実効 CPU、メモリ制限は実行ごとに再評価する。P4b でステージ単位へ拡張する |
| 集約の経路の `ComputeEffectiveDop`（[grouped_pipeline_lowering.cpp](../../query/grouped_pipeline_lowering.cpp)） | 同上 |
| 実行時の `ComputeStageDop`: ソースの `EstimatedRowCount` で並列度を絞る（[pipeline_ir.cpp](../../executor/detail/pipeline/pipeline_ir.cpp)） | 計画の上限を受け取り、メモリと実行時の事情だけで絞る。行数による判断は計画の側に移す |
| ブランチの `ir/exec/compiled_program.cpp`: 自分で `RunParallelTasks` を呼び、範囲の割り当てと併合をする | 移さない。並列は `PipelineExecutor` に任せる |

### 4.11 ランタイムフィルタ

ハッシュ結合のランタイムフィルタと RPT（Robust Predicate Transfer）の受け渡しを、LambIR の同じ命令と 1 本のパスで扱う（2026-12-19）。

**今の状態。** フィルタを作る仕組みが 2 つ、受け取り先を探す方法が 3 つあり、配置を全体として決める層がない。

| | 今 |
|---|---|
| 作る側 1: ハッシュ結合 | `OocHashJoinSink` がビルド側から `RuntimeFilterGroup` を作る。種類は完全な集合、最小・最大、ブルーム、ブロック化ブルーム、全拒否、文字列用（[runtime_filter.hpp](../../common/runtime_filter.hpp)）。小さいビルド側用（`small_build_runtime_filter`）と準結合のプローブ用（`semi_probe_runtime_filter`）の変種もある |
| 作る側 2: RPT | [ExtractRptForwardPlan](../../plan/rpt_transfer_pass.cpp) が束縛済みの結合キーと行数から転送の向きを決める。既存の結合ビルドに同乗するか、転送元の命令番号から独立した `OocTransferFilterBuildSink` を作る |
| 受け取り先の探索 1 | ハッシュ結合: lowering の中でプローブ側の葉をたどる（`runtime_filter_probe_target`、[pipeline_lowering.cpp](../../executor/pipeline_lowering.cpp)） |
| 受け取り先の探索 2 | RPT はリソース ID で宛先を指定する。`LowerHigh` の呼び出しごとに作る `RptLoweringTracker` が実行用のソースと結ぶ |
| 受け取り先の探索 3 | 実行時: `PipelineExecutor::AttachRuntimeFilter` が `RuntimeFilterTarget` でステージをたどり、通せない演算子があればやめる（`OperatorsAllowRuntimeFilterPushdown`、[pipeline_ir.cpp](../../executor/detail/pipeline/pipeline_ir.cpp)） |
| 使う側 | スキャンとストレージ: `scan_filter`、FullScan / IndexScan、TLCS、LSTable の `AttachRuntimeFilter` |

**命令。** フィルタは値の型 `kRF`（4.1。RelProgram の `kRF` と同じ）で表す。

| 命令 | 意味 |
|---|---|
| `rf.build %keys, kind, size` | キーの列からフィルタを作る。入力は結合のビルド側（ハッシュ結合のフィルタ）か、独立した受け渡しの入力（RPT）。種類（完全な集合・最小・最大・ブルーム・ブロック化ブルーム）と大きさは属性 |
| `rf.merge %rf1, %rf2, …` | 同一の比較規則で、同じビルドの区画は和集合、独立した必要条件は論理積として区別する。結合方法と入力の由来を属性に持つ |
| `rf.apply %rel, %rf, key_slots` | 受け取り先で行を絞る。関係の段では葉の直上に置き、ステージの段では融合したループの中の命令になり、圧縮列の段ではブロックやコードへの判定になる |

**パス `RuntimeFilterPlan`。** 次のことをまとめて決める。

- **どの結合からフィルタを出すか。** 見積り（4.8）のビルド側の異なり数とプローブ側の行数から、効果がありそうなものを選ぶ。
- **どの葉まで届けるか。** LambIR の入力辺に沿って、キーの列の出どころをたどる。ステージの逆探索は行わない。
- **種類と大きさ。** ビルド側の異なり数が小さければ完全な集合、値域が狭ければ最小・最大、それ以外はブロック化ブルーム。大きさは誤検出率の目標と異なり数から決める。
- **RPT の辺。** 結合グラフの上で前向き・後ろ向きの受け渡しを置く。`ExtractRptForwardPlan` が求めた辺をハッシュ結合のフィルタと統合する。

**意味の条件。** パスは次の場合にフィルタを置かない、または形を変える（7 章）。

- 外部結合で保存される側（行を落としてはならない側）には置かない。
- アンチ結合と NULL を区別するアンチ結合（`kAnti`、`kNullAwareAnti`）のプローブ側には、一致する行を残すフィルタを置かない。
- NULL のキーは等号結合で一致しないので、フィルタは NULL を落としてよい。ただし NULL を一致とみなす結合（IS NOT DISTINCT FROM など）では落とさない。
- 照合順序（`und:ci`）が結合とフィルタで一致すること（今の `StringRuntimeFilterBuilder` の大文字小文字を区別しない構築と同じ）。
- キーの型の変換（符号の有無、整数と小数）が結合と同じであること。
- 揮発性の式をキーにしない。

**共有と公開。** 共有 CTE は伝播の境界とする。4.7 の全利用箇所に対する証明がなければ、特定の読み手のフィルタを共有元に移さない。キー以外の式でも、移動によってエラーや揮発性の評価が消える場合はその演算を越えない。

- 区画ごとの `rf.build` は部分結果である。すべての対象区画からの書き込みが完了し、統合結果を公開した後だけ行を拒否できる。部分集合や未公開を「空集合」として扱わない。
- 必須の依存は `kReady` から `rf.apply` への辺にする。待たずに開始できるフィルタは任意と明示し、未公開なら全行を通す。後から利用する場合はバッチ境界で完全な公開状態を取得する。結合そのものの検査は維持する。
- 配置によって待ち合わせが循環する場合は、その配置を採用しない。`ParallelPlan` は必須の依存を満たす順序で実行する。TopN のように更新中の閾値を使う場合は、以後の更新でも拒否が正しいと証明できる場合に限る。

**実行時に残すもの。** 実際の構築、フィルタの公開、効きが悪いときに止める適応（`RuntimeFilterGroup::AdaptiveMode` の標本取りと迂回）。計画は LambIR、実測での調整は実行時という 4.10 と同じ分け方である。

**他の段とのつながり。**

- ステージの段: `rf.apply` は融合したループの中の命令になり、ブロック化ブルームの判定は明示的なベクタ型で出す（4.10）。キーのハッシュは結合や集約と使い回す（付録 A.2）。
- 圧縮列の段: 最小・最大のフィルタはゾーンマップに、完全な集合は辞書のコードに当て、ブロックを丸ごと読み飛ばす（付録 A.3）。
- TopN の閾値（今の K 番目の値）も、同じ `rf.apply` の形でスキャンへ渡す（付録 B.1）。スピルの再分割で作るブルームも同様（付録 B.2）。

### 4.12 実行中の再最適化

**実行済みの仕事を保存し、実測値を使って未着手の部分だけを計画し直す。** 実行中の `LambProgram` は不変とし、`PipelineExecutor` が安全な境界で、その実行に限って後続の計画を切り替える。初期対象は読み取り専用の SELECT とする。

| 段階 | 判断する場所 | 変更できる範囲 |
|---|---|---|
| L0 | 実行時 | 現行の計画が許すワーカー数、タイル長の段階調整、予約の調整、退避、偏りへの対処、任意フィルタの迂回。計画の世代は変えない |
| L1a | LambIR（wave 完了のブロッキング境界のみ） | `HashBuild` 完了・共有 CTE 公開・分散の封印単位採用など、実測が確定し下流が未着手の境界で、下流のメモリ要求、並列度上限、区画数、集約状態の表現、フィルタ配置、ステージ融合、生成コードを再設定する。物理演算子と結合順は保つ |
| L1b / L2（凍結） | — | 稼働中グラフの部分差し替え（L1b）と Cascades による結合順・アクセスパス再探索（L2）は実装対象外（凍結）とし、L0 + L1a の実測で回収不能な損失が実証された場合のみ再検討する |

#### 観測をどの推定に対応させるか

**現在の計測範囲。** 独立した [FilterOp](../../executor/detail/pipeline/pipeline_ops.cpp) は、元の `LambOrigin` と入力・出力の推定行数を受け取る。通常評価と JIT は、成功して適用したバッチの論理行数だけを同じ実行のワーカー間で合算する。選択を適用できず通常評価へ戻ったときは後者だけを数える。ワーカー終了後の実行ツリーには `lamb_filter`、`input_rows`、`output_rows` と既知の見積もりを表示する。入力未到達、走査への吸収、多重度を保持したまま通過する場合は欠測とし、全件棄却の出力 0 と区別する。

[PipelineExecutor](../../executor/detail/pipeline/pipeline_ir.cpp) は物理入力の終端を確認して初めて `observation=complete` とする。単一の共有カーソルでは実際に終端を返した読み取りが必要で、独立した並列読み取りでは全ワーカーの終端が必要になる。ブロッキングステージは公開に成功してから通知する。LIMIT、要求行数 0、他ワーカーからの停止指示、一時中断は終端の証明に使わない。通知前は `observation=partial` とする。完了は当該実行のフィルタ入力に限る。上流の実行時フィルタが除外した行や別の領域の起動へ外挿せず、この値だけでプランは切り替えない。

`RuntimeFacts` は `ExecutionFrame` が持つ。キーは計画世代、領域の起動、観測点、出力位置の組とする。観測点には `Finish` の採番から独立した ID を付け、元の関係演算とステージの対応を保存する。融合で測れなくなった中間結果は欠測とし、ステージの最終出力を代入しない。

```cpp
enum class ObservationKind { kPartial, kSampled, kComplete };
struct RuntimeFacts {
  ObservationKind kind;
  uint64_t input_rows, output_rows, completed_morsels;
  uint64_t state_bytes, spill_bytes;
  std::optional<uint64_t> distinct_keys;
  std::optional<KeyRange> key_range;
};
```

- 行数は推定と同じ論理行単位で数え、選択と多重度を反映する。消費した物理位置は再開用に別に記録する。退避後の再読込を入力の増加として数えない。
- 部分観測は処理済み範囲とともに記録する。標本には抽出方法と母数の情報を付ける。先頭のモーセルが偏っている場合があるので、部分行数を全体の推定行数と直接比較しない。
- 全区画の成功と公開を確認した時点で、その出力の行数だけを確定できる。近似 NDV（異なり数）は入力完了後も近似である。ワーカー間で重複し得る NDV を単純加算しない。値域や NDV は取得できたときだけ記録する。
- 観測は同じスナップショット、束縛、対象範囲の見積もりにだけ反映する。部分値や標本で行を除外しない。実測値は共有統計、キャッシュ済み Program、別の起動の推定に書き戻さない。

#### どこまで戻れるか

`StageFormation` は次の条件を満たす境界を `ReoptimizationPoint` として記録する。境界をまたぐ全入力が、公開済みで寿命を保持できるか、まだ開いていないこと。境界より後の処理が入力を消費しておらず、外部に効果を出していないこと。共有 DAG では、変更しない利用者への出力と所有権も保存する。

| 観測点 | 利用できる情報 | 制約 |
|---|---|---|
| HashBuild の Finalize 後 | ビルド行数、キー分布、表のサイズ | Probe の一致行数は未確定。既存の表を読める Probe だけを接続する |
| GroupAgg、Sort、共有 CTE の公開後 | 確定行数、出力幅、順序 | 未読の出力を引き継ぐ。破壊的な読み出しを開始したカーソルを巻き戻さない |
| Grace 再分割後 | 区画ごとのサイズと偏り | 所有権を確定した未着手区画だけが候補。処理済み区画と未一致行の記録を保持する |
| Scan、Probe、集約の途中 | 選択率、状態の増加率、退避予測 | L0 の調整と次の境界の判断に使う。カーネルを中断できても、処理中の状態を作り直せるとは限らない |

例えば 4.8 の Q65 で、集約中にメモリ不足が判明したら、まず既存の調整・退避機構を使う。集約完了後の再計画で、すでに発生した退避費用は取り戻せない。集約の方式を変えるには、その入力が集約開始前に観測できる境界が要る。観測のためだけに全入力を実体化しない。

#### 再計画と切り替え

**L1a（P4e）。** [現行の公開順序](../../executor/detail/pipeline/pipeline_ir.cpp) では完了済みステージが先頭から連続し、`ready_after` がその長さを使う。並行実行中の一組（wave）全体の正常終了と公開を待ち、完了部分を固定して未着手の後続を別グラフに構築する。旧グラフの配列や `PipelineStageState::layout` を書き換えない。新グラフ内の番号と依存を再計算し、旧グラフへの参照が必要な間はその所有者を保持する。再分割途中の区画だけの差し替えはこの段階では扱わない。

**L1b（凍結）。** 稼働中の独立した部分グラフの動的差し替えは、ステージ ID・依存辺・公開世代・読者追跡の複雑さに対して適用場面が限られるため実装しない。L1 は上記の wave 境界の L1a に限定する。

各 `ExecutionPlanVersion` は不変の Program、実行グラフへの対応、生成コード、引き継ぐ公開状態への参照を持つ。初期世代はキャッシュ済み Program を共有する。L1 用に、ステージ分け前の関係命令と境界との対応を保存する。変更のない部分は共有し、保持量を予算に含める。

1. 実行側が境界の後続タスクの配布を止め、対象の書き込み完了を確認する。L1a では wave をまたいだ実行を許さない。ワーカーを占有したまま、そのワーカーを必要とする処理を待たない。
2. 未着手部分の入力を `published.hash` や `published.relation` に置き換え、4.1 の `kReady` と実測値を対応付ける。実体への参照は実行側が解決する。スキーマ、行対応、順序、NULL、照合、符号、ハッシュ方式、レイアウト、区画と世代を検証する。ハッシュ表を自由に再走査できる関係とはみなさない。
3. `LambEditor` で候補を作り、`DefaultLambPipeline` の該当パスを再適用する。`Cardinality`、`MemoryEstimate`、`StageFormation`、`ParallelPlan` を再評価し、`VerifyLamb` と境界の互換性検査を通す。旧世代との共存中のピーク、退避領域、コンパイル費用を含めて資源を確認する。
4. 候補作成中は旧状態を消費しない。切り替え直前に世代、未着手条件、割り当て、期限を再確認し、実行の管理側が後続への参照と所有権を一度だけ切り替える。古い世代から遅れて届いた計測やコンパイル結果は新世代へ適用しない。
5. 公開前に候補を棄却したら、一時予約を返し、旧計画が有効ならそこから続行する。公開後は旧計画を再実行しない。実行自体のエラー、期限超過、キャンセルは呼び出し元へ伝える。旧コードと状態は最後のワーカー、読み手、再開待ちの参照が消えてから解放する。

同一のトランザクション、MVCC スナップショット、パラメータ束縛、文の期限を維持する。返却済み行、揮発性の式、評価済みの例外、外部結合の未一致行、半結合・反結合の照合状態、再帰 CTE の反復を再実行しない。これらを保存できない境界では切り替えを見送る。

#### 発動と費用

行数の過大・過小推定、退避の予兆、区画の偏り、低い除外率、並列度の不足は候補を調べる契機とする。安価な L0 で十分ならそこで終える。残存作業が少ない場合は候補の作成も省く。採用には、同じ時間単位で次の条件を満たすことを要求する。

```text
現計画の残り時間 > 候補の残り時間 + 停止・同期時間 + 再最適化時間
                   + 追加コンパイル時間 + 状態の引き継ぎ時間 + 不確実性の余裕
```

既に払った費用は両案から除く。起動前の判定では全費用を見積もり、採用直前には残る費用で再評価する。文ごとの試行回数と累積時間に上限を設け、同じ観測での再試行を禁止する。次の試行には十分な追加観測と改善幅を要求する。閾値は 11 章の測定で決める。

EXPLAIN には候補境界と引き継げる状態を示す。EXPLAIN ANALYZE には世代、推定と実測の範囲、発動理由、採否と見送り理由、再計画・コンパイル・停止時間、引き継いだ状態、変更前後の要求量と実際の割り当てを出す。

#### L2（凍結・将来の記録）

Cascades による実行中の結合順再探索（L2）は L1b と同じく凍結する。将来 L0 + L1a で不足が実証されて再検討する場合に備え、`LogicalOrigin` には関係集合、述語と適用位置、出力列の対応、結合種別、相関、順序、重複、評価順序の制約を保持できるよう設計上の余地だけを残す（旧 Plan の保持や SQL の逆生成は行わない）。

### 4.13 JIT と通常実行に共通のフック

`PipelineExecutor` が計測と中断を管理し、通常実行（Proxy）と `CodegenBuilder` が出力した LLVM IR を ORC でコンパイルしたカーネルは同じ終了規約に従う。JIT コード内でオプティマイザを呼び出さない。既存の [73 の処理済み位置と再開の契約](73-execution-contract.md) を使う。

```cpp
enum class KernelExit { kCompleted, kYield, kReoptimize, kCancelled };
enum class YieldReason { kTimeslice, kOutputFull, kMemoryPressure,
                         kSpill, kFallback };
struct KernelResult {
  KernelExit reason;
  std::optional<YieldReason> yield_reason;  // kYield のときだけ有効
  Continuation next;       // 最初の未処理位置と未読出力
  RuntimeFeedback delta;   // 前回報告以降に確定した分
};
StatusOr<KernelResult> RunKernel(TaskContext&, Continuation);
```

| 出口 | 実行側の処理 |
|---|---|
| `kCompleted` | 担当範囲の完了を報告する。全区画の完了とは区別する |
| `kYield` | 同じ世代で、時間枠終了なら再配布、出力満杯なら消費待ち、メモリ逼迫なら回収、退避要求なら移管、`kFallback` なら互換な通常実行に引き継ぐ。復帰だけでは再計画しない |
| `kReoptimize` | 実行側へ再評価を要求する。4.12 の境界と採用条件を満たさなければ同じ世代を再開する |
| `kCancelled` / 失敗の `Status` | キャンセル、期限超過、実行エラーを伝播する。失敗を再計画で隠さない |

**機械語 ABI。** 上の `RunKernel` は C++ 側の窓口とする。生成関数は例えば `uint32_t (*)(const KernelInput*, KernelState*, KernelOutput*, KernelProgress*)` とし、戻り値は終了または失敗の固定幅コードとする。C++ 側で既存の `Status` に変換し、SQL エラーと資源不足を区別する。例外は境界を越えない。

- ABI 版ごとに呼出規約、フィールド幅・オフセット・整列、列と NULL ビット、選択位置、容量と長さの単位を固定する。C++ の配置と LLVM のデータ配置を照合し、相違があれば接続しない。
- 入出力は呼び出し中に有効な借用ビューとする。所有参照はフレームが保持し、再配置可能な領域は再開時に基点を渡し直す。呼び出し中に再配置する処理では古い参照を失効させ、再取得する。C++ コンテナや所有型を ABI に出さない。
- `KernelProgress` は 4.1 の確定単位に従う。1 対 1・N 対 1 の演算はタイル境界（予約先払い・水位ロールバック）または確定済みの論理行接頭辞でのみ停止し、命令途中の状態を保持しない。行の途中位置（`(入力論理行位置, 一致列または要素内の次オフセット)` と未一致出力済みフラグ）を持つのは 1 対多の `join.probe` と `unnest` に限る。SWC とソフトウェアパイプライニングの未完了レーンは戻る前に必ず排出する。

**計測。** 入出力行数、完了モーセル数、状態の増減、退避量は既存のバッチ処理と状態管理から取る。ワーカー内で集計し、バッチまたはモーセル境界で差分を一度だけ報告する。保持バイト数は現在量とピークを区別する。生成ループには行ごとのフック、共有 atomic、計測専用の走査を追加しない。フィルタの除外率や NDV は利用可能な観測だけを使う。

**中断。** 既存の期限・回収確認と合わせて、タイル境界（1 対多演算では出力タイル満杯時の要素境界）で要求を確認する。`Continuation` には計画世代、タスクと区画、次の入力位置、1 対多演算の一致・要素オフセット、未読出力、必要な所有参照だけを保持し、未排出 SWC や取得途中のグループ ID は持ち越さない。

**コードの寿命。** 継続位置は元の世代と互換なカーネルだけが読める。途中の処理を新しいレイアウトへ移さない。再コンパイルを見送る場合は、同じ契約を満たす通常実行で未着手の仕事を開始できる。実行中の関数や再開待ちのコードを解放しない。生成コードの切り替えだけでは関係演算の再計画を発動しない。

### 4.14 物理的な性質と表現の選択

同じ論理値をどの形でどこに置き、いつ変換するかを決める。次の六つをパス間の共通契約にする。各節の型名は役割を表す。既存の情報は参照して使い、同じ統計やスキーマを命令ごとに複製しない。

| 契約 | 答える問い | 主な利用者 |
|---|---|---|
| `PhysicalFacts` | 入力の順序、区画、一意性、行配置のどれが保証されているか | Sort、Join、集約、Window |
| `Representation` | どの表現のまま処理でき、どこで変換が要るか | 列の生存、スキャン、融合 |
| `AggregateCapabilities` | 状態に対してどの操作が意味を保つか | 部分集約、ROLLUP、Window、分散実行 |
| `Guard` | 実行時に何を検査すれば特化した命令を使えるか | 型縮小、NULL、辞書、密な表 |
| `CostModel` | 固定した物理プランの中でどの実装が安いか | 表現、融合、並列計画、再最適化 |
| `OptimizationTrace` | どの前提で候補を選び、実測とどれだけ違ったか | EXPLAIN、回帰試験、パス再生 |

#### PhysicalFacts

各命令は入力辺ごとの要求（Required）、各結果で保証する性質（Provided）、入力から引き継ぐ条件と列対応（Preserved）を定義する。`OrderFacts` はこのうち順序を扱う分析とする。要求を満たさない場合は変換を明示するか、その候補を棄却する。保証を証明できなければ不明に戻す。

- 順序にはキー列、方向、NULL の位置、照合、全体か区画内かを含める。キーごとの連続性と全体の整列を区別する。区画ごとに整列しても単純な連結では全体の整列を保証できない。
- ハッシュ区画にはキーの式と型、等値性、NULL、符号、正規化、ハッシュ関数と seed、使用ビット、区画数、所有者の対応を含める。分散ノードへの配置とノード内の区画は別の範囲で検証する。Cascades の配置情報を取り込み、実行場所の違いを無視して同じ区画とみなさない。
- 一意性にはキー集合、NULL の扱い、成立範囲を付ける。NDV が行数に近くても証明にならない。行 ID の単調性、列の連続性、辞書の同一性、借用元の寿命も、利用先まで維持できる場合だけ伝える。

例として、結合出力が `item_sk` で区画化され、同値なキーが必ず同じ所有者に届くなら、後続の `GROUP BY item_sk` は区画内で完結する。`(item_sk, store_sk)` の組でハッシュした出力では同じ `item_sk` が別区画に分かれ得る。後者では再分割または部分状態の併合を残す。

#### Representation

現行の PAX（[`pax_chunk.hpp`](../../table/pax_chunk/pax_chunk.hpp) の 11 方式 `0..10`）と TLCS（[`tlcs_file.hpp`](../../table/tlcs_file.hpp) の 14 タグ）は高々 2 段の閉じた合成であるため、領域ごとにヒープ確保を伴う汎用ポインタ木 `Node<L>`（[40](40-high-spec-v0.1.md) の旧案）は作らない。圧縮方式・ビット幅・基準値・辞書参照・`visibility`（`AllVisible | Bitmask`）を収めた**固定サイズの値型ディスクリプタ**を `Representation` に直結させる（6.6）。

P3b から `RepresentationPlanning` はこのディスクリプタ上で `Flat`、`Const`、等差列（`Sequence`）、`DictCodes`、`Rle`、`ForBitPack`、`Alp`、`Delta`、`FsstOrFront`、`Opaque`、および選択・間接参照・反復・遅延取得用の行 ID を区別する。命令が受け取れる入力と生成可能な出力を列ごとに列挙し、論理型と `DomainId` は 4.1 に従う。`decode`、`flatten`、`compact`、`gather`、`materialize`、`translate_dictionary`、`expand_runs` を明示し、順序、重複、NULL、`visibility`、物理行位置への影響を検証する。P6 で圧縮演算を導入するまで、扱えない表現には既存の変換を明示する。

例えば辞書を述語と集約の両方が読めれば、コードを絞って集約し、最後に結果だけを復号する。共有する利用者が全員 Flat を要求する場合は、一度だけ復号して共有する案とも比較する。変換の回数だけでなく、借用で解放できなくなる元ブロックの大きさ、再利用回数、同時に生きる変換結果を費用に入れる。利用者が異なる表現を要求する場合は辺ごとに選び、不要な列を共有のために復元しない。

**ウォームキャッシュでの狭幅・圧縮維持と Compressed Materialization。** [`TlcsFile`](../../table/tlcs_file.hpp) のウォーム列キャッシュ（`StreamCacheShard`）では、1/2/4 バイト幅の整数・日付や `ForBitPack` / `DictCodes` を一律 8 バイト配列（`int64_t`）へ拡幅して保持することをやめ、狭幅または正規圧縮表現のままキャッシュして 2 回目以降のメモリ帯域・LLC 占有・SIMD レーン密度を維持する。同様に、ブロッキング演算子（HashJoin・GroupAgg・Sort・Window）が共有する [`TupleRowLayout`](../../executor/detail/ooc/tuple_row_layout.hpp) は `NUMERIC`・独立した時刻型・`ARRAY`・`STRUCT` を含む全型を覆って `Row` への退避を完全になくし、列の値域証明・ブロック要約に基づく 1/2/4 バイトの狭幅スロット詰めと複合キーの単一 `u64` / `u128` パック（Compressed Materialization）を `WritePlan` と連携して適用する（6.7）。

### 4.15 集約状態の能力と実行時ガード

#### AggregateCapabilities

集約の実装が入力型、照合、DISTINCT、順序指定、NULL、数値の評価規則に対して保証できる操作を宣言する。`StateBindings` で解決し、同じ宣言を部分集約、退避、Window、分散実行で使う。関数名の分岐を各パスに持たせない。

| 能力 | 許す変形と必要な条件 |
|---|---|
| 部分状態の併合 | 部分状態を合成して一度だけ確定する。任意順の併合、入力順を保つ併合、併合不可を区別する |
| 直列化・復元 | 状態を欠落なく退避・復元できる。併合の可否とは独立に検査する |
| 逆更新 | フレームから外れる行を取り除ける。必要な補助状態や誤差の条件を含める |
| 重み付き更新 | 同一行を指定回数だけ順に評価した場合と、値、途中の桁あふれ、最初のエラーが一致する |
| 重複への不変性 | 重複の除去で結果と評価が変わらない。DISTINCT の部分集合どうしの重複も考慮する |
| 順序・決定性 | 順序、同順位、併合順による丸め、反復実行時の再現性を満たす。必要な順序を保証できなければ変形しない |

ROLLUP では最も細かいグループの AVG を SUM と非 NULL 件数の状態で保持し、上位へ併合する。平均値同士を平均しない。実データの NULL、GROUPING のビット、空入力、同じ集合の重複を維持する。COUNT DISTINCT の部分件数を単純加算しない。STDDEV の部分状態や移動窓の逆更新も、既存の数値契約と差分試験を満たす方式だけを許す。出力の各集約が必要な能力を持つか検査する。

**`SUM(INT64)` の順序非依存化（`Int128` 累積＋最終 `INT64` 範囲検査）。** `SUM(INT64)`（および整数 `AVG` の分子和）は `ExactF64Sum` と同様に、途中経過を符号付き 128 ビット整数（`Int128`）で順序非依存に累積し、グループごとの最終和が `INT64` の範囲外のときだけ桁あふれエラーを返す定義に統一する（導入時に `AST` 基準および [式評価の規約](../expression_evaluation.md) を同一変更で更新する）。これにより走査順による途中溢れの揺れをなくし、単機並列集約・重み付き更新・圧縮集約（`For` の `b * n + SUM(child)`）・分散の届き次第の順不同併合（[75 §4.8、7](75-distributed.md)）をすべて結合的・可換にする。

#### Guard

型、信頼できる制約、成立済みの述語、現在のブロックの正確な要約から、適用範囲付きの証明を得る。ANALYZE 統計や標本は候補選びに使う。証明がない場合は `guard(condition, specialized, fallback)` で同じ入力への通常演算を残す。通常演算は正規の命令から生成する。両領域の出力型、行対応、NULL、効果、エラー順を一致させる。

- 検査はブロックやバッチの境界で状態更新前に行う。値域外、NULL 混入、辞書変更、非一意キーなどで不成立なら、未処理範囲を通常演算で処理する。特化側で一部を更新してから同じ入力を繰り返さない。
- 整数の縮小には入力、符号変換、中間積、累積器の初期値と途中の全結果の証明が要る。足りない演算だけ幅や検査を維持する。CASE のマスク化で非選択レーンの例外を発生させない。
- ブロックの保証を後続ブロックへ持ち越さない。状態を小さく確保する場合は状態の全寿命を覆う証明、または予算内で拡張できる方式を要求する。ガードの不成立は通常の分岐とし、毎回 L1 再計画を起動しない。

### 4.16 データ移動の費用と CPU キャッシュに合わせた粒度

`CostModel` は演算数に加え、参照、復号、コピー、再分割、退避と再読込のバイト数、ランダムアクセス、同期、タスク配布、コンパイルの費用を見積もる。`materialized_bytes` など内訳と総量を重複加算しない（[73](73-execution-contract.md)）。時間へ換算する係数は実測で校正し、並列区間の経過時間には最も遅い区画と共有帯域の制約を含める。ピーク常駐量とキャッシュで再利用する範囲は分けて求める。

#### 四つの粒度

[50 §5.3](50-pipeline-layer.md) の生存列数からバッチ長を求める案を、可変長列、融合した区間、複数ワーカーの共有に広げる。ここでいう L2、L3 は CPU キャッシュを指す。

| 単位 | 決めるもの | 主な制約 |
|---|---|---|
| ストレージブロック | 読み出し、圧縮の判定、デコードの範囲 | 既存の格納形式。キャッシュ調整でファイル形式を変えない |
| タイル（チャンク内の処理範囲） | ループ内でまとめて処理する行数 | 生存列、選択、作業領域、SIMD 幅、各命令の行数上限。再利用の多い範囲を L2 に収める |
| モーセル | ワーカーに一度に配る仕事量 | 複数のタイルを束ね、配布費、負荷の偏り、期限確認と中断の遅延を調整する |
| 区画 | 同じキーを処理する状態の範囲 | ハッシュ表、集約状態、共有 L3、再分割費用、退避の単位 |

大きな入力チャンクを受け取っても、選択と列のビューを使って小さいタイルに分けられる。圧縮のままブロック全体を判定し、通過した行だけをタイルで処理する。切り出すためのコピーを増やさない。逆に細い列では複数のチャンクを一つのモーセルで処理し、配布回数を減らせる。

#### ワーキングセットの見積もり

`BatchSizePlan` はステージ内の生存期間から、同時に必要なデータ量の最大値を求める。全入力を一度だけ順に読む走査と、同じ中間列や表を繰り返し参照する処理は分けて評価する。

```text
W(worker, n) = max over program points (
    その時点で使う入力・出力・一時列のバイト数
  + 選択・NULL・行 ID・ハッシュ・プリフェッチ中の領域
  + 再利用するワーカー専用状態と固定作業領域 )

各キャッシュ共有グループ g について
    sum(W(worker, n) for active workers in g)
  + g 内で再利用する共有状態の実バイト数
  ≤ g の容量 × 利用目標率
```

L2 と共有最終レベルキャッシュ（LLC、多くの環境では L3）ごとに、その階層で再利用する範囲を見積もる。L2 と L3 の容量を足さない。SMT の兄弟、同時実行ステージ、他のクエリとの競合への余裕を取る。同じ物理バッファを参照するビューは共有範囲内で一度だけ数える。疎な Gather は結果の幅だけでなく触れるキャッシュライン、可変長列は参照先、二重バッファは両面を含める。共有状態が大きすぎる場合はタイルを縮め続けず、区画化や融合の切れ目を検討する。

例として、1 MiB の L2 のうち 512 KiB を利用目標とし、各ワーカーの固定領域が 64 KiB、行当たりの生存量が 320 B とする。単独なら 1,433 行、同じ L2 を共有する 2 ワーカーなら各 614 行が計算上の上限になる。候補が 256、512、1,024 行なら、それぞれ 1,024 行と 512 行から評価する。これは計算例で、利用率や最適行数の固定値ではない。

#### 計画と実行時の調整

1. `StageFormation` が融合の候補ごとに同時生存量を求める。`ParallelPlan` は許容するタイル長、モーセルの範囲、区画数、並列度を一緒に比較する。キャッシュ容量は性能上の目標であり、`QueryMemoryGrant` と命令の上限は常に守る。
2. 実行開始時に CPU affinity、実際のワーカー数、利用可能なキャッシュの共有範囲と容量を照合する。異なる LLC 群を一律の容量と扱わない。配置を保証できない場合は移動先も含む保守的な値を使う。情報がなければ既存の既定値で動作する。機種固有の容量やコア番号を Program に固定しない。
3. 現行の [`kDefaultVectorSize`](../../expression/data_chunk.hpp) は 1,024 行で、[重み付き出力など](../../executor/detail/pipeline/pipeline_ir.cpp) に固定長配列がある。初期実装では上限内の分割から始める。1,024 行超の単一バッチは全利用者の容量、選択位置の幅、JIT ABI、課金を検査してから許す。呼び出し側の `max_rows` を守り、端数、順序、多重度、物理位置を保存する。
4. 実行時はバッチ境界で実測した行幅、選択率、処理速度、待ち時間を使い、許容範囲内で段階的に調整する。頻繁な振動を防ぎ、サイズ変更だけで再コンパイルしない。タイルが小さすぎて呼び出し費が支配する場合は拡大を許す。状態の配置を変える場合は 4.12 の境界を守る。
5. 出力待ちのバッチと予約量を制限し、消費側が遅ければ生産側の配布を抑える。消費側や退避に必要なワーカーと最低予算を残す。局所性のために同じ LLC 群での処理を優先しても、仕事の偏りや待ち合わせで進行を止めない。

### 4.17 最適化の記録と再生

`OptimizationTrace` はパス・規則名、領域、安定した観測点、計画世代、候補、成立した前提、適用または見送りの理由、見積もりの差を記録する。例えば `DenseAggregate` の見送り理由を「値域を証明できない」と「証明済みだが状態が予算を超える」に分ける。EXPLAIN には判断を、EXPLAIN ANALYZE には実際のタイル長、並列度、コピー量、退避量、ガード不成立回数、再計画時間を対応付ける。書き込みについては `WritePlan` の宛先、順序、所有権、分割段数、SWC 容量、ストア方針と、実際の排出回数・充填率を区別して示す。通常実行では行ごとのログを作らず、詳細記録は要求時に件数とバイト数を制限する。

診断・試験用に、版を付けた決定的なテキスト形式で命令、型、領域、状態依存、必要な物理特性、統計、対象 CPU の能力、パス順と `RuntimeFacts` を保存する。ポインタ、生成済み機械語、実行中のトランザクションや生の退避先を保存しない。外部入力は明示的な試験用データに束縛し、機密値は伏せる。欠けた入力に依存する結果の再現は主張しない。

再生は版と参照を検査し、`VerifyLamb`、通常のパス、同じ出口を使う。失敗したパスの直前からの再現、変更前後の比較、失敗例の縮小に使う。通常の SQL 実行に別経路を設けない。作業リストの上限に達した場合は、最後に繰り返した規則と対象を残す。

### 4.18 マテリアライズ先と書き込み方式

**出力の意味は命令で、物理的な書き方は `WritePlan` で表す。** チャンクの終端で常に中間表を作る必要はない。後続が入力列と選択をそのまま読めるなら、その場で渡す。再走査、共有、並べ替え、入力の寿命を越える保持が必要なときだけ、必要な列や状態を残す。

```text
%s = filter %block, %predicate
%h = hash.compute %key, %s

// 後続の要求に応じた出力例。各例は独立している。
buffer.append %out, %s, [%key, %payload]        // 選択の論理順で追加
join.build %table, %s, %h, [%key], [%payload]   // 同じキーの全行を保持
%g = agg.upsert %groups, %s, %h, [%key]         // キーごとの状態を取得
agg.update %groups, %g, %value                  // 多重度を反映して更新
```

`emit` は後続への受け渡し、`buffer.scatter` は指定位置への配置、`partition.scatter` は区画への振り分けを表す。`bitmap.set`、`sort.append` はそれぞれ集合とソート用 Run を更新する。`spill.append` は既存の `SpillStore` への退避を表し、入力の論理的な宛先と再開位置を保持する。`join.build` を `agg.upsert` のように重複をまとめる操作として扱わない。

| `WritePlan` の属性 | 選択肢と制約 |
|---|---|
| 宛先 | 連続バッファ、区画別バッファ、結合表、集約表、ビットマップ、Run、退避先。対象の状態 ID と列対応を指定する |
| 順序 | 入力順、区画内の入力順、指定キー順、順序要求なし。適用範囲と同順位の条件を併記する |
| 所有権 | 単一書き手、ワーカー専用、区画の排他的所有、重ならない予約範囲。共有 atomic 更新はその操作の並行性と公開規約を別途検証できる場合だけ許す |
| 配置方法 | 直接追加、通常のバッファ、ヒストグラムと累積和による Scatter。区画数、ハッシュのビット範囲、分割段数を持つ |
| 書き込みの集約 | なし、または Software Write Combining（SWC）。宛先ごとの容量、エントリ幅、アラインメント、端数の扱いを持つ |
| ストア方針 | `temporal`、`streaming`、`auto`。SWC と独立に選択する（4.20） |

最初は `WritePlanning` が上の判断をまとめて行う。`RepresentationPlanning` の列表現と利用者ごとの寿命を受け、`StageFormation` とともに中間出力を省けるかを調べる。`ParallelPlan` が所有者と作業領域を割り当て、`BatchSizePlan` が書き込みバッファ込みの生存量を検査する。候補が予算を超える場合は分割幅の縮小や通常の出力を選ぶ。実行中の実体やカーソルは `ExecutionFrame` が持つ。

**バルク DML 書き込みのバッチ接続（`Row` 変換の排除）。** `INSERT ... SELECT`、`CREATE TABLE AS SELECT`、`MERGE`、および一括外部キー検査・索引更新・TLCS 直接生成では、`SELECT` 側が生成した列バッチ（`DataChunk` / 列表現）を `kCommand` の境界で 1 行ずつ `Row` に戻す変換を極力なくし、`WritePlan` の宛先として書き込みシンクまで列バッチのまま直接受け渡す。

**出現順。** 入力順には選択の並び、重複、反復、結合の一致列内の位置を含める。並列出力は入力の論理範囲ごとに通し番号を持ち、順序が必要なら番号順に引き渡す。完了順やワーカー番号で連結しない。区画内の安定な振り分けだけでは全体の入力順を復元できない。下流が全体順を要求する場合は順序を復元する費用を含めるか、振り分けを見送る。順序要求がなくても LIMIT、短絡、例外、揮発性の評価を守る。

### 4.19 区画所有による並列ハッシュ構築

**振り分け先の範囲と、ハッシュ表を変更できる範囲を別々に決める。** これで各行の挿入に mutex や共有 CAS を使わずに済む。タスク取得、フェーズ間の完了確認、状態公開には同期が必要であり、実行全体の lock-free 性は保証しない。

現行の [整数キーの構築](../../executor/detail/pipeline/ooc_hash_join_sink.cpp) はワーカーごとに `KeyItem` を 64 区画へ振り分け、区画ごとにスロット範囲を排他的に更新する。範囲外への衝突は並列処理の後で解決する。複合キーでもバケットの先頭配列を範囲で分けている。まずこの所有規約を保ち、一時的な可変長配列への振り分けを比較対象にする。

#### 出力範囲を決める

再読可能な入力または保持済みの行 ID とハッシュを対象に、次の手順で連続領域を予約する。`m` は論理順の入力範囲、`p` は宛先区画、`H[m,p]` はその組の出力件数とする。

```text
base[p]    = sum(H[i,q] for all i and q < p)
begin[m,p] = base[p] + sum(H[i,p] for i < m)
end[m,p]   = begin[m,p] + H[m,p]
```

1. 各入力範囲の担当が独立にヒストグラムを作る。振り分けと同じ選択、キー正規化、NULL 規則を使う。可変長データはバイト数も数えるか、寿命を保証した固定幅の参照を運ぶ。
2. 累積和とバイト数の積の桁あふれを検査し、必要量を予約する。各担当は自分の半開区間 `[begin, end)` にだけ書く。途中の範囲超過と完了時の件数不足はエラーにする。隣の担当と同じキャッシュラインを共有する端では、互いの範囲を上書きしない。
3. すべての書き込みと端数の排出を終えてから、区画ごとの構築タスクへ渡す。区画内の入力順が必要なら、各範囲でも安定に書く。たとえば 2 範囲の件数が `(3, 1)` と `(2, 4)` なら、区画 0 は `[0,3)` と `[3,5)`、区画 1 は `[5,6)` と `[6,10)` に分かれる。

揮発性の式や破壊的な読み出しを二度実行しない。入力を保存する費用が高い場合は、ワーカー専用の有界な区画別ブロックへ一度だけ書き、封印したブロックを区画所有者へ渡す。ヒストグラムの領域が大きい場合も、処理する入力範囲の数を制限する。予算不足時は 4.10 の回収と退避に従う。

#### 表を構築して公開する

- 各区画の書き手は同時に一つとする。スロット、チェーン先頭、重複エントリ、可変長領域、件数の更新にも排他的な領域を割り当てる。共有配列の再確保や共有カーソルへの行単位の追加を避ける。
- 開番地法の探索が所有範囲を越える場合、隣の区画を並行して変更しない。未挿入の項目を保持し、全所有者の完了後に衝突を解決する。再配置や拡張時にも既存の探索規則を守る。
- 区画取得順に依存せず、重複キー、一致列、NULL 安全な比較、外部結合の未一致行を保持する。全範囲の完了、衝突解決、フィルタ構築を確認してから `kReady` を公開する。部分区画を完成した表や拒否用フィルタとして使わない。

### 4.20 Software Write Combining とストア方針

多数の宛先へ小さな追記が交互に発生し、各宛先では連続して書ける場合に、ワーカーごと・宛先ごとに短い配列を持つ。まず `partition.scatter` に適用する。最終ハッシュスロットは衝突解決と読み戻しが必要なので、隣接する領域として一括で上書きしない。

```text
入力 → ハッシュと行 ID → ワーカー専用 SWC バッファ
     → 予約済みの区画別連続領域 → 区画所有者が表を構築
```

- 固定幅のエントリを順に追加し、次が入らなくなる前に有効な範囲をまとめて書く。満杯でない配列はタイルをまたいで保持してよい。借用した行 ID や文字列は排出まで元データを保持するか、借用が切れる前に排出する。
- キャッシュライン長を `L`、エントリ幅を `E` とする。例えば `L = 64 B`、`E = 16 B` のハッシュと行 ID なら 4 件で 1 ラインになる。件数とカーソルは別配列に置く。`E` が `L` を割り切らないときは複数ラインの単位や通常ストアを比較する。先頭の非整列部分と末尾の端数は有効バイトだけを書き、パディングを出力に数えない。
- `QueryMemoryGrant` にデータ、カウンタ、カーソル、整列の余白、ヒストグラム、転送中のブロックを課金する。4.16 の生存量にも含める。1 宛先 64 B なら 64 区画で 4 KiB、4,096 区画で 256 KiB が **1 ワーカーのデータ部だけ** に必要になる。12 ビット一括と 6 ビットずつの二段分割を比較する。後者は各段 4 KiB だが再走査と中間出力が増える。
- `temporal` は直後に読む出力や頻繁に更新する表に使う。`streaming` は再利用までが長い大量の連続出力で検討する。`CodegenBuilder` は対象 CPU の対応、整列、完全なラインの書き込み、公開前に必要な順序保証を満たせる場合にだけ non-temporal store を使う。それ以外は通常ストアに下ろす。SWC 単独の効果と分けて測る。

#### 未出力データの事前排出と再開

カーネル実行中は `受取済み = 反映済み + 未排出` を宛先ごとに保ち、**カーネルから戻るあらゆる境界（`Yield`・ワーカー交代・退避・再分割・公開）の手前で必ず未排出分を排出（drain）して `未排出 = 0` にする**。未排出の SWC 配列を `Continuation` に載せてワーカー間で引き継ぐことはしない。排出先の確保後、書き込みが確定した部分だけカーソルと件数を進める。

| 境界 | 必要な処理 |
|---|---|
| Yield・ワーカー交代 | カーネルを抜ける前に全宛先の端数を排出し、反映済みの書き込み位置と所有範囲だけを継続状態に残す |
| 退避・再分割 | 端数をすべて排出してから所有権を移管し、書き込み成功後に旧所有者の予約を返す。排出不能な場合は未確定のタイル増分を破棄して退避後にタイル先頭から再開する |
| Combine・Finalize・再計画の切り替え | 全ワーカーが排出完了（`未排出 = 0`）であることを確認し、件数と完了を照合してから公開または世代切り替えを行う |
| 失敗・キャンセル | 未公開の書き込みと未排出バッファを破棄し、参照と予約を返す。失敗した区画から完了を発行しない |

共通の区画別書き込み処理は既存のシンクと [RecursivePartitioner](../../executor/detail/ooc/recursive_partitioner.cpp) の境界で実装する。通常実行と JIT が同じ予約・排出・公開規約を使う。演算子固有のキー比較、集約、退避形式はそれぞれの所有者に残す。

## 5. 関係の段のパス（lowering と Plan から移すもの）

| 今の場所 | パス | 照合する形 | 注意 |
|---|---|---|---|
| `LambEditor::RemoveRedundantFilters` | `RedundantFilter` | `filter` の連言のうち、入力で成り立つもの | 今の条件をそのまま移す（揮発性の呼び出し、パラメータ、`predicate_enforced`） |
| `AnalyzeLiveness`（`RunLambPipeline`） | 分析 | — | パイプラインの最後に必ず計算する |
| `HighProgram::PlanConsumerHints` | `RankingLimit` | `filter(順位列 ≤ / < / = 定数)` ← 多重度を保つ `map` / `alias` ← `window` | 間に別の述語や計算する射影があれば適用しない（同順位の組を丸ごと捨てるため） |
| `HighProgram::PlanConsumerHints` | `TopNIntoReduce` | `topn` ← `map` / `alias` ← `reduce` | WITH TIES、HAVING、すでに上限があるもの、グループキーのないものは対象外 |
| `HighProgram::PlanConsumerHints` | `VectorRangeIntoScan` | `filter(コサイン距離の範囲)` ← `alias` ← `scan` | 元のフィルタを残す。共有、ロック、行数制限、揮発性のある場合を除く。再利用時はパラメータ依存の範囲を固定しない |
| `HighProgram::AnalyzeOrder` | `DistinctToUniqueAdjacent` | `distinct` の入力が全列で順序付き | 全列の置換と照合順序を検証する。部分キーや DISTINCT ON は除外する |
| `ExtractRptForwardPlan(program)` | `RuntimeFilterPlan`（4.11） | 結合の命令とキーの辺 | 共有・複数利用の入力を越えない。ハッシュ結合のランタイムフィルタとの統合が残る |

## 6. ステージと圧縮列の段（ブランチから移すもの）

| ブランチの部品 | LambIR での扱い |
|---|---|
| `RelProgram` の値と命令 | ステージの値の型（4.1）とステージの命令の種類。`stage` 命令の領域の中に置く |
| RelProgram の組み立て（物理プラン → RelProgram） | パス `StageFormation`。関係の命令を、ステージの命令を持つ `stage` 命令へ下ろす。今の PipelineGraph のステージ分け（`pipeline_lowering.cpp`）と同じ規則で切る。切り方を 2 通り持たない |
| RelProgram の検証 | `VerifyLamb` のステージの命令の検査 |
| `interpreter.*`、`low/low_ir.*` | 移植しない。通常実行が JIT との比較対象になる。汎用 Low IR の Builder、検証器、インタプリタは持ち込まない |
| `low/lower.*`、`low/llvm_backend.*` | ループ展開と LLVM 対応の知見を使い、`stage` から `CodegenBuilder` で直接生成する。`LFunction` を経由する処理は移さない |
| `exec/compiled_program.*`、`exec/runtime.*` | 必要な ABI とランタイム呼び出しを既存の実行部品に統合する。独立したスケジューラ、Low 解釈への切り替えは移さない |
| `segment.*`、`nested.*`、`ordered_agg.*` | ステージの命令とその実行時の部品。master にすでに同じものがあれば master のものを使う（70 §8.38 と同じ扱い） |
| 圧縮列の表現と規則（[40](40-high-spec-v0.1.md)） | ポインタ木は組まず、固定サイズの値型ディスクリプタとして `Representation`（4.14）に直結させる。SubRegion 単位の圧縮評価と後段の融合ステージを 2 段に分け（6.6）、書き換え規則は `LocalRewrite` として書く |

移すときは、master の実行エンジンの部品を置き換える分だけを移す（一つ入れたら一つ消す）。ブランチの 1.9 万行をそのまま足すと、コード量の上限（25 万〜30 万行）を超える。

### 6.1 CodegenBuilder による LLVM IR の直接生成

**JIT の入力は検証済みの `stage` 領域、出力はそのステージに接続するカーネルである。** 汎用 Low IR とそのインタプリタは移植しない。独自の命令配列を作ってから LLVM に写す工程を省き、LLVM の版差とターゲット依存の処理をコード生成側に閉じ込める。

**現在の接続範囲。** `RunLambPipeline` で検証した整数比較のうち、走査側で消費されず [FilterOp](../../executor/detail/pipeline/pipeline_ops.cpp) に残ったものを対象とする。実際の列位置と型を確認し、既存の昇格しきい値に達した時点で [CodegenBuilder::EmitSelection](../../expression/jit.cpp) が直接 LLVM IR を生成する。ORC のキーはカーネル種別、比較演算、NULL ビットマップの有無を区別する。入力アドレスと比較値は呼び出しごとに渡す。実行は入力順に uint32 の行番号を書き、戻り値の件数だけを一括で公開する。バッチの途中で停止する処理はまだない。

昇格しきい値は同じ実行の同じフィルタを担当するワーカー間で共有する。入力の検証を通ったバッチ単位で行数を加算し、昇格済みのワーカーは加算をやめる。キャッシュから再実行するときは行数を引き継がない。

チャンク内で選択を更新する場合、既存の選択ベクトルを生成コードへ渡す。バッチの入口で連続走査と間接参照を分け、値と NULL ビットを物理行番号で読み、同じ物理行番号を入力順に重複も含めて別の領域へ出力する。新しいチャンクへコピーする場合は論理行番号が必要なので、選択済み入力には通常実行を使う。

LLVM 無効時、混在型、定数列、符号の不一致、ビットマップの不足、コンパイル失敗時は同じ演算の通常実行を使う。実際に完了した呼び出しを `lamb_select_jit_batches` に数える。従来の制御 JIT の `llvm_stages` はこの数に含めない。P5a のうち整数比較をここで先行検証する。

**整数の射影。** 符号付き INT64 の列と定数を使う `x + c`、`x * m`、`(x * m) + c` を対象にする。積和では乗算と加算をそれぞれ検査し、中間の積があふれた場合も結果を採用しない。`(x + c) * m` のように演算の順序が違う式は変形しない。`ProjectOp` が実際の入力スキーマで再照合する。共通部分式の共有を必要とせず、全出力を列単位で評価できる場合に [CodegenBuilder::EmitProjection](../../expression/jit.cpp) の検査付きカーネルを利用する。ORC では同一コードを共有し、乗数と加数は実行ごとに束縛して呼び出し時に渡す。通常の式 JIT と重複してコンパイルしない。

名前と型が一致し、論理行数が `kDefaultVectorSize` 以下の平坦な整数列に適用する。選択ベクトルと NULL ビットマップの有無でループの入口を分ける。物理行から値と NULL を読み、論理行順に値と NULL を書く。未選択行と NULL 行の値は桁あふれ判定に含めない。桁あふれを検出したら一時出力を破棄し、同じ式の通常評価に戻ってエラーを確定する。全列が成功するまで出力の公開と入力列の所有権移動を保留する。`lamb_project_jit_batches` は列ごとのカーネル呼び出し数で、桁あふれで破棄した呼び出しも含む。

これらは P5a の一部の先行検証である。共通の中断・再開 ABI、P3〜P4 の汎用の領域とタスクの検証は残る。

| 担当 | 責務 |
|---|---|
| LambIR のパス | 融合範囲、タイル、物理表現、SIMD 化の可否、ガード、状態の所有権、SWC とストア方針、再開可能な境界を決める |
| ステージのコード生成 | 領域と入力の対応をたどり、ループ、分岐、状態更新、ランタイム呼び出し、4.13 の共通出口を `CodegenBuilder` で組み立てる |
| `CodegenBuilder` | LLVM の `IRBuilder` を包み、基本ブロック、φ、ベクタ、マスク、検査付き算術、メモリ操作、intrinsic をその場で LLVM IR に発行する |
| LLVM と ORC | LLVM IR の検証・最適化、命令選択、レジスタ割り当て、機械語生成とコードの寿命管理を行う |
| `PipelineExecutor` | 同じ `PipelineGraph` で通常の C++ 実行と生成カーネルを使う。ワーカー配布、grant、退避、状態の公開、再計画を管理する |

`CodegenBuilder` は生成中の LLVM 関数への操作を提供する。生成中だけ必要な `LambValue` と LLVM 値の対応、ブロックへの参照、診断用の命令位置を持てる。独自の SSA、命令番号体系、検証器、最適化パス、実行器は持たない。LLVM の型を LambIR の命令、分析、通常実行の公開ヘッダに出さない。

`StageCodegenOptions` はベクトル化の可否、先読み戦略、展開数の許容範囲、ストア方針を持つステージ属性とする。ステージ生成側が対象 CPU と許可範囲から具体的な幅、展開数、端数ループを選ぶ。`CodegenBuilder` は指定された操作を発行する。これらの属性に命令列や制御フローを格納しない。

```cpp
// 検証済みの整数加算を生成する例。各呼び出しが現在の LLVM 関数を更新する。
auto a = builder.MaskedLoad(lhs, active);
auto b = builder.MaskedLoad(rhs, active);
auto sum = builder.CheckedAdd(a, b);
auto failed = builder.And(active, sum.overflow);
builder.BranchIfAny(failed, checked_exit, commit);
```

上の例の `active` は選択、末尾、NULL を考慮した加算対象である。`commit` は単一式の例であり、複数式の融合では 4.1 の順序で最初のエラーと確定可能な範囲を求めてから書き込む。非選択レーンの読み出しを避け、NULL の出力は選択外と区別する。アラインメント、非別名、桁あふれなしなどの属性は証明できた範囲にだけ付ける。融合やガードの判断を生成時にやり直さない。

### 6.2 検証、公開、通常実行への復帰

1. `VerifyLamb` で列・行対応、効果、所有権、公開と再開の条件を検査する。カーネルの入出力、状態レイアウト、ABI 版、対象 CPU を確定する。実行固有のアドレスはフレーム経由で渡す。
2. JIT 対象のステージだけを生成し、`llvm::verifyFunction` と `llvm::verifyModule` で検査する。最適化後のモジュールも公開前に検証する。検証失敗はステージと LambIR の命令位置を添えて記録し、不正なコードを登録しない。試験では生成失敗を通常実行の成功で覆い隠さない。
3. ORC でコンパイルした関数は ABI と計画世代の互換性を確認してから対応するステージに接続する。生成時間、LLVM の最適化時間、機械語生成時間、保持量を区別して測る。再計画時は変更されたステージだけを再生成し、互換性のあるコードを再利用する。
4. LLVM 無効ビルド、移行途中の未対応命令、予算不足、生成の見送りでは、同じステージを通常実行する（6.5 の完了後はスカラー式の未対応によるステージ全体の退避をなくす）。実行開始後に戻れるのは 4.13 の処理済み位置と未読出力を保存できる場合だけである。実行時の SQL エラーをコンパイル失敗として再試行しない。

[73 の現行契約](73-execution-contract.md) にある `LowProbe`、`LowState`、式評価の `LowProgram` は個別の実装であり、今回外すブランチの汎用 `LFunction` とは区別する。これらを LambIR と LLVM の間の必須工程にはしない。既存の利用者には従来の契約を維持し、同等性を確認した単位で重複する生成処理を置き換える。

### 6.3 既存 JIT の移行とコードの再利用

| 現行の部品 | 移行先と削除条件 |
|---|---|
| `LowControl` | 廃止済み。ステージ内のバッチ制御は演算子の入力条件から `CodegenBuilder::EmitBatch` が直接生成する。各演算子の処理はまだ関数表経由で呼び出す。初期化・配布・確定・公開は Executor の `StageFrame::Run`、文の効果は `ExecuteCommand` が担当する |
| `LowProbe` / `LowState` | 探索・挿入と検査後の状態更新の規約を共有する。頻出処理はステージに展開し、退避などは既存の C++ 処理を呼ぶ。単独の利用者を確認してから重複生成を消す |
| 式の `LowProgram` / `BytecodeProgram` | `AST` を意味の基準として維持しつつ、スカラー式をステージの SSA 命令に一本化する（6.5）。全式の対応と短命クエリでの通常実行速度を確認した段階で、`LowProgram` → `BytecodeProgram` の順に吸収して削除する |

生成要求の宛先は実行世代とステージ ID で照合する。旧世代宛ての完了通知で新世代を更新しない。コードの等価性は A.6 のキーで別に検証する。同じ ABI と意味を持つコードは別世代でも取得できる。`ExecutionPlanVersion` は接続したコードへの強参照を保持する（4.9）。

**初期実装は同期コンパイルとコード再利用。** P5a では固定幅整数の選択（Filter）と射影（Projection）を同じステージで直接生成する。P5b からハッシュ探索と集約更新へ広げる。互換なコードがあれば再利用し、未生成なら同期生成の費用を見積もる。残り処理量 × 単位当たりの短縮時間が、生成・最適化・機械語化・接続費と誤差の余裕を上回る場合に生成する。通常実行と各 LLVM 最適化水準を同じ入力で比較する。

**P5c の計測後に判断する候補。** 同期生成の待ち時間を回収できる見込みがあれば、非同期生成や実行中の昇格を評価する。実行と競合する CPU・メモリ、文の期限を考慮し、完了時に再判定して未着手モーセルから使う。コードの切り替えだけでは計画世代を変えない。

### 6.4 LLVM に任せる最適化と、生成側が渡す情報

LLVM は命令の並べ方、レジスタ割り当て、命令選択、定数の畳み込み、回数の決まった小さなループの展開を行う。ただし SQL の意味、値域、別名の有無は知らない。明示的なベクタ型で出したループは LoopVectorize の対象外になり、スカラーのループで得られていた複数の累積器による展開（interleave）も働かない。このため、並列の構造と前提はステージの生成側が決めて渡す。

| 生成側が決めて出すもの | 内容 |
|---|---|
| ベクタの幅とマスク | 対象 CPU と `StageCodegenOptions` から選ぶ（4.10、6.1）。非選択レーン、NULL、端数をマスクで表す |
| 累積器の数と展開の数 | 集約、比較、ハッシュの連鎖で、待ち時間を隠せるだけの独立した累積器を出す。数はレジスタ数とループ内の生存量（4.16）から決め、併合はループの外で 1 回だけ行う |
| ループの形 | 誘導変数 1 本、出口 1 つ。本体はタイル長を単位とする回数の決まった形にし、端数はマスク付きの 1 回の反復で処理する。早期の出口は 4.13 の共通出口に集める |
| 別名と整列 | 入出力バッファが重ならないこと、整列、範囲を証明できた場合だけ、`noalias` 属性または scoped alias のメタデータ、`align`、範囲の情報を付ける（6.1） |
| ループの印 | 生成側で展開・ベクタ化したループには `llvm.loop.vectorize.enable` を false にし、展開の数を固定する場合は `llvm.loop.unroll.count` または `llvm.loop.unroll.disable` を付ける。LLVM に展開を任せるループには印を付けない |
| 先読みと gather | 先読みの距離、gather とスカラーの集め方の選択は、選択率と参照の広さ（4.14、4.16）から生成側が決める |

**浮動小数点の並べ替え。** fast-math の印（`reassoc` など）は、結果が足す順番に依存しない累積にだけ付ける。範囲ごとの部分和を許す累積（00 の 2026-12-11 の決定）と、順番に依存しない正確な和（`ExactF64Sum`）では複数の累積器を使い、併合の規則をそれぞれの累積の定義に合わせる。比較、NaN、-0.0、桁あふれの判定を含む命令には fast-math の印を付けない。

**最適化の段数と軽量パス構成。** 生成側で明示的なベクタ型と累積器展開を出したステージでは、LLVM 標準の `O2` / `O3` に含まれる重い自動ベクトル化（LoopVectorize / SLPVectorize）が空振りしてコンパイル時間だけを消費する。そのため LingoDB と同様に必須パス（命令簡約・定数伝播・GVN・CFG 簡約など）へ絞った**軽量 LLVM パス構成**を選択できるようにし、6.3 の費用の式で残り処理量に応じて選ぶ。段数やパス構成を変えても生成する LLVM IR の意味は変えない。

**診断生成モードと検証。** `Low Interpreter` を持たない代わりに、`CodegenBuilder`（`StageCodegenOptions`）に **`noalias` / `align` / loop メタデータを一切付与せず、1 レーンのスカラー命令とデバッグ時の入出力ポインタ非重複検査を出す診断生成モード** を備え、別名仮定や LLVM 最適化パス起因の不具合を即座に切り分けられるようにする。累積器の数、展開の数、印の有無、通常モードと診断モードを変えても結果が通常実行と一致すること、端数（0 行、1 行、タイル長 ± 1）と非整列の入力を含めて照合する。性能は印や累積器の数を変えた構成を同じ入力で比較し、効果がない指定は外す。

### 6.5 スカラー式の完全対応とステージ SSA への一本化

**LambIR のステージと JIT から「未対応のスカラー式」をなくし、式の中間表現をステージの SSA 命令に一本化する。** 1 列でも非対応の式があるためにステージ全体の JIT 融合を諦めたり、別評価器へフォールバックしたりする経路を残さない。

1. **ステージ SSA への一本化（`BytecodeProgram`・`LowProgram` の段階的廃止）。**
   意味の基準、定数畳み込み、差分試験のオラクルは `AST`（`Expression::Evaluate`）に残す。実行用の式表現は `AST` から直接下ろす LambIR のステージ SSA 命令に統一する。JIT しない短命ステージはステージ命令のベクタ単位の通常実行で処理し、JIT 対象ステージは同じ命令列から `CodegenBuilder` で LLVM IR を生成する。全式のカバーと短命クエリの起動・実行速度を確認した段階で、まず分岐なし式 JIT の `LowProgram`（[`JitBranchlessProgram`](../../expression/jit.hpp)）を統合して消し、続けてスタック VM の [`BytecodeProgram`](../../expression/bytecode.hpp) を廃止する。
2. **組込み関数の 2 層構成（Tier 1 直接生成と Tier 2 `call_builtin`）。**
   [`function_registry.hpp`](../../expression/function_registry.hpp) の全組込みスカラー関数（`ScalarFunctionId`）を次の 2 層で覆う。
   - **Tier 1（直接 LLVM IR 生成）**: 算術（検査付き・マスク付き）、比較、3 値論理、ビット演算、`CASE`、`COALESCE`、`IN`、基本型の `CAST` / `SAFE_CAST`、`ABS` / `GREATEST` / `LEAST`、日付・時刻の基本演算（`EXTRACT` など）、文字列の長さ・等値・前方一致など、SIMD マスク化・レジスタ保持・ループ融合の効果が大きい演算はすべて `CodegenBuilder` で直接 LLVM IR を発行する。
   - **Tier 2（C ABI ランタイム呼び出し命令 `call_builtin`）**: 正規表現（`REGEXP_*`）、JSON（`PARSE_JSON` / `JSON_*`）、Unicode 正規化、書式化・解析（`FORMAT*` / `PARSE_*`）、暗号ハッシュ、Protobuf 操作などの重い状態機械・表引き関数は、LLVM IR にインライン展開せず、`ScalarFunctionId`、`active_mask`、入出力列ビューを受け取る C ABI のランタイム関数群を生成コードから直接 `call` する。計測で上位に現れた関数から順に Tier 1 へ昇格させる。
3. **独立した物理・論理型と固定小数点 `Decimal64` / `Decimal128`。**
   `TIMESTAMP`、`DATETIME`、`TIME`、`INTERVAL` にそれぞれ独立した物理型・論理型を持たせ（[`value_type.hpp`](../../common/value_type.hpp)、[`type.hpp`](../../type/type.hpp)）、`VARCHAR` 等への相乗りをやめる（[ADR-0011](../adr/0011-no-on-disk-compatibility.md)）。照合なし `VARCHAR` 比較で両辺の文字列がタイムスタンプ構文に見えるかを実行時に調べて比較規則を切り替える経路（[式評価の規約](../expression_evaluation.md)）を廃止し、比較・ハッシュ・圧縮実行を静的な型だけで決定する。あわせて `NUMERIC(p, s)` は精度 18 桁以下を `Decimal64`（`int64_t`）、38 桁以下を `Decimal128`（`__int128`）の固定小数点表現として Tier 1 JIT の算術・比較および `Int128` 整数累積で直接処理し、`DOUBLE` + `ExactF64Sum` 代用や汎用多倍長呼び出しの負荷をなくす。
4. **エラーのデータフロー伝播。**
   失敗し得る Tier 1 命令と `call_builtin` は、エラー発生時にその場でカーネルを抜けず、`(値ベクタ, NULL マスク, エラーマスクと先頭エラー情報)` をデータフローで運ぶ。`IFERROR`、`ISERROR`、`NULLIFERROR`、`SAFE_CAST` はエラーマスクが立ったレーンを代替値や `NULL` に `select` してエラーマスクを消去するマスク演算として生成コード内で完結させる。`WHERE` と内部結合残余の寛容連言では、いずれかの連言が正常に `FALSE` / `NULL` となったレーンをエラーマスクから除外し、残ったエラーだけを 4.1 の順序で確定する。
5. **短絡分岐内の相関副問い合わせとラムダ式の分解。**
   非相関化できない相関副問い合わせ（`QueryExpression`）が `CASE` や `OR` などの短絡分岐の腕にある場合、スカラー式の中に残さず、`StageFormation` でその腕の生存行マスク（`active_mask`）を入力としてサブリジョン（`PipelineCall`）をバッチ呼び出しし、結果ベクタを受け取るステージ命令に分解する。未選択レーンでは副問い合わせを実行せず、単一行違反や内部例外を誤発火させない。将来の高階配列関数の [`LambdaExpression`](../../expression/lambda_expression.hpp) も同様に、[72](72-nested-types.md) の `unnest` → 本体評価 → `seg.collect` / `seg.agg` へ分解する。
6. **可変長データ生成のアリーナ課金 ABI。**
   文字列連結（`CONCAT` / `REPEAT` など）、`ARRAY` / `STRUCT` の構築、および可変長データを返す `call_builtin` には、ステージ局所の可変長アリーナをカーネル ABI で渡す。未選択レーンでは確保を行わず、`QueryMemoryGrant` への課金失敗（`kMemoryLimitExceeded`）と単一値の上限超過（`kTooBigData`）を共通のエラー・中断規約で伝播する。

### 6.6 圧縮列のディスクリプタ・2 段境界・MVCC 可視性

旧 68 方式を前提とした動的ポインタ木（[40](40-high-spec-v0.1.md) の旧案）を現行ストレージの実態に合わせて簡素化し、複数列融合での JIT 爆発と MVCC の可視性漏れを同時に防ぐ。

1. **固定サイズの値型ディスクリプタと `Representation` の直結。**
   現行の [`PaxChunk::Scheme`](../../table/pax_chunk/pax_chunk.hpp)（`Plain, Const, Rle, ForBp, Dict, DeltaFp, BitWeave, Fsst, Alp, OpDict, Chimp128` の 11 方式）と [`TlcsColumnEncoding`](../../table/tlcs_file.hpp)（14 タグ）は浅い定型の合成に収まる。領域ごとに動的メモリを確保する木構造は作らず、方式タグ・ビット幅・基準値・例外スライス・辞書 ID・`visibility` を持つ固定サイズの値型ディスクリプタとして `Representation`（4.14）に直接載せる。過去に 68/67 方式があったことの名残（テスト名などのコード中の痕跡を含む）はコードから除去し、P6 完了後に旧調査文書の 68 方式記述もドキュメントから削除する。
2. **Data Blocks 型の 2 段境界（SubRegion 変化による `11^列数` 爆発の回避）。**
   32,768 行の TLCS ブロック内では 1,024 行の SubRegion ごとに圧縮方式とビット幅が変化し得る。複数列の符号化方式の直積を融合ステージ全体に焼き込むことはしない。
   - **前段（1 列 × SubRegion 境界）**: 列ごとの圧縮述語評価（Bitmask / RowList の生成）や単一列の圧縮集約は、1 列 × SubRegion 単位の小さな専用カーネル（または C++ SIMD）で処理する。
   - **後段（融合 JIT ステージ）**: 前段を通過した生存行を、少数の正規表現（`Flat`、`DictCodes`、`ForBitPack`、`Rle`、遅延取得用の行 ID）として融合ステージへ渡す。`DictCodes` と `ForBitPack` は展開せずに融合ループへ流せるため、`11^列数` のコード爆発を起こさずに遅延実体化およびコード上での結合・集約を維持できる。
3. **MVCC 可視性マスク（`visibility`）の第一級化。**
   スキャン入口でブロック・SubRegion ごとに `visibility: AllVisible | Bitmask` を付与し、SQL の `NULL`（validity）と明確に区別する。
   - `AllVisible` の範囲では、`Const -> v * n`、`For -> b * n + SUM(child)`、およびブロック要約（B.3）を用いた閉じた集約を許可する。
   - 削除行・未コミット行・ホット `RowPage` との境界により `Bitmask` となる範囲では、スキャン入口の選択マスクを `visibility` で初期化する。不可視行は `COUNT(*)` にも算術エラーにも一切寄与させない。

### 6.7 ウォーム実行で死角をなくす実行基盤・データ表現・アルゴリズム

JIT コードとストレージが温まった 2 回目以降の実行において、純粋なループ生成以外の実行基盤・データ幅・ブロッキング演算・同期・文字列処理で外部エンジンに負ける構造的要因を次の 5 本柱で解消する（上流の論理最適化は 3 章および [optimizer_improvements.md Phase 10](../optimizer_improvements.md)）。

1. **フォールト済み大判スラブ再利用プール（カーネルページフォールト税の解消）。**
   ウォーム実行でも大判のハッシュ表や `TupleRowLayout` バッファを毎回 OS に返却すると、実行時間の約 4 分の 1 が Linux カーネルの `mmap` / `munmap`、マイナーページフォールト、`mmap_lock` 競合、ゼロ埋めに消える（[60 §3.1](60-operator-inventory.md)）。[`ProcessMemoryBudget`](../../common/memory_budget.hpp)（`kQuery`）の下にフォールト済みの大判連続スラブ（2 MiB 整列）を保持する再利用プールを置き、クエリ間はフリーリストで即時貸し出す。貸出中は `QueryMemoryGrant` で厳密に課金し、ペイロード全域の一括ゼロ初期化を避けてディレクトリ先頭または有効ビットマップだけを初期化する。他プール（`kStorage` / `kColumnar` / `kTx`）や OOC 圧迫時にのみ `ScopedReclaimHook` で OS へ返却する。
2. **ウォーム狭幅キャッシュ・Compressed Materialization・固定小数点 `Decimal64` / `Decimal128`。**
   - **ウォーム狭幅・圧縮キャッシュ**: [`TlcsFile`](../../table/tlcs_file.hpp) の `StreamCacheShard` で 1/2/4 バイト列や `ForBitPack` / `DictCodes` を 8 バイト `int64_t` ベクタへ膨張させず、狭幅または正規圧縮表現のまま保持してメモリ帯域と AVX2 / NEON の実効レーン数（8〜32 レーン）を活かす。
   - **全型対応・狭幅パックの `TupleRowLayout`**: [`TupleRowLayout`](../../executor/detail/ooc/tuple_row_layout.hpp) を `NUMERIC`・時刻型・`ARRAY`・`STRUCT` まで拡張してブロッキング演算子の `Row` フォールバックを 0 にする。さらに列の値域証明・ブロック要約から HashJoin / GroupAgg / Sort / Window のキーとペイロードを 1/2/4 バイトの狭幅スロットや単一 `u64` / `u128` 複合キー語へ詰める（Compressed Materialization）。キャッシュ当たりの保持行数を 2〜4 倍に増やし、`SpillStore` への退避量もそのまま縮小する。
   - **固定小数点 `NUMERIC`**: 精度に応じた `Decimal64` / `Decimal128` で Tier 1 JIT 算術と整数集約を行う（6.5）。
3. **ブロッキング演算子の高速アルゴリズム（「Proxy のまま」からの脱却）。**
   [50 §1・§10](50-pipeline-layer.md) の初期前提を見直し、集約併合・ソート・窓関数が支配的なクエリでも死角を作らない。
   - **高 NDV 向けの 2 段 Radix Partitioned GroupAgg**: 推定または実行時観測（L0）のグループ数がワーカー当たり LLC を超える高カーディナリティ集約では、ワーカーごとに巨大ハッシュ表を持って重い `Combine` を行う方式から、L1/L2 サイズの小さなスレッド局所前段集約表（ホットキー・偏りの吸収）＋溢れ・ミス分の SWC 基数振り分け（4.20）へ切り替える。後半は各区画を単一 `task` が排他所有して集約するため `Combine` が不要になり、1 区画がキャッシュに収まり、メモリ圧迫時は同じ区画境界のまま `SpillStore` の Grace 退避へ連続的に移行できる。
   - **JIT パック正規化バイナリキーによる Radix Sort**: 複数列 `ORDER BY`（`ASC` / `DESC`、`NULLS FIRST` / `LAST`、符号付き整数、IEEE-754 全順序ビット反転、固定小数点、文字列接頭辞／照合キー）をステージ JIT でビッグエンディアンの `memcmp` 比較可能な固定長バイナリキー＋ペイロード参照にパックし、比較コールバックなしの MSD / LSD Radix Sort で整列する。同値の長い文字列接頭辞だけペイロード比較へ降りる。
   - **Window の Segment Tree と単一区画内並列**: 逆演算を持たない `MIN` / `MAX` などの任意移動フレーム（`ROWS` / `RANGE`）での $O(N \cdot W)$ 再走査を $O(\log N)$ の **Segment Tree** に置き換える。また、`PARTITION BY` がない場合や巨大区画が少数の場合に 1 スレッドへ退化しないよう、単一区画内の並列マージソートと、共有読み取り専用の整列済みチャンク／Segment Tree 上での出力行レンジ分割 `task` による**区画内並列評価**を行う。
4. **`WaveEnd` 全体バリアの廃止と `kDone` 駆動の細粒度 Work-Stealing。**
   同じ wave 内の小さなビルドと中規模ビルドが同居するときに最遅ステージまでワーカーが遊ぶ `barrier_wait_ns` をなくすため、wave 全体の待ち合わせを廃止する。各状態の `kDone` → Finalize・公開 → `kReady` が揃った瞬間にその状態だけを待っていた下流ステージ・タスクを即時解放し、実行可能な全ステージのモーセルと全タスクの区画を単一のロックフリー／細粒度 Work-Stealing スケジューラで共有する（4.10）。
5. **文字列高速化（8B `i64` 比較＋salt タグ、ゼロコピーピン留め、定数 `LIKE` SIMD）。**
   - **`StringSlice` 先頭 8B 一括比較と salt タグ付きポインタ**: [`StringSlice`](../../expression/data_chunk.hpp) の先頭 8 バイト（`length` 4B + `prefix` 4B）を `CodegenBuilder` で単一 `i64` としてロード・比較し、長さまたは先頭 4 バイトが異なる不一致をポインタ参照なしの 1 命令で棄却する（12B 以下はインライン完結）。ハッシュ表ディレクトリには 16 ビットのハッシュ salt タグを埋め込み、バケット衝突時の無駄なペイロード参照を避ける。
   - **ゼロコピー文字列ピン留め**: 不変の `TlcsFile` mmap 領域・キャッシュ済みブロック・辞書ページを指すバッファ寿命ピン（`BufferPin`）を `DataChunk` および常駐中の `TupleRowLayout` アリーナに持たせ、12B 超の文字列を `StringArena` へ `memcpy` せずにフィルタ・射影・HashJoin / GroupAgg・出力までゼロコピーで運ぶ。実際に `SpillStore` へ直列化するとき、または元ページの解放要求が来たときだけコピーする。
   - **定数パターン `LIKE` / `CONTAINS_SUBSTR` の SIMD 走査**: 辞書が効かない平文・FSST 復号後の部分一致述語（`LIKE '%...%'`、`CONTAINS_SUBSTR`）には、パターン中の希少 2 バイト対を AVX2 / NEON 対称の SIMD マスクで一括走査してから完全照合に入るフィルタを生成する（`und:ci` 照合の ASCII / UTF-8 規則を守る）。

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
- テストでは各パスの後に `VerifyLamb` を回す。検証に失敗する IR も手で組み、失敗した命令と理由を検査する。
- EXPLAIN の `column_flow`（今の `HighProgram::Explain`）に、適用したパスの名前を出す。
- 書き換えを移した後は、SQL の結果が変わらないことを SQL オラクルファザーと `sql_ooc_fuzzer` で確かめる。`expression/differential_test.cpp` と同様に、同じ LambIR の通常実行と JIT を比較する。
- LLVM 無効ビルド、LLVM 有効での通常実行、実際に生成カーネルを呼んだ実行を区別する。JIT 対象の試験は生成・呼び出しを確認し、NULL、端数、桁あふれ、短絡、途中復帰で結果・エラー・状態更新・再開位置を照合する。
- Low インタプリタによる中間比較を廃止するため、差分発生時は 4.17 の入力、ステージと命令の対応、最適化前後の LLVM IR を試験用に記録する。LLVM の構造検証だけで SQL の同等性を判定しない。
- **形式検証（Lean / TLA+）との分担**: `DomainId` の合成規則、`Guard` による型縮小、`Int128` 集約の境界条件は [`lean/TinylambOpt/`](../../lean/TinylambOpt/) で定理として検証する。一方、`kDone` / `kReady` の状態公開順序、および分散実行（[75](75-distributed.md)）の封印単位の adopt-once 併合とリース期限切れは [`tlaplus/`](../../tlaplus/) のモデル検査対象とする。

| 検証する契約 | 最小の回帰テスト |
|---|---|
| 行対応と状態 | 同じ長さで異なる選択の加算、異なる辞書のコード比較、書き込み元が一つ欠けた Finalize、公開後の更新を拒否する |
| Editor と領域 | 自己結合の片側だけを付け替える。挿入・削除の後に主出力、捕捉、再帰、集約の参照と全再計算した分析が一致する。失敗した編集で元の Program が変わらない |
| 共有 DAG | 一方だけの順位上限・範囲・ランタイムフィルタが、別の読み手の全件集計に影響しない。相関副問い合わせの利用も含める |
| 見積り | 未知、統計上の 0、証明済みの空、空入力のキーなし集約を区別する。重複述語、独立した条件、外部結合の NULL 補完を比較する |
| キャッシュ | 同じ Program を異なる値で並行実行する。一方だけの強制退避、一方だけのキャンセル、実行中の追い出しを別々に試し、他方の結果と最後の解放を検査する |
| 並列と再開 | 1 ワーカーと複数ワーカー、強制退避と再分割、未公開フィルタの迂回、途中での生成コードからの復帰で欠落・二重計上・早期公開がない |
| 観測と発動 | 偏った先頭標本、推定 0、未知、多重度、退避後の再読込を含めて計数する。未完了を確定扱いせず、残存作業が少ないときや試行上限では見送る |
| 計画の切り替え | 同じ Program の同時実行の一方だけを再計画する。候補検証失敗、予約不足、古い世代の遅延完了、切り替え直前のキャンセルを注入し、所有権と解放を検査する |
| JIT と通常実行 | 同じ入力で中断なし、各境界での中断・再開、後続だけの再計画を比較する。多対多の一致列途中、NULL、外部結合、強制退避でも結果、重複、指定順、最初のエラー、処理済み量が一致する |
| 再計画禁止の境界 | 未公開の状態、すでに開いた読者、再帰の反復、揮発性の評価、部分的に返却済みの出力を再実行しない。切り替えを拒否しても旧計画を一度だけ完了できる |
| 複数式と効果 | 行 1 の後続式と行 3 の先行式が失敗する入力、空入力、短絡、反復中の複数集約を使い、最初のエラーと確定済み状態を照合する |
| スカラー式の完全対応 | Tier 1 命令と `call_builtin` の混在、独立した時刻・期間型、`IFERROR` / `SAFE_CAST`、寛容 `WHERE` と厳密 `JOIN ON`、`CASE` 内の相関副問い合わせ（未選択行の未実行）、可変長アリーナの `kMemoryLimitExceeded` / `kTooBigData` で、`AST`・通常実行・JIT が一致する |
| ABI と復帰 | フィールドのずれを接続前に拒否する。全 Yield 理由、バッファ再配置、部分出力と再開を組み合わせ、重複・欠落と古い参照の利用を検査する |
| 候補とキャッシュ | SWC 込みで予算超過する候補を棄却する。プランとコードを別々に追い出し、互換な世代での再利用、非互換な変更の拒否、最終解放までの課金を検査する |
| L1a | 同じ wave の一方を遅延させ、公開前の切り替えを拒否する。後続のステージ数を変え、依存・参照・公開回数を検査する |
| ウォーム実行基盤とブロッキング演算 | スラブ再利用プールの `ScopedReclaimHook` 回収と `QueryMemoryGrant` 整合、`TupleRowLayout` の全型対応（`Row` 退避 0 件）と 1/2/4B 狭幅パック、`Decimal64` / `Decimal128` 境界桁あふれ、高 NDV 2 段 Radix GroupAgg・正規化キー Radix Sort・Window Segment Tree＋単一区画内並列、`kDone` 駆動 Work-Stealing、ゼロコピー文字列ピン留めの退避時実体化と定数 `LIKE` SIMD 走査（`und:ci` 照合を含む）で通常実行と一致する |

**TPC-DS と TPC-H の主指標は、キャッシュが温まった後の純実行時間（`exec_ms`）とする。** 同じデータ、メモリ上限、並列度、ウォームアップ手順で比較し、プランと生成コードの再利用状況を記録する。初回と反復を別集計し、反復の中央値、クエリ間の幾何平均、p90、勝率、最大改善 1 件を除いた比較、1 スレッドからの並列性能を確認する。反復中の退避、再計画、再コンパイルによる停止も実行時間に含め、内訳を併記する。初回の計画・JIT 込みの経過時間は副指標として追跡する。初回と反復で優劣が逆転した場合、正しさと資源制約を満たす候補のうち、反復時の純実行時間を優先する。

再最適化の性能検証は、推定が正しい場合のフックの負担と、推定が大きく外れた場合の純利益を分けて測る。試験用に同じ入力で切り替えの有無を制御し、本番用の別経路や環境変数は増やさない。停止・再計画・再コンパイルを含む実行時間、ピーク RSS、grant、退避量、生成コードの保持量を記録する。結果の照合と通常の性能ゲートも行う。

#### 物理表現とキャッシュの検証

- 同じデータを Flat、辞書、RLE、選択、反復で与え、左右の区画や辞書だけを変える。1 ブロック内の SubRegion ごとに異なる PAX 方式・ビット幅を混在させ、融合ステージのカーネル数が列数の指数で増えないこと、および `visibility`（`AllVisible` と削除・未コミット行を含む `Bitmask`）の下で不可視行が `COUNT(*)`・ブロック要約集約・ゼロ除算や桁あふれに影響しないことを検証する。空入力、末尾 1 行、SIMD 幅とタイル境界の前後、疎な選択、可変長列、異なる照合、値域外への遷移を含める。変換前後の値、順序、重複、エラー、再開位置を照合する。
- 合成した CPU 配置を試験で渡し、専有 L2、SMT 共有、容量の異なる LLC 群、配置変更、情報なしを再現する。処理行数の総和、命令の上限、メモリ課金、低予算での進行を検査する。特定機種の容量や実行時間を単体テストの条件にしない。
- 性能は既定の 1,024 行、固定の小タイル、推定で選んだタイル、実測で調整したタイルを同じ入力で交互に比較する。タイル長だけを変える試験と、区画数・モーセル・融合も含める試験を分ける。細い走査、広い射影、ランダムな Probe、高カーディナリティ集約、偏り、強制退避を含める。
- 1 スレッド、物理コアごとに 1 ワーカー、SMT 併用、同じ LLC 内、複数 LLC、同時クエリを分けて記録する。CPU 配置、実際のタイル長と DOP、行当たり時間、帯域、コピー量、退避量、ピーク RSS、待ち時間を残す。利用可能ならハードウェアカウンタで L2・LLC ミス、命令数も比較する。ミス率だけで採用を決めず、全体の実行時間と結果一致を確認する。

#### 並列書き込みと SWC の検証

- `VerifyLamb` は命令と宛先、順序、所有権、状態の世代、必要な排出と公開の依存を検査する。実行時に決まる予約範囲、整列、件数、容量、割り当ての成否は実行側でも検査する。
- 直列の出力と並列の出力を比較する。空区画、全件が同一キー、重複、NULL、所有範囲の末端からの衝突、入力範囲を逆順で完了する場合を含める。順序要求がある出力は列値と出現順を、要求がない出力は重複を含めて照合する。
- SWC の容量を `K` 件として、0、1、`K−1`、`K`、`K+1` 件、非整列の先頭、隣接する予約範囲を同じラインに置く場合を検査する。範囲外が変更されず、全件が一度ずつ反映されることを確認する。
- 排出前後に中断、ワーカー交代、強制退避、再計画、キャンセル、割り当て失敗、退避先の容量不足を注入する。再開位置、未公開状態、予約解放、エラー伝播を検査する。
- 同じキー分布・行幅・並列度で、現行方式、累積和による直接 Scatter、SWC 併用、ストリーミングストア併用を順に比較する。区画数と入力規模を変え、再走査、排出回数と充填率、同期の待ち、退避量、ピーク RSS、構築時間とクエリ全体の時間を記録する。小入力や直後に再利用する場合の悪化も採否に含める。

## 9. コード量と規約

- 一つ入れたら一つ消す。移した書き換えは、同じコミットで `pipeline_lowering.cpp` から消す。
- 新しい環境変数は足さない。
- 1 コミットに 1 つの意図（パス 1 本の移動ごとに 1 コミット）。
- `executor/detail/` に置く（`tinylamb_executor` の層）。Plan に依存するのは `ImportLamb` だけにする。
- 名前の変更（`HighProgram` → `LambProgram` など）は、中身の変更とは別のコミットにする。

## 10. 進める順

**2026-12-20 の進捗。** P0a の入力検査と束縛後の読み取り専用検証を実行経路に接続した。P0b・P0c は領域内の利用箇所、片側の付け替え、編集版の検査、重複フィルタ除去、生存列の分析と EXPLAIN への件数表示までを実装した。領域の追加時には元の命令を追跡でき、入力の付け替えで分析を無効化する。融合・分割時の観測点の引き継ぎ、再生、パス別の時間とメモリの測定は残っている。

P1a ではアクセス行数と出力行数を取り込み、重複フィルタ除去後に有効な入力統計があれば、残った述語の選択率を再計算する。ブロッキング演算子と集約のメモリ見積もりを命令単位に移し、共有入力の作業領域を一度だけ数える。独立したフィルタの部分観測と完了時の行数を区別して推定と併記した。統計の出所と信頼度の追跡、他の演算での推定と実測の照合、併合時のピークの評価が残る。[TPC-H SF1 の記録](../../BenchmarkHistory.md) は移行前後の比較基準である。P5a の整数比較と整数射影は LLVM あり・なしで照合した。TPC-H SF1 の全 22 問では Q21 が整数比較を実行し、整数射影の呼び出しはなかった。

P1b の 3 規則は利用者が一つの入力鎖に適用し、結果を EXPLAIN に表示する。P2 では順序伝播、RPT の転送辺、基本並列度を移した。EXPLAIN はルール名、見積もりと診断用テキストを保存し、実行中に Plan を参照しない。P2b では通常・集約 SELECT の実行キャッシュを HighQuery に切り替えた。派生表の集約バインダーも直接命令列を返す。SELECT のパラメータは `LambExecutionFrame` で実行ごとに束縛し、同時に開いた実行は追い出し後も独立して読み取れる。再実行ではパラメータを含む命令だけを複製し、他は不変の命令を参照する。走査の条件と射影、集約の更新・確定、順序、サンプリングの式もスロット検査の対象とする。親プランへ運ぶ `BoundFragment` の撤去が残る。

P3a では集約の更新状態を型付きの結果として参照し、ブロッキング集約、全体ソート、Top-N、DISTINCT、ウィンドウの公開時に書き込み元の完了（`kDone`）を照合する。共有 CTE は公開済みの入力（`kReady`）を検証する。二入力の等値ハッシュ結合では構築の完了と探索時の読み取り許可を照合する。`HighProgram::Node` を `LambOp` に置き換え、文・走査・結合・入力源・公開済み CTE・値列・ステージを排他的な属性にした。残る共通フィールドの分離、複数の書き込み元を持つ状態の検証、効果の表現が残る。

**性能判定（Q1=B）**　各段階で同じウォームアップ後の純実行時間 `exec_ms` を主指標にする。計画・JIT を含む初回時間は副指標として分ける。反復中の再コンパイルや再計画による停止は差し引かない。

| 段階 | 内容 | 完了の条件 |
|---|---|---|
| P0a | 現在の `Node` の束縛と検証を分け、4.1 の効果と確定単位を仕様化する | 未束縛・束縛済みを区別し、現行表現で検査できる行対応、状態、捕捉、帰還辺を読み取り専用で検証する |
| P0b | 安定 ID、`LambEditor`、def-use、`LambAnalyses` を導入 | 編集のたびに派生分析を無効化する。片側だけの付け替えと失敗時の原状維持を検証する |
| P0c | `RunLambPipeline` に `FilterFacts`、`RedundantFilter`、`Liveness` を移す | コンストラクタから従来の処理を消す。既存の結果と列の生存が一致する。パス別の時間とメモリを測り、8 章に従いウォームアップ後の純実行時間で評価する。初回の時間は別に記録する |
| P1a | アクセス行数と出力行数を取り込み、`FilterFacts` と `Cardinality` を接続し、`MemoryEstimate` を移す | 4.8 の回帰例を検証する。通常・集約の両経路で推定、実測、grant、退避量を比較する |
| P1b | `RankingLimit`、`TopNIntoReduce`、`VectorRangeIntoScan` を 1 本ずつ移す | 共有時の反例を通し、`FindUpstreamSink` と `TraceColumnThroughOperators` による判断を消す |
| P2 | `OrderFacts`、RPT、EXPLAIN、基本の並列度計算を移す | 通常・集約・キャッシュ再利用で取り込み後に Plan を読まない。`PipelineRequestedDopForPlan` と `g_rpt_tracker` を消し、共有 CTE の境界を守る |
| P2b | 集約バインダーから直接 IR を返し、最適化済み Program と `ExecutionFrame` を分ける。`ProcessMemoryBudget`（`kQuery`）配下にフォールト済み大判スラブ再利用プールを入れる（4.9、6.7） | `BoundFragment` とキャッシュの SELECT 用 Plan 参照をなくす。`ScopedReclaimHook` 回収・`QueryMemoryGrant` 課金・ウォーム実行のカーネル CPU 時間低下と 8 章の並行実行テストを確認する |
| P3a | `LambOp`、型付き複数結果、行対応、状態の完了・公開、効果を導入する | 大きな `Node` を置換し、4.1 の反例を拒否する。結果とエラーが移行前と一致する |
| P3b | 固定サイズの値型ディスクリプタによる `Representation`、`visibility` マスク、`Guard`、`WritePlan`、`TlcsFile` ウォーム狭幅キャッシュ、および全型・狭幅パック対応 `TupleRowLayout`（Compressed Materialization）を導入する（4.14、6.7） | 通常実行可能な候補を残し、ブロッキング演算子の `Row` フォールバック 0 件、変換と書き込みの効果、MVCC 不可視行の除外、予算、候補選択の再現性を検証する |
| P3c | `TIMESTAMP`、`DATETIME`、`TIME`、`INTERVAL` を独立した型に分離して `VARCHAR` 相乗りをやめ、`NUMERIC` に `Decimal64` / `Decimal128` 固定小数点表現を導入する（6.5、6.7） | カタログ・格納・式評価で静的な型として扱い、照合なし `VARCHAR` 比較からの実行時タイムスタンプ構文分岐をなくし、固定小数点境界の差分試験を通す |
| P4a | `StageFormation` とステージの通常実行を導入し、ハッシュ結合も `rf.*` に統合する。短絡分岐内の相関副問い合わせを `active_mask` 付きの領域呼び出し命令に分解する | 各命令を C++ のバッチ処理に束縛できる。ステージ分けとフィルタ配置を一元化し、lowering と `RuntimeFilterTarget` の探索を消す |
| P4b | `ParallelPlan`、`task`、継続位置を導入し、`StageWaveEnd` 全体バリアを `kDone` / `kReady` 駆動の細粒度 Work-Stealing に置き換える（4.10、6.7） | 通常実行で配布、中断、再開、強制退避、キャンセル時の所有権と `barrier_wait_ns` の削減を検証する |
| P5a | P4b の直後に固定幅整数の Filter・Projection を直接生成する | 通常実行と JIT で ABI、結果、エラー、再開位置を照合する。直接生成した関数の呼び出しを確認し、同一条件でウォームアップ後の TPC-H を再測定する（10.4） |
| P4c | ハッシュ結合の区画所有に加え、高 NDV 向け 2 段 Radix Partitioned GroupAgg、Window Segment Tree＋単一区画内並列を実装する（4.19、6.7） | 行単位の共有同期と高 NDV `Combine` ボトルネックを避け、単一巨大区画の Window 並列スケーリング、境界衝突、OOC 退避との連続移行を検証する |
| P4d | キャッシュ粒度、多段分割、SWC、および正規化バイナリキーによる Radix Sort を評価する（4.16、4.20、6.7） | 通常実行で各方式の費用と利益を分離して測り、複合キー・NULL 順序・同順位・照合順序の一致を検証する |
| P4e | 公開済みの先頭部分を固定して L1a を実装する | wave 完了後に未着手の後続だけを安全に交換できる |
| P5b〜P5c | 直接生成をハッシュ探索・集約更新・正規化ソートキーパック・`StringSlice` 先頭 8B `i64` 比較＋salt タグ・ゼロコピー文字列ピン留めに広げ、コード再利用と既存 JIT の統合を完了する（6.7、10.4） | 通常実行と結果・エラー・再開位置・退避時の文字列実体化が一致する。汎用 Low IR と別のスケジューラを移植せず `ir/relprogram-core` の実行経路を閉じる |
| P5d | Tier 1 全演算（`Decimal64` / `Decimal128` と定数パターン `LIKE` / `CONTAINS_SUBSTR` の AVX2/NEON SIMD 走査を含む）の直接 JIT 生成、Tier 2 全組込み関数用の `call_builtin` C ABI 関数群、データフローによるエラー伝播、可変長アリーナ課金 ABI を実装する（6.5、6.7） | 全 SQL スカラー式がステージ内（通常実行・JIT の双方）で完結し、未対応式によるフォールバックが 0 件になる。`IFERROR`、寛容 `WHERE`、厳密 `ON`、短絡副問い合わせ、照合順序、grant 枯渇を差分試験とオラクルファザーで照合する |
| P5e | スカラー式をステージ SSA に一本化し、`LowProgram` → `BytecodeProgram` の順に廃止する（6.5） | `AST` オラクルとの全差分試験および短命クエリの通常実行速度の非退行を確認し、重複する式評価・JIT 経路を削除する |
| P6 | Data Blocks 型 2 段境界による圧縮列評価（1 列 × SubRegion の圧縮述語・集約と、`DictCodes` / `ForBitPack` 等を受ける後段融合ステージ）を導入する（6.6） | 11 方式 PAX・14 タグ TLCS・SubRegion ごとの方式変化・MVCC `visibility`・辞書の違い・NULL・照合順序を含め、カーネル爆発なしにデコード後の演算と一致する |

P0a〜P2b の初期実装では旧 `Node` を使った。新命令の検証はその命令を導入する変更に含める。P3a の前後で命令数、Program の保持量、取り込み・検証時間を比較し、可変長属性の格納方法を決める。

**P4b の直後は P5a を優先する。** ステージの ABI と復帰の契約を検証してから、P4c → P4d、P4e、P5b を進める。P4c と P4e の優先度は同期費と推定誤差による損失の実測で決める。P5b の SWC・再計画との組み合わせ試験はそれぞれ P4d・P4e の後に行い、P5c で合流する。効果を実証できない性能候補は採用しない。

### 10.1 実行中の再最適化と JIT のロードマップ

次の表は上の各段階に含める作業と追加の完了条件である。L1a はまず通常実行で成立させ、P5 で同じ契約を生成コードに適用する。

| 段階 | 追加する仕組み | 完了の条件 |
|---|---|---|
| P0a | 4.1 の確定単位と再開条件を定義する | 現行命令で検査できる依存違反と将来の反例を区別する |
| P0b | 安定した観測点と `LogicalOrigin` の対応を編集時に管理する | 再採番や融合後も由来を追える。対応が失われた観測は利用しない |
| P1a | `RuntimeFacts` を通常実行から収集し、EXPLAIN ANALYZE に推定と併記する | 部分、標本、完了と計測範囲を区別し、退避や再開で二重計上しない |
| P2b | `ExecutionFrame` に `ExecutionPlanVersion` と試行予算を持たせる | 同時実行、キャッシュ追い出し、キャンセルが他の実行の世代に影響しない |
| P3a | `kReady` と公開済み入力の互換性検証を実装する | 辞書、キー比較、ハッシュ表のレイアウトや世代が異なる接続を拒否する |
| P4a | `StageFormation` が再最適化候補の境界と引き継ぐ入力を記録する | HashBuild・集約・共有 CTE の公開点を識別し、途中の Probe や共有読者を誤って巻き戻さない |
| P4b | 通常実行で計測と継続位置を保持する | 同じ世代での再開と未読出力の引き継ぎを検証する |
| P4e | 通常実行で L1a の候補作成、費用判定、検証、世代切り替えを実装する | 採用、見送り、公開前の失敗を再現し、旧計画との一致と未発動時の負担を測る |
| P5 | ステージ生成側で 4.13 の出口を生成し、Executor が計測・再開、CodeCache がコードの寿命を管理する | 通常実行と JIT の差分テストが通る。旧コードの使用中に解放せず、再コンパイル費を含めて採否を説明できる |
| L1b / L2（凍結） | 実装対象外。L0 + L1a の実測で回収不能な損失が実証された場合のみ再検討する | — |

P4e ではメモリ要求と並列度から始め、未着手の区画数・集約状態、フィルタ配置、ステージ再構成へ広げる。P5 では変更されたステージだけを再コンパイルする。L1b と L2 は凍結し、実装対象に含めない。

### 10.2 物理特性・データ移動・キャッシュのロードマップ

4.14〜4.17 の契約は、各段階で最初に使う既存処理と一緒に導入する。付録 A.6 は実測で優先順位を決める候補であり、全候補の実装を基盤移行の条件にはしない。

| 段階 | 追加する作業 | 完了の条件 |
|---|---|---|
| P0a | 物理特性、集約の能力、値域と効果の規約を整理する | 区画内と全体の整列、統計と証明、併合の可否を区別する反例を定義する |
| P0b | `OptimizationTrace` と安定 ID 付きの IR 出力を導入する | 再採番後にも適用・見送りの理由を追える。出力がポインタ値に依存しない |
| P0c | パスの再生、分析の再計算、収束の検査を行う | 同じ試験入力と設定から同じ判断を再生できる。循環する規則を診断できる |
| P1a | `CostModel` に行数、行幅、変換量、ピーク、退避費用を渡す | 4.8 の実測と対比し、共有バッファとコピーの内訳を二重計上しない |
| P1b | 区画・一意性・行位置と `Representation` の伝播を導入する | 同じ区画を使える場合とキー・seed・所有者が違う場合を区別し、利用者ごとの変換位置を示せる |
| P2 | 順序とフィルタ配置を物理特性に接続する。辞書と公開状態の互換性を検証する | 共有元を変更せず、古い辞書や異なる照合への参照を拒否する |
| P2b | Program と実行状態を分け、既存 JIT でコード参照の寿命を確認する | 計画の追い出しと実行が重なっても使用中のコードを保持する |
| P3b | 辞書、等差列、遅延行 ID を含む表現、変換、`Guard`、型縮小を検証する | 未対応表現の変換、範囲外、NULL、辞書変更、途中の桁あふれで通常演算と結果・エラーが一致する |
| P4a | レジスタ圧力を含む融合予算と `BatchSizePlan` でステージを構成する。並列 UNION ALL と集約状態共有を評価する | 固定長バッファの限界を守り、端数・展開・選択付き入力と共有状態の差分試験を通す |
| P4b | 配布、負荷分散、出力待ちを制御する | 低予算・少数ワーカーでも進行する |
| P4d | ハッシュ列の保持と再計算、L2・LLC 共有範囲と NUMA 配置を評価する | 8 章の比較に加えて、配置情報が欠けても進行し、遠隔アクセスの削減と複製費を比較できる |
| P5 | ステージごとの JIT、特化予算、先読み距離を評価する | 変更のないカーネルの再利用、ABI 不一致時の拒否、予算超過時の通常実行を検証する |
| P6 | 2 段境界に基づく圧縮列演算（SubRegion 単位の圧縮フィルタ・集約と、`DictCodes` / `ForBitPack` の融合消費）、辞書間変換を評価する | SubRegion 混在、MVCC `visibility`、同値クラス、未一致、辞書混在を含む差分試験を通し、カーネル保持量と変換表の構築費を含めて比較する |

### 10.3 マテリアライズと並列書き込みのロードマップ

まず現行の整数 Hash Join 構築を基準にする。`WritePlanning` の中で実体化位置、区画、所有者、SWC、ストア方針を決め、独立したパスへの分割は複数の利用者が必要になってから判断する。

| 段階 | 追加する作業 | 完了の条件 |
|---|---|---|
| P0a | 出力の順序、多重度、更新範囲、公開条件を定義する | 所有範囲の重複や未排出での公開を反例として記述する。命令の検証は P3b、動的な所有権は P4c で扱う |
| P1a | `CostModel` に出力幅、宛先数、偏り、再走査、コピー、同期と一時予約を加える | 直接出力、入力保持を伴う二回の走査、一回の走査でのブロック出力を同じ尺度で比較できる |
| P1b | 利用者から順序と寿命の要求を集め、実体化位置の候補を求める | 出力を直接消費できる場合に不要な中間列を作らず、共有・再走査が必要な場合は保持する |
| P3b | `WritePlan` と出力命令を導入し、状態と列の対応を検証する | 順次追加、区画への振り分け、結合表構築、集約更新の効果が IR と EXPLAIN に現れる |
| P4c | 共通の区画別書き込み処理を整数 Hash Join に接続し、ヒストグラムと累積和による配置を比較する | 予約範囲を越えずに並列で振り分け、行ごとの mutex・共有 CAS なしで構築する。境界を越える衝突と重複を検証する |
| P4d | SWC と多段の基数分割を評価し、4.16 のタイル・区画・予算計画に接続する | 端数、偏り、動的配布、退避、再開、低予算での方式変更を検証する。通常ストアでの SWC 単独の効果を測る |
| P5 | JIT と通常実行で同じ出力規約を使い、ストア方針を `CodegenBuilder` に渡す | 対応するターゲットと通常ストアへの切り替えの両方で、境界の部分書き込みと公開順序を検証する |
| P6 | 圧縮列、辞書コード、可変長データの出力へ適用範囲を広げる | 借用元の解放、辞書の切り替え、退避後の再読込を含めて通常の値による出力と一致する |

**展開順。** 整数キーで費用を回収できた方式から、複合キー、[Distinct の行 ID 振り分け](../../executor/detail/pipeline/ooc_sort_distinct_sink.cpp)、[GroupAgg の退避時の区画別バッチと mutex](../../executor/detail/pipeline/ooc_group_agg_sink.cpp)、Grace Hash Join の再分割へ順に適用を検討する。各移行で旧処理を置き換え、常駐時と退避時の両方を比較する。最終バケット群ごとの一括挿入は、その後に独立して評価する。

### 10.4 LLVM IR 直接生成のロードマップ

P5 は次の順で移行する。各段階で通常実行を参照にし、[旧 Low IR 仕様](80-low-spec-v0.1.md) の命令体系を再実装しない。

| 段階 | 作業 | 完了の条件 |
|---|---|---|
| P3a〜P4a | ステージの値、効果、Proxy 呼び出し、ABI を確定する | LLVM の型を参照せずにステージを検証し、通常実行できる |
| P4b | 継続位置、計測、世代と公開状態を実行側で管理する | コード生成の有無に依存せず、同じ境界で中断・再開できる |
| P5a | 既存の LLVM ヘルパーを確認し、固定幅整数の Filter・Projection から `CodegenBuilder` で LLVM IR を直接生成する | 検証済み関数を ORC で同期コンパイルし、同じグラフで実際に呼び出す。NULL、短絡、桁あふれ、端数、中断・通常実行への復帰を照合する |
| P5b | ハッシュ探索と集約更新へ広げ、並行する Probe の先読み、明示的な SIMD、ガード、出力、中断を生成する | 8 章の差分検査を通す。累積器の数、展開の数、ループの印、別名の属性を 6.4 に従って出し、端数と非整列の入力を含めて照合する。利用者を移した重複コードは同じ変更で削除する |
| P5c | 同期生成とコード再利用・回収の費用を測り、6.3 の既存 JIT の移行を完了する | LLVM 有効・無効で検証し、既存の制御 JIT と新カーネルの呼出数を区別する。不要な JIT 間呼び出しと重複生成を削除する。追い出し、世代交代、生成費、保持量を記録する。最適化の段数ごとの生成時間と実行時間を比べ、6.4 の段数の選び方を校正する |
| P5d | Tier 1 全スカラー演算の直接生成と Tier 2 `call_builtin` C ABI ランタイム関数群、データフローエラーマスク、ステージ局所の可変長アリーナ課金 ABI を入れる | 全 `ScalarFunctionId`、`IFERROR` / `SAFE_CAST`、寛容 `WHERE` と厳密 `ON`、短絡内の `active_mask` 領域呼び出しが JIT ステージ内で完結し、未対応式による退避がなくなる |
| P5e | `LowProgram`（`JitBranchlessProgram`）と `BytecodeProgram` をステージ SSA に吸収して削除する | `AST` との差分試験・オラクルファザー・短命クエリの非 JIT 実行時間を満たしたうえで旧経路を撤去する |
| P6 | 1 列 × SubRegion の圧縮評価と、正規化表現（`Flat` / `DictCodes` / `ForBitPack` / `Rle`）を受ける融合ステージ生成を接続する（6.6） | 辞書、NULL、MVCC `visibility`、端数、SubRegion ごとの圧縮方式混在を通常実行と照合し、`11^列数` の生成爆発が起きないことを確認する |

## 11. 決定事項と今後の評価

### 11.1 確定した方針

| 適用時期 | 論点 | 決定 |
|---|---|---|
| P0c 以降 | TPC-DS・TPC-H の性能評価 | ウォームアップを集計から除き、反復時の `exec_ms` を主指標とする。計画・JIT 込みの初回時間は副指標として別に測る（8 章） |
| P4b 直後 | 実装の優先順位 | P5a の LLVM IR 直接生成を先行し、通常実行と JIT の契約を検証する |
| P5a | 最初のステージ JIT | 固定幅整数の Filter・Projection から始める。ハッシュ探索・集約更新は P5b で扱う |
| P5a〜P5c | コンパイル方式 | 同期生成とコード再利用を実装・計測する。非同期化の採否は P5c の測定後に判断する |
| P3c | 時刻・期間型の分離 | `TIMESTAMP`、`DATETIME`、`TIME`、`INTERVAL` に独立した型を持たせ、`VARCHAR` への相乗りと実行時のタイムスタンプ構文判定を廃止する（4.1、6.5） |
| P4a〜P5d | スカラー式の完全対応 | Tier 1 演算は `CodegenBuilder` で直接生成し、Tier 2 組込み関数は C ABI ランタイム関数群を `call_builtin` で呼ぶ。エラーはデータフローで運び、短絡内の相関副問い合わせは `active_mask` 付きの領域呼び出しに分解し、可変長生成はステージ局所アリーナで `QueryMemoryGrant` に課金する（4.1、6.5） |
| P5e | 式中間表現の一本化 | `AST` を意味の基準として残し、実行用の式表現は LambIR のステージ SSA 命令に一本化する。全式対応と短命クエリの通常実行速度を確認した後に `LowProgram` → `BytecodeProgram` の順で廃止する（1.2、6.3、6.5） |
| P3b・P6 | 圧縮列の表現・2 段境界・MVCC 可視性 | 圧縮列は動的ポインタ木を作らず固定サイズの値型ディスクリプタで `Representation` に直結させる。1 列 × SubRegion の圧縮述語・単一列集約と、少数の正規表現（`Flat` / `DictCodes` / `ForBitPack` / `Rle` / 行 ID）を読む後段の融合 JIT ステージを 2 段に分ける。スキャン入口で `visibility: AllVisible | Bitmask` を第一級に扱い、閉じた集約は `AllVisible` 範囲に限定する（4.1、4.14、6.6） |
| P4a〜P5 | 中断・再開の粒度と SWC 事前排出 | 1 対 1・N 対 1 演算はタイル境界（予約先払い・水位ロールバック）または確定済み論理行接頭辞でのみ停止し、命令途中状態を保持しない。行内の途中カーソルを持つのは 1 対多の `join.probe` と `unnest` に限る。SWC と先読み未完了分は戻る前に必ず排出する（4.1、4.13、4.20） |
| P4e | 実行中の再最適化の範囲 | ステージ途中は L0 で対処し、L1 は wave 完了のブロッキング境界での下流再設定（L1a）に限定する。L1b と L2 は凍結する（4.12、10.1） |
| P1b〜P4b | 直積探索の廃止と OLTP 短絡 | パス間の直積候補列挙は行わず、局所規則と解析式で 1 パスで決める。`upper_bound` が小さいと証明済みのクエリは OLAP 用パスを O(1) で短絡し、反復実行で `ExecutionFrame` のスロット配列を再利用する（4.5、4.9） |
| P2b〜P5c | `CodeCache` 回収・軽量 LLVM パス・診断モード | `CodeCache` を `ProcessMemoryBudget` の `ScopedReclaimHook` に接続して OOC 圧迫時に回収する。明示 SIMD ステージ向けの軽量 LLVM パス構成と、メタデータ無効・1 レーンスカラーの診断生成モードを備える（4.9、6.4） |
| P1a〜P4a・D5 | Cascades とのコスト共有と `adaptive_exchange` | `executor/detail/` で `PhysicalFacts`・`AggregateCapabilities`・データ移動コスト式を Cascades と共有する。分散の小表結合は `adaptive_exchange(broadcast \| shuffle)` として `D*` と同時に最終決定する（3 章、[75 §3、4.7](75-distributed.md)） |
| P3a〜P5b | `SUM(INT64)` の意味論統一とバルク DML のバッチ接続 | `SUM(INT64)` は途中 `Int128` 累積＋最終 `INT64` 範囲検査に統一し、`AST` と [式評価の規約](../expression_evaluation.md) を同時更新する。バルク DML は書き込みシンクまで `DataChunk` で受け渡し `Row` 変換を極力なくす（4.15、4.18） |
| P3a〜P6 | 形式検証の分担と旧 68 方式痕跡の整理 | `DomainId`・`Guard` は Lean、状態公開と分散の封印単位・リースは TLA+ で検証する。旧 68/67 方式の痕跡はコードから除去し、P6 完了後に文書からも削除する（6.6、8 章） |
| Cascades Phase 10 | 単一 Memo 統合と一般非相関化・Magic Sets | 複数表の `GROUP BY` / `WINDOW` / `DISTINCT` / `ORDER BY` を単一 Cascades `Memo` に統合して `EagerAggOverJoin` と `groupjoin` を同時探索し、Neumann-Kemper 型の一般非相関化と Magic Sets で相関副問い合わせを集合演算へ下ろす（3 章、[optimizer_improvements.md Phase 10](../optimizer_improvements.md)） |
| P2b・P4b | スラブ再利用プールと `kDone` 駆動 Work-Stealing | `ProcessMemoryBudget`（`kQuery`）配下のフォールト済み大判スラブ再利用プールでウォーム時のカーネルページフォールト税を解消する（`ScopedReclaimHook` で回収）。`StageWaveEnd` 全体バリアを廃止し、`kDone` / `kReady` 駆動の単一細粒度 Work-Stealing キューで配布する（4.9、4.10、6.7） |
| P3b〜P3c | ウォーム狭幅キャッシュ・Compressed Materialization・`Decimal64`/`128` | `TlcsFile` ウォームキャッシュでの 8B 拡幅をやめる。`TupleRowLayout` を全型対応（`Row` 退避 0 件）＋値域に基づく 1/2/4B 狭幅パックへ拡張し、`NUMERIC` は `Decimal64` / `Decimal128` 固定小数点で処理する（4.14、6.5、6.7） |
| P4c〜P5d | ブロッキング演算アルゴリズムと文字列高速化 | 高 NDV 集約の 2 段 Radix Partitioned GroupAgg、JIT 正規化バイナリキーによる Radix Sort、Window Segment Tree＋単一区画内並列、`StringSlice` 先頭 8B `i64` 比較＋salt タグ、TLCS mmap・辞書からのゼロコピー文字列ピン留め、定数 `LIKE` / `CONTAINS_SUBSTR` の AVX2/NEON SIMD 走査を導入する（6.5、6.7） |

### 11.2 実装と測定で決める事項

1. **領域をまたぐ最適化。** 当初は捕捉と帰還を明示し、領域ごとに最適化する。相関副問い合わせの本体を呼び出し側と一緒に変形する条件は別途決める。
2. **分析の再利用。** P0c の計測で再計算が支配的なら、依存関係を明示できる分析から部分的な無効化を検討する。
3. **統計の受け渡し。** P1a で物理演算子ごとに、適用済み述語と統計の由来をどこまで取り込めるかを確認する。由来を失う場合は 4.8 の未知入力の規約に従う。
4. **JIT の適用範囲と非同期化。** 初期対象を超える範囲について、LLVM IR 生成、最適化、機械語生成の時間と通常実行との差を測り、どのステージまでコンパイル費を回収できるかを決める。P5c の後に同期生成の待ち時間と実行資源の競合を比較する。
5. **再最適化の閾値。** 行数比、最小観測量、再試行間隔、試行回数、時間予算、必要な改善幅を実測で決める。過大・過小推定と区画の偏りを含む負荷で調整し、特定のクエリ番号や SF に依存させない。
6. **キャッシュと特化の予算。** 利用目標率、候補タイル長、配布粒度、融合とコード量の上限を 8 章の条件で校正する。キャッシュ共有範囲を取得できない環境でも既存の実行経路を保つ。
7. **書き込み方式の選択。** エントリ幅、宛先数、偏り、再利用距離を変え、SWC の容量、基数分割の段数、ストリーミングストアの適用条件を校正する。

## 付録 A. LambIR の段でできる最適化の一覧

2026-12-19 に整理した候補。「今」は、今のコードのどこかに同じ働きのものがあるかを示す。ここに挙げたものを足すときは、3 章の役割分担と 7 章の正しさの規約に従う。

### A.1 関係の段

| 最適化 | 内容 | 今 |
|---|---|---|
| 列の刈り込み | 使われない列を早く捨てる | `AnalyzeLiveness` |
| 重複した述語の除去・矛盾の検出 | 成り立つ述語から不要なフィルタを消す。矛盾の証明と評価の省略が安全な場合に限り空にする | 除去だけ（`RemoveRedundantFilters`） |
| 空の伝播 | 0 行と分かっている側を持つ内部結合や、UNION の空の枝を消す | `LambCardinality::KnownEmpty` |
| 上限の押し込み | TopN → 集約、順位の上限 → ウィンドウ、LIMIT → map / UNION ALL の下 | 前の 2 つは lowering の `Try*`（5 章） |
| **遅延実体化** | 絞り込み・結合・TopN の後まで、重い列を行 ID のまま運び、後で読む。列ごとに、運ぶか後で読むかを見積りの行数と行の幅で決める | 物理演算子 `LateMaterializationJoin` として Cascades が選ぶ。結合方式として選ぶ部分は Cascades に残し、どの列を運ぶかの細かい決定を LambIR に置く |
| 順序の活用 | 不要なソートの除去、DISTINCT を隣接比較にする、順序付きの入力ならストリーム集約や増分ソート | 一部は Plan の順序情報で判断 |
| 共通部分の共有 | 揮発性、例外、相関、起動範囲を保てる部分木・式だけを共有し、寿命延長と保持費を比較する | CTE の共有だけ |
| ランタイムフィルタの配置 | 結合のビルド側からプローブ側の葉へ、ブルームフィルタなどを渡す（4.11） | ハッシュ結合のフィルタと RPT（Plan から抽出）が別々にある |

### A.2 ステージの段

| 最適化 | 内容 |
|---|---|
| **ループ融合** | 演算子の列を、モーセルごとの 1 本のループにまとめる。どこで切るか（パイプラインの切れ目）も決める（`StageFormation`） |
| 選択の表し方 | ビットマスク、行番号リスト、詰め直しを、見積りの選択率で命令ごとに選ぶ（[00](00-index.md) の未決事項「行番号リストに切り替える閾値」） |
| 述語の並べ替え | 独立で評価費が一定の AND では、評価費 ÷ 後続を省略できる確率の小さい順を候補とする。確率 0 は末尾に置く。相関、NULL、例外、揮発性、短絡の制約を守る |
| ループ不変式の追い出し | 定数やパラメータだけの式でも、空入力・短絡での未評価、例外、揮発性を保てる場合だけ移動する |
| ハッシュの使い回し | `kHash` に行対応、キー正規化、照合、NULL、関数、seed、有効ビットを記録する。必要な情報が一致する利用者間で共有する |
| gather を遅らせる | ステージの中の遅延実体化。フィルタの後で必要な列だけを集める |
| 状態の特化 | グループの値域が狭ければ密な配列の集約（`agg.dense`、[70](70-pipeline-ir-v0.1.md) §8.2）。ビルド側のキーが一意なら一致を「選択＋参照」にする（70 §8.1） |
| **型を狭める** | 統計から候補を選び、4.15 の証明またはガードが成立する区間で狭い整数を使う。途中の演算も安全と証明できる場合だけ桁あふれ検査を省く |
| NULL の特化 | NULL がない列やブロックでは、NULL のマスクの処理を消す |
| 分岐をなくす | CASE をマスク付きの算術にする。非選択レーンのエラーと揮発性の評価を抑止する |

### A.3 圧縮列の段（[40](40-high-spec-v0.1.md)）

| 最適化 | 内容 |
|---|---|
| 述語の押し込み | 辞書のコードで比較する、FOR は範囲をずらして比較する、RLE は連続ごとに判定する |
| 圧縮のままの集約 | 重み付き更新が許される RLE の SUM は値と長さを使う。GROUP BY は等値性が一致する辞書コードで行う |
| ブロックの読み飛ばし | ゾーンマップで、該当しないブロックを丸ごと読まない（今も `zone_map` がある） |
| コードでの結合 | 同一辞書で、コードの等値性が照合と NULL 規則を含む結合の意味と一致する場合だけ直接比較する |

### A.4 並列・メモリ・コンパイルの計画

| 最適化 | 内容 |
|---|---|
| 並列の計画 | 4.10 の `ParallelPlan` |
| 状態の寿命 | 状態（ハッシュ表など）の最後の利用者を求める。実際の解放は全タスクと読み手の終了後に行う |
| メモリの割り当てとスピルの準備 | 状態ごとの割り当ての大きさと、スピルするときの区画の数を前もって決める |
| 実体化するか再計算するか | Cascades が選んだ共有の範囲内で、中間列の保持と安全な再計算を比べる（70 §8.3） |
| コンパイルするかどうか | 6.3 の残り処理量と生成・切り替え費で判断する |
| 実行中の再最適化 | 4.12 の公開済み入力から後続の計画を作り、4.13 の共通フックで観測する |

### A.5 LambIR でやらないもの

結合順、ビルド側の選択、索引を使うか、集約を結合の下に押す（eager aggregation）、相関副問い合わせを結合にする書き換え。いずれも関係式や物理プランの候補を変えるので、Cascades に残す。

### A.6 追加候補と採用判断

| 候補 | 段階 | 期待する削減と成立条件 |
|---|---|---|
| 区画の再利用 | P1b〜P4b | 結合、集約、次の結合の間で 4.14 の保証が一致するとき、再ハッシュ・再分割・転送を省く |
| 集約状態の共有 | P4a | ROLLUP の部分状態、重み付き結合、移動窓の逆更新、分散部分集約に 4.15 の能力を共用する。再集計と一致列の展開を減らす |
| 複数 Window の共有 | P4a | 互換な順序の接頭辞を使いソートを共有する。区画境界、同順位の範囲、フレーム境界は同じ定義のものだけを共有する。ROW_NUMBER や ROWS の同順位内の順序も守る |
| UNION ALL の並列供給 | P4a〜P4b | 独立した入力から同じ並列対応シンクへ供給する。残存量に応じて仕事を再配分する。順序、LIMIT、遅延起動、エラー、共有 CTE の依存を越えない |
| ビットマップ集合演算 | P3b〜P4a | 狭い整数値域の DISTINCT、INTERSECT、UNION、EXCEPT、COUNT DISTINCT、半結合に使う。NULL を別管理し、ALL の多重度は件数を保持できる方式に限る。範囲外や疎な入力でも正しく動くこと |
| 出力先と書き込み方式 | P1b〜P4a | `WritePlanning` で直接消費、順次追加、排他的な範囲への振り分けを比較する。順序・寿命の要求を満たす場合に中間出力を省く |
| 並列ハッシュ構築と SWC | P4c〜P5 | 区画の所有者を分け、宛先ごとの連続書き込みをまとめる。バケット群への一括挿入は先読み・完全比較・重複チェーン更新を含めて別に測る（4.19、4.20） |
| 適応的な基数分割 | P4d | メモリ内でも、再利用する状態がキャッシュに収まり、分割費を回収できる場合に採用する。状態幅、バケット、余白、偏り、同時に開く区画数を含めて分割ビット数を決める。単一の頻出キーを同じハッシュで再分割し続けない |
| タイル長と配布量の調整 | P4a〜P4d | 4.16 の計算を使う。広い入力はビューで分割し、細い入力は複数タイルの配布で固定費を下げる。低速な消費側に合わせて未読出力を制限する |
| スキャンと結合の検索共有 | P2〜P6 | 辞書の項目ごとに公開済みハッシュ表を検索し、検証済みの一致先やチェーン先頭を後段へ渡す。近似フィルタの通過を一致と扱わず、完全比較、残余述語、多重一致、世代と参照寿命を保つ |
| 辞書間のコード変換 | P6 | 異なる辞書を共通の等値クラスへ写す。照合で複数項目が同値になる場合、NULL、未一致を区別する。辞書が短命なときは通常の比較とも費用を比べる |
| ソフトウェアパイプライニング | P5b | 独立した Probe のハッシュ計算、先読み、検索、完全比較を重ねる。同時探索数と距離を選択率・衝突率別に比較する。衝突時に探索を再投入し、未完了分を保持または排出してから中断する。無効なアドレスを作らず、一致・出力・例外順を守る |
| 融合の予算 | P4a〜P5b | 展開後の同時生存ポインタ、整数、ベクトル、マスク、状態参照と命令数を見積もる。融合を切った場合とレジスタ退避、命令キャッシュ、生成時間を比較する |
| NUMA 配置 | P4d | 構築者と Probe の配置、所有者による初回書き込み、同一ノード優先の配布、小表の複製を比較する。複製分を課金し、情報不足時は配置を制約しない |
| ハッシュ列の寿命 | P3b〜P4d | A.2 の条件でフィルタ・区画化・結合・集約・再分割をまたぐ保持費と再計算費を比較する。行対応が変われば明示的に変換する |
| 段階的 JIT | P5c の計測後 | 6.3 の同期生成・再利用の実測を基準に、実行中の昇格や非同期生成の利益を CPU・メモリの競合込みで評価する |
| ステージ単位のコード再利用 | P5a〜P5c | 構造、入出力と状態のレイアウト、型・比較・例外規則、対象 CPU、ABI 版、特化した定数とガードをキーにする。構造ハッシュの衝突時も等価性を検証し、実行時ポインタをキーや生成コードに埋め込まない |
| JIT の特化予算 | P5〜P6 | 圧縮方式、NULL、幅、選択の全組み合わせを生成しない。観測頻度と利益で絞り、ステージごとの種類数、コード量、コンパイル時間、キャッシュ全体の保持量を制限する。通常演算を維持し、未使用コードから回収する |

## 付録 B. 削除した局所最適化から復活させる候補

2026-12-19 に整理した。大きな削除のコミット（`691cad32`、`9f851f43`、`de6af009`、`fec34fda`、`69b63997`、`d5177882` など）で消えたファイルと、今も残っている Lean の証明（[`lean/TinylambOpt/`](../../lean/TinylambOpt/)）から洗い出した。Lean の証明には、消した最適化の名前と正しさの条件が残っている。説明はファイル名・ヘッダのコメント・Lean の要約から読み取ったもので、消えた実装の中身までは細かく読んでいない。

論理的な書き換えの多くは今も Cascades にある（`EagerAggOverJoin`、`RuleOuterToAntiJoin`、`RuleOuterToInner`、`RuleInferFilterFromEq`、`RuleSelfJoinElim`、`PkUniqueDistElim`、`ReduceGroupByFunctionalDependencies`、`OrToUnion` など約 70 個）。そのため、LambIR で復活させる候補は主に実行時の局所最適化である。

### B.1 関係の段

| 最適化 | 元（削除したもの / Lean） | 判断 |
|---|---|---|
| 集約の中の TopK | `partitioned_aggregate_topk.cpp`、`zippy_topk_agg.cpp`、Lean `GroupByLimitAnyOrderEarlyStop`（`Execution/BlockPruningAndBoundedGrouping`）。ORDER BY のない `GROUP BY … LIMIT K` なら K 個のキーだけを集約すればよい | 復活させる。`TopNIntoReduce`（5 章）を広げる |
| TopN の閾値をスキャンへ渡す | Lean `TopNBlockFence`、`TieWatermark`、`OuterFetchTies`。今の K 番目の値に届かないブロックを読み飛ばす | 復活させる。4.11 のランタイムフィルタの 1 種として扱う |
| GROUPING SETS / ROLLUP の使い回し | Lean `GroupingSetsReuse`、`RollupAndJoinFilterRewrites`。最も細かい集約を 1 回だけ作り、残りはそこから集める | 復活させる |
| DISTINCT ON の Top-1 をストリームで処理 | Lean `DistinctOnTop1` | 復活させる（小さい） |
| 同じ表の 2 回のスキャンを共有 | Lean `SelfJoinSharedScanDualFilterSplit`。1 回のスキャンで 2 つのフィルタに分ける | 付録 A.1 の「共通部分の共有」を広げる |
| 結合の一致を展開せずに集約へ渡す | `analytics_factorized_join.cpp`、`factorized_ftree.cpp`、Lean `JoinMultiplicityPropagation` | 一部は今の `HighRepeat` と多重度にある。重み付きの集約まで広げる |

### B.2 ステージの段

| 最適化 | 元 | 判断 |
|---|---|---|
| グループキー・ソートキーの詰め込み | `fused_group_key_layout.cpp`、`fused_compact_radix.cpp`、Lean `PackedRadix2x32BatchAgg`、`PackedOrderKey`、`CompressedStringPrefixHashEquiv`（7 バイト以下の文字列を u64 に詰める）。統計から候補を選び、4.15 の検査で衝突なく収まる複数列のキーを 1 つの整数に詰める | 復活させる。効果が大きい。付録 A.2 の「型を狭める」と同じ系統 |
| 複数キーの密な配列での集約 | `fused_dense_aggregates.cpp`、Lean `BoundedMultiKeyDirectArrayAggregate`、`PairBitmapDenseRemap` | 復活させる。`agg.dense` を複数キーの値域の積に広げる |
| 桁あふれ検査の除去 | Lean `ExactIntTotalOverflowGuard`、`CheckedAggregateTree`、`WordOverflowGuards` | 復活させる。値域から桁あふれが起きないと示せれば検査を省き、狭い累積器を使う |
| ウィンドウの枠の計算方式の選択 | Lean `SlidingWindowRetraction`、`WindowDistinctInverse`、`WindowHalo`（halo は今も残っている） | 復活させる。枠の種類と集約が逆演算を持つかどうかから、方式を属性として選ぶ |
| 偏ったキーの別扱い | Lean `HotKeyAndEpochAggregates`、`EmptyStringKeyPartitionSplit`、`HotRunTiles`、`FanoutWeightedBucketWorkSplit` | 様子を見る。計画には最頻値の統計が要る。大部分は実行時の適応になる |
| 必要になるまで式を評価しない | Lean `DemandScalar`、`LimitErrorFrontier`、`PullDemandFusion` | 慎重に。LIMIT の後まで重い式を遅らせる。エラーの意味（どの行のエラーが出るか）を守る必要がある |
| スピルの再分割でブルームを公開する | Lean `SpillBloomEpoch` | 復活させる。4.11 と OOC の組み合わせ |

### B.3 圧縮列の段

| 最適化 | 元 | 判断 |
|---|---|---|
| 辞書の項目ごとに述語を 1 回だけ評価 | Lean `NullOrLikeDictBitmapPrefilter`、`DictionaryAndLutLowering`。LIKE などを辞書の各項目に 1 回だけ評価し、コードのビットマップにする | 復活させる。効果が大きい |
| ブロックごとの辞書での 2 段の集約 | `fused_group_dictionary.cpp`、`typed_stream_aggregate_dict.cpp`、Lean `MultiBlockLocalDictTwoStageAggregate`、`GatheredSmallDictFastPath` | 復活させる。ブロックのコードで集約し、復号した値で併合する |
| ブロックの要約で集約に答える | Lean `BlockPruningAndBoundedGrouping`、`UnconditionalBlockSumAvgReuse`、`VarcharOffsetOnlyLengthSum`（LENGTH を復号せずにオフセットから求める）、`CountBoundsAndBlockAggregates`、`RleRunSkip` | 復活させる。MVCC の `visibility == AllVisible` が成り立ち丸ごと条件を満たすブロックに限って、要約の SUM / COUNT / MIN / MAX を使う |

LIKE の Shift-And、正規表現の必須リテラルによる事前の絞り込み、トライグラムでの読み飛ばし（Lean `TextMatch/*`）は、式の評価器（`expression/`）の側で扱う。LambIR が関わるのは、どの絞り込みを先に評価するかの順序だけである。

### B.4 復活させないもの

- **ベンチマークの形に合わせたもの:** `tpch_select_rewrites.cpp`、`relational_market_share.cpp` / `relational_revenue_runs.cpp` / `relational_witness_counts.cpp` などの `relational_*`、`query_rewrite_{tpch,tpcds,clickbench}.hpp`、`"page-N"` 形式の URL の詰め込み。
- **研究段階の試作:** SplitJoin（三角形の結合）、`NullAwareHyperjoin`、`polar_adaptive_router`、`AdaptiveMemo`、`SkylineAntiJoin`。AGENTS.md が禁じる、既定で無効の機能でもある。
- **Cascades に同じものがあるもの:** 上に挙げた論理的な書き換え。

### B.5 復活させるときの決まり

- 昔の実装の多くは、環境変数のスイッチとクエリの形の判定で動いていた。復活させるのは一般的な中核だけで、LambIR のパスか規則（4.5、4.6）として既定で有効にする。
- Lean の証明が残っているものは、それを正しさの仕様として使う。証明が「誤った形」として挙げている例（例: `TwoLevelPartitionedAggMerge` の平均の単純な併合、`GatheredSmallDictFastPath` の NULL とコード 0 の共有）は、単体テストの反例にする。
- 性能のための変更なので、1 つずつ E2E のベンチマークで効果を確かめる（AGENTS.md 2.3）。
