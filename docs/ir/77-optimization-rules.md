# 77. LambIR 最適化規則と LLVM 生成契約

[73 の実行契約](73-execution-contract.md)と [74 の設計](74-lambir.md)に対する実装規範。上流の `U1–U3`・基盤契約 `U4a–U4d` と LambIR の **146 原子規則**（2026-12-29 Scale-Up v2 改訂: 2026-12-28 Scale-Up Phase 0 改訂の 134 規則［2026-12-22 改訂の 127 規則［既存 86 規則（2026-12-21 改訂の維持 38・分割 24・新規 24）＋末尾番号での新規追加 41］＋末尾番号での新規追加 7［`E21, E22, K16, K17, L25, L26, M13`］］＋末尾番号での新規追加 12［`R19, C15, E23, K18, K19, K20, S11, L27, L28, L29, L30, M14`］）を 7 つの直交軸・6 フェーズ・**16 本の合成可能パス**で定義する。番号はテスト、証明、最適化ログで共有し、廃止・分割しても**再利用しない**（分割元の 10 親 ID は §4.0 で永久予約する）。各行の `実態` 列は [scripts/check_rule_reachability.py](../../scripts/check_rule_reachability.py)（`--check-doc`）と機械照合し、各行の変換・前提は採用に必要な条件を示す（`実SQL発火済` 以外は全条件の達成を宣言しない）。検証方法は [78](78-verification.md)、着手順と達成状況は [79](79-lambir-roadmap.md) に従う。

> **記号の区別**:
> - `Tier R / S / E / L` は同一 LambIR を操作する 4 つの観点（IR ビュー）であり、`M5` のコンパイル構成 `Tier A / B / C0 / D` とは別概念である。特に `Tier C0`（同一 `StageProgram` を `TileView` 上で実行するベクトル化 C++ 実行器）は `C` 群の規則 ID ではない（`C` 群は `C1–C15`）。
> - 実行時再計画レベル `L0 / L1a / L1b / L2`（[74 §4.12](74-lambir.md)）はループ規則 `L1–L30` ではない。

## 1. 一つの LambIR を四つの観点から操作する

物理プランを LambIR に落とし、同じステージから単一の `LambSSA`（[expression/lamb_ssa.hpp](../../expression/lamb_ssa.hpp)・[lamb_ssa_codegen.cpp](../../expression/lamb_ssa_codegen.cpp)）およびビルド時組込みビットコード（[jit_runtime_bc.cpp](../../expression/jit_runtime_bc.cpp)）を経由して単一汎用バックエンド `EmitLambSsaToLlvm` で LLVM IR を生成する（旧 14 特化エミッタおよび `CodegenBuilder` は撤去済み）。PipelineExecutor が状態、実行フレーム、継続、再開を管理する。

| 観点 | 所有する情報 | 結果の利用者 |
|---|---|---|
| Tier R | 関係 DAG、入出力スロット、行ドメイン、重み、状態の完了・公開・読者 | ステージ構築、PipelineExecutor |
| Tier S | ステージ内の複数出力 SSA、選択、NULL、エラー、キー、状態更新、書込先 | 式評価、演算子、`LambSSA` コード生成 |
| Tier E | 同じ SSA 上の符号化ビュー、辞書、表現変換、所有権 | 走査、Tier S の利用者 |
| Tier L | ステージに付く構造化領域と反復・バッファの属性 | `LambSSA` コード生成、タイル境界を扱う実行器 |

### 3 層の責務境界

| 層 | 所有する決定 | ここでやらないこと |
|---|---|---|
| **Cascades**（[74 §3](74-lambir.md)） | 結合順、初期ビルド側、索引選択、論理 `EagerAggOverJoin`、非相関化、Magic Sets、上流 `U1–U2` | 物理符号化、ループ融合、SIMD 幅、タイル長、レジスタ圧 |
| **LambIR**（本書） | 関係簡約・需要・RF/RPT、評価頻度（GCM）、符号化実行、3VL/エラー代数、キー/状態/累積器表現、ROF 融合・分割、3 階層ループ、先読み/AMAC、DPS/彩色/SWC、明示 SIMD と証明付き LLVM 属性 | 結合順の再探索、汎用レジスタ割当、局所 peephole、ターゲット命令選択、クエリ形状特化 |
| **LLVM**（Tier A / B） | `SROA`・`InstCombine`・局所 `SimplifyCFG`・`GVN`/`DSE`/`ADCE`、アドレスモード畳み込み、命令スケジューリング、レジスタ割当、命令選択 | SQL 3VL/エラー順、2 段間接ポインタの非別名推測、ストリーム圧縮、辞書/RLE/Block 移動、`ExactF64Sum` の再結合（`reassoc` 禁止） |

#### 重複ルールの「1 最適化 1 所有層」（Q8=A）

| 論点 | Cascades（`plan/`） | LambIR（`executor/detail/`・`expression/`） | 共有正本（単一実装） |
|---|---|---|---|
| `Distinct` / `SetOp` | 論理変換（`UNION→UNION ALL+DISTINCT`、`INTERSECT/EXCEPT→Semi/Anti`、互いに素枝刈り、ソート vs ハッシュ選択） | 物理実行共有 `R17`（`OocDistinct`/`OocSetOp` の `RowAt` 廃止、`GroupAgg`/`Semi`/`Anti`/`(cnt_L,cnt_R)+expand` へ降格） | `K1b` NULL/`±0.0`/`NaN`/照合正規化 |
| `Window Top-K`・ソート順 | 論理 `Selection(rn<=k)(Window)` → `TopN`/CE 反映、`PARTITION BY` 順列・接頭辞スケジューリング | `R7b`/`R8a` 物理境界共有、`K6` SIMD 境界・Two-Stack・ストリーミング実行 | `Window` 順序/フレーム契約 |
| `UniqueAggElim` / `OrderDemandDrop` | **主所有**（`candidate_keys`・`OrderDemand` でブロッキング演算子削除・`kMap` 降格） | `R4a`/`R5` による lowering 後の局所残余のみ | `LogicalProperties` → `G3` |
| `SargSet` / 代数簡約 | 索引・CE 向け SARGable・`U1/U2`・例外保存 2 レンジ包絡・`CHECK` 制約 | `E15`（`StageProgram` 上の `kInRange`・`ShapeClass` 後簡約・非溢れ整数再結合） | `expression/` の `SargSet` ヘルパ |
| `GroupJoin` / `EagerAgg` | 論理 `EagerAgg`・`LazyAgg`・`GroupJoin` コスト選択 | `K11` 物理 1 探索融合（`StageProgram` 内 `ht.probe + agg.update`） | `PartialAggMode` / `AggregateCapabilities` |
| `RPT` / `RF` / `SIP` | 結合順・`BuildLeft` への削減後基数反映、`Parachute` / `Yannakakis+` 選択 | `R7a` 単一計画（`HashBuild` 相乗り・ROI ゲート・`ready_after` 並列・LIP 順・`EnableDynamicBypass`） | `rpt_transfer_graph.*` + `K14 HashSpec` |
| `NoThrow` / 純粋性 / 効果 | 重複 `NoThrow`・純粋性・`HasQuery`・DSU を廃止して参照 | `G4 EffectAndError`・`G6 OpTraits` | `expression/` の単一 `constexpr OpTraits` + `EffectSummary` |
| コストモデル | `PlanCost(startup, total)` 全成分で探索・B&B | `L3` カット・`L14` Remat・`R7a` ROI・`R4b` JIT・`L1a` 判定 | `executor/detail/cost_model.hpp` |
| `ImportHigh` 契約 | `StreamAgg`/`SortDistinct`/`IncrementalSort`/`BitmapScan` の受理条件を計画時に検証 | `RankingLimit`・`MemoryPolicy`・`rows_est` 保持。残る降格は `EXPLAIN` に `downgrade=<op>:<reason>` 出力 | 共有 `CanLower*` 述語（CI で想定外降格を FAIL） |

### 5 つの統一原理

1. **GCM（Global Code Motion）による前出しと遅延の統一**: Schedule-Early（`C2`）が純粋式を G1 格子の最外安全スコープへ押し上げ、Schedule-Late（`C6`）が復号・`gather`・展開・所有コピーを全利用先を支配する最内・最疎マスクへ押し下げる。辞書 LUT、辞書上事前探索、RLE 評価、記述子ロード外出しを単一原理に集約する。
2. **`DomainKind` 駆動の融合**: ループ融合は演算子名で分岐しない。`Subset(1:0..1)` と `Weighted` は同一ループへ融合でき、`Expand(1:N)` だけを継続カーソル境界とする。
3. **`ErrorBarrier` データフロー代数**: 検査除去、`SAFE_*`/`IFERROR`、寛容連言、タイル末一括エラー検査、2 相コミットを `(val, null, err)` と `ErrorBarrier` の移動・消去で統一する。
4. **極大融合 → 1-shot コスト分割（ROF）**: `L1`/`L2` で極大まで融合し、`L3` で定量カット条件により 1 回だけ `KernelRegion` に分割する。融合と分割を往復させない。
5. **3 階層ループ `Tile → Word64 → Vec<W>`**: 外側 `Tile`（L1/L2 常駐・中断/再開・エラー確定・grant 単位）、中間 `Word64`（64 行＝NULL ビットマップ・選択マスク・MVCC 可視性の 1 `u64` 語、全 0 スキップ／全 1 密パス）、内側 `Vec<W>`（ISA 自然幅の明示固定長ベクトル、`W` は 64 の約数）で構成する。

### StageProgram と評価順

- 現行の `LambScalar` から、短絡式の連続 postorder 木、末尾一出力、入力・リテラルの命令順への依存を取り除く。固定長命令は **16 B 以内**。可変長引数は補助配列の範囲で指定し、並列の `InstMeta` に支配マスク（`mask_id`）、検査種別、`ErrorRegime`、`FreqScope`、物理幅、符号、値の事実への索引を置く。命令本体と付随表を合わせた実メモリを計測する。
- `StageProgram` は汎用 Low IR を作らず、次の 6 要件を満たす。
  1. **脱 postorder・明示マスク SSA**: 全命令が補助配列経由で任意個の先行 SSA ID を参照し、`InstMeta::mask_id` に支配 `active_mask` の SSA ID（`0 = domain root`）を持つ。短絡・条件・回復は連続部分木ではなく `mask.and` / `mask.or` / `mask.not` / `phi_mask(m, a, b)` で表す。入力・定数序数の出現順制約を撤廃する。
  2. **定数・パラメータの 3 区分**: `kImm`（静的即値、コードキーに含む）、`kFrameSlot(slot, eq_group)`（再束縛可能な値。`eq_group` は束縛時の `(type, raw_bits, collation, scale)` の同値分割 ID で、`-0.0`/`+0.0`・`NaN` ペイロードを区別し、キャッシュキーまたは入口ガードに含める）、`kDerivedFrame(kind, slot)`（`Query` スコープで `ExecutionFrame` に事前計算する補助値。コードキャッシュを増やさない）。
  3. **行ドメイン型 `DomainKind`**: 各値・領域が `Base | Subset(1:0..1) | Weighted(1:0..1, w) | Expand(1:N) | Perm(1:1) | Group(N:1)` を持つ。`Filter`・`rf.apply`・`Semi`/`Anti`・一意ビルド `Inner`/`Left` 結合はすべて `Subset` になる。
  4. **直積格子 `FreqScope = (TemporalRank, IndexFiber)`**: `TemporalRank: Static < Query < Block < SubRegion < Tile < Word64 < Row`、`IndexFiber: Uniform < {Dict(col_id, dict_id, gen), Run(col_id, run_id)} < Row`。別列の辞書（同一グローバル辞書共有含む）・別列 RLE・辞書＋RLE はすべて `Row` に合流する（Phase 0 `0-J1` で `expression/lamb_facts.hpp` に導入済み）。
  5. **値・NULL・エラーの 3 つ組と `ErrorBarrier`**: 各 SSA 値は `(val, null_bit, err_bit)`（`Proven` で静的 `0` なら `err_bit` を生成しない）。`ErrorBarrier(err_mask, regime, token)` で失敗の観測・確定境界を明示する。致命的失敗（`kMemoryLimitExceeded` / `kNoSpace` / `kTooBigData` / `kCorrupt` / 取消）は `SAFE_*`・`IFERROR` で捕捉されない別チャネル `fatal` に置く。
  6. **18 族第一級 Op と編集（`U4a`/`U4b`）**: 1 パイプライン `Source → Sink.Consume` を 1 コンテナへ収め、18 族 Op — `scan.col` / `decode` / `gather` / `mask.{and,or,not,andn,phi}` / `domain.{filter,weight,expand}` / `compact` / `const.{imm,frame,derived}` / `scalar`（`alu(CheckMode)`, `cmp`, `cast`, `in_range`, `lut`, `in_set`, `text.*`, `concat_n`） / `key.{pack,norm}` / `hash(HashSpec)` / `rf.{apply,insert}` / `ht.{probe,upsert_hit,insert_build}` / `agg.{update,finalize}` / `topn.{fence,offer}` / `swc.scatter` / `out.store` / `call.{row,tile}` / `barrier`（`error.barrier`, `guard.assume`）— を第一級化する。`StageEditor`/`ScalarEditor` は構築時ハッシュコンシング・use-list・`O(1)` RAUW・遅延トポロジカル再採番・`G1–G6` 差分失効を提供する。
- `outputs[]` で順序・型・NULL・観測点を指定する。同じ入力・リテラルの複数利用と入力ゼロの式を許し、行数は行ドメインから得る。検証器は定義の先行と支配、型、補助範囲、フレームの束縛、状態の効果順、マスク包含を確認する。
- 各値は **active mask** 内だけ定義される。親マスクに可視行、選択、末尾の有効長を反映する。AND の右辺は左が TRUE または NULL、OR は FALSE または NULL、CASE の選択腕は TRUE、COALESCE の次項は未決の NULL、IFERROR の回復腕は捕捉可能な失敗だけで評価する。合流には各腕の定義域を使う。無効レーンからの読出し、例外、呼出し、状態更新、公開を禁止する。
- 厳密評価では元の行と式の順で最初に観測するエラーを残す。投機が証明できなければ順次評価する。未対応の組込みは同一の `ScalarFunctionId` を列ビューとマスクで呼ぶ（汎用タイル ABI `call_builtin`）。純粋性、照合、NULL、境界値、エラーの AST 一致を確認した関数からインライン化する。旧 `BytecodeProgram`（VM）は `Tier C0` ベクトル化 C++ 実行器が 4 役（LLVM-OFF / 短命 OLTP / `replay` / 非同期 Tier-up 待機）を統一したため Phase 3（`3-J`、W2.3、`bfeb7a68`）で完全撤去済み（LLVM-OFF 第一級サポート維持、Q11=A）。

Tier L の領域はタイル、ガード、マスク分岐、一時バッファ、ベクトル本体と末尾、先読みを表す。葉の `KernelRegion` は SSA 範囲、ドメイン、反復方式（単発、辞書、密、マスク付き、疎な行列挙、重み付き run、先行 probe、1:N 展開）、処理特性（SIMD、ランダムアクセス、外部処理・展開）、エラー確定点を持つ。ここで新しい SQL 式や任意の制御フローを定義しない。

## 2. 共有解析 LambAnalyses

静的証明 `Proven`、検査成功側に限る `Guard`、費用比較用の `Estimate` を型で区別する。事実には導出元の版、行ドメイン、効力範囲を持たせる。欠落、期限切れ、ガード不成立なら元の意味を保持する一般形を使う。統計、標本、直前の実行の観測から行の棄却、検査省略、メモリ属性を導かない。

| ID | 方向・内容 | 使用条件 |
|---|---|---|
| G1 FreqScope | 前方。直積格子 `FreqScope = (TemporalRank, IndexFiber)`。`TemporalRank: Static < Query < Block < SubRegion < Tile < Word64 < Row`、`IndexFiber: Uniform < {Dict(col_id, dict_id, gen), Run(col_id, run_id)} < Row`。値の依存頻度 `value_scope` と安全に評価できる最外頻度 `safe_scope`（G4 考慮）を分離保持 | 依存値の直積 join と G4 が限界。別列の辞書（同一グローバル辞書共有含む）・別列 RLE・辞書＋RLE は `Row` へ合流する。静的事実だけを無条件にキャッシュし、残りは実行フレームで再束縛する。 |
| G2 DataFacts | 前方＋後方 `WpGuard`。`DomainKind`、`IntRange`・刻み（stride）・`KnownBits`、`DATE` 範囲、`DoubleRange`（有限性・指数区間 `[e_min, e_max]`・`no_nan`・`no_neg_zero`、`±0.0` 可換合流）、`DecimalFacts{p, s}`、`StringFacts{len, ascii_only, prefix}`、`bool_canonical`（`{0, 1}` 証明）、`NullState`、`ErrorState`、同値類（`eq_group` 含む）。**全フィールドに個別 `FactStrength ∈ {kNone, kGuarded, kProven}` を付与** | 合流では全経路で成立する事実だけ残し、`FactStrength` は `Meet` とする（`kGuarded → kProven` ロンダリングを禁止）。外部結合の NULL 補完、照合、符号（`IsUnsigned`）、表現上の差を区別する。解析自身の演算が溢れる場合は未知へ戻す。 |
| G3 PhysicalAndDemand | 前方に順序・区画（`partition_spec`）・一意性（`unique_keys`: `Proven` と `Finalize` 時 `Guard`）・可視性・確定行数と上限・`domain_kind`。後方に **`read_set` / `emit_set` 分離**の列需要、真偽の観測、エラー、`OrderDemand`、`MultiplicityDemand`（`Bag`、`Weighted`、`Set`） | 需要は `None` を空集合とし、`Existence`、`Null`、`Length`、`Prefix8`、`DictCode`、`Hash(HashSpec)`、`RowPos`、`ZoneMap`、`Value` の**集合和**を取る。長さとハッシュは独立。辞書本体・照合・NULL も含め全要求を供給できる表現を選ぶ。 |
| G4 EffectAndError | 双方向。状態読書き、例外理由、揮発性、確保、公開、待機、外部 I/O。**4 値エラー分類 `Total / DataError / Deopt / Fatal`**＋`is_inline_lowered`（インライン済み `IN`/`LIKE`/`Dec64`/`kDivMagic` を `has_call` から除外）。6 ビット `EffectFlags`（`can_speculate` / `can_hoist` / `can_sink` / `can_reorder` / `can_duplicate` / `can_drop`）と `ErrorRegime = {Strict, PermissiveConj, Suppressed}` | 削除・移動・投機・交換・複製・境界越えの可否を個別判定する。OOM、過大値、辞書破損、取消等の `Fatal` は別チャネルとし、`SAFE_*`・`IFERROR`・`ISERROR` でも捕捉しない（`kGuarded` な非致命化も禁止）。 |
| G5 ReprAndAlias | 双方向。`CodecDesc`、辞書 ID と世代・範囲、符号、NULL 符号化、値・選択・状態の配置、`AliasSetId`（入力間共有可・出力間互いに素・in-place 統合可）、`alignment`（`TileView` は 64 B）、`BufferPin` と寿命、`tail_padding_bytes`（`TileView` は初期化済み 64 B、ストアは常にマスク）、`slice_zero_padded` | 入力、辞書、出力、作業領域の重なりを追う。共有・再利用で `AliasSetId` を統合する。実行時の配置や整列は束縛時に再確認する。 |
| G6 OpTraits | 型・演算別（`expression/` の単一 `constexpr` 表）。**`injective`（単射性）と `monotone (None/Asc/Desc)` を分離**、逆像（`monotone_inv`）、NULL 厳格性、結合・交換・冪等・逆更新（`can_invert`）・重み（`can_weight`）・線形集約（`affine_agg`）・分解・順序・直列化の可否、ビュー返却性（`borrows_input`）、ASCII 高速経路可否、推定サイクル費とレジスタ圧（GPR/VEC/MASK） | 状態の結合と公開値の演算を分ける。単射から単調を導かない。丸め、例外、空集合を含めて成立する性質だけを明示登録する。未登録は許可しない。 |

## 3. 上流の前提と基盤契約（`U1–U3`, `U4a–U4d`）

上流の `U1–U3` と基盤契約 `U4a–U4d` は LambIR の 146 原子規則とは別枠で管理する。

| ID | 責務 | 採用条件 |
|---|---|---|
| U1 MonotoneInverseLift | 式書換え・Cascades で日付切捨て、定数倍、接頭辞、型変換の逆像を列範囲にする。 | 区分単調性、端点、時刻境界、丸め、溢れと照合を検査する。必要条件しか得られなければ残余を保持し、元の例外を隠す押込みを禁じる。 |
| U2 DisjunctionMerge | 重なる範囲、離散値の IN、共通接頭辞、表別の必要条件を統合する。 | 隣接性は型ごとに判定する。NULL、揮発性、短絡を保存し、包絡なら元の OR を残す。 |
| U3 基盤整備 | 状態束縛、プラン再利用、集約経路差、既存規則の接続・検証を先に監査する。時刻・期間の独立型化（`VARCHAR` 相乗り廃止）、`Decimal64/128` 物理格納、`GROUPING SETS` の保持、`StringSlice` のインライン未使用部ゼロ埋めを各利用規則の前提にする。 | 符号付き整数 `SUM`・`AVG` は `Int128` 内部和を統一し、`SUM` の範囲検査と `AVG` の丸めは最終化時に一度行う。時刻・期間は既存の 9 桁 ns・広域期間契約を保ち、`kTimestamp`/`kDatetime` は 16 B `{int64_t seconds, int32_t nanos}`（`nanos ∈ [0, 999'999'999]`）、`kTime` は 8 B `int64_t` ns、`kInterval` は 24 B `IntervalValue`（`sizeof(Value) <= 32` 維持）とする。`NUMERIC` は単一論理タグ `ValueType::kNumeric` のまま `ColumnVector` 物理格納に `kDec64`（`p ≤ 18`）/ `kDec128`（`19 ≤ p ≤ 38`）を持ち、混在スケール・`BIGNUMERIC` は一般格納へ戻す。永続形式の変更は [ADR-0011](../adr/0011-no-on-disk-compatibility.md) と `.tlcs` スタブ保護例外に従う。全構築点の監査完了まで `StringSlice` のパディングを読まない。 |
| U4a 直接 IR 書換えと `Editor` | 最適化パスは (a) `StageEditor`/`ScalarEditor` による IR 直接書換え、または (b) `EmitRegion<W>` / `Tier C0` が網羅 `switch` で必ず消費するフィールド出力のみとする（**アドバイザリ禁止**）。 | 読まれない `Plan*` / `*Hint` サイドテーブルを禁止し [scripts/check_wiring.py](../../scripts/check_wiring.py) で検査する。構築時ハッシュコンシング（物理列序数で `kInput` 重複排除、同一リテラルに `eq_group`）、use-list、`O(1)` RAUW、遅延再採番、`G1–G6` 差分失効を備え、`outputs.size()==1`・`arity<=3`・`Valid()` の `O(N^2)` 走査を撤廃する。 |
| U4b `PhysType`・18 族 `StageProgram`・`TileView` | `PhysType`（`i1`, `i8/16/32/64/128`［`is_unsigned` 明示］, `dec64/128(scale)`, `f64`, `ts128 {i64 sec, i32 ns}`, `interval24`, `slice16 {i64 hdr, i64 inl, ptr ext}`［来歴分離］, `dict_code`, `rowref`, `token`）と 3 平面 `(val, null, err)`（`kNeverNull` なら NULL IR 生成 0）、18 族 Op、独立 `TileView`（6 正規表現: `Flat`/`Const`/`Dict`/`Rle`/`ForBp`/`RowRef`、Q10=B）。 | `TileView` は 64 B 整列＋64 B 初期化済み末尾パディング、`null_bm == nullptr ⟺ null_count == 0`、非ゼロクリア DPS（MSan 時は初期化維持）、`BufferPin`、`QueryMemoryGrant` 課金、整数スロット束縛を満たす。`DataChunk` は境界 2 アダプタ（`TileViewFromDataChunk` / `MaterializeTileToDataChunk`）に隔離し、`G1` 以降は `executor/detail/pipeline/` 内の直接参照を禁止する。 |
| U4c 共有解析 `G1–G6` | §2 の直積格子 `G1`、個別 `FactStrength`＋`WpGuard` の `G2`、`read_set`/`emit_set` 分離の `G3`、4 値エラー分類の `G4`、64 B 整列/パディングの `G5`、単一 `constexpr` 表の `G6`。 | `kGuarded → kProven` 昇格と `Estimate` からの意味保証導出を禁止する。`plan/`・`expression/`・`executor/` の重複 `NoThrow`/純粋性判定を `G6` へ統合する。 |
| U4d 単一 `EmitRegion<W>` と `Tier C0` | レーン幅 `W ∈ {1, 2, 4, 8, 16, 32, 64}` の単一 `EmitRegion<W>`（`StageProgram::regions` を反復生成）と、同一 `StageProgram` を `TileView` 上で実行するベクトル化 C++ `Tier C0`（Q7=A, Q11=A）。 | 個別・クエリ形状別 JIT カーネルを禁止する（`JitProbe` は Phase 1 で `Tier C0` AOT C++ 化、`CompileFusedSumDouble`・単独 `EmitGroupAgg` は Phase 2 で撤去済み、`K8`/`K11` 吸収）。`Tier C0` が LLVM-OFF / 短命 OLTP / `replay` / 非同期 Tier-up 待機の 4 役を担当し、Phase 3（W2.3、`bfeb7a68`）で `BytecodeProgram` を撤去済み。 |

**`kFrameSlot` 特化境界（Q9=A）**:

| 区分 | 対象 | JIT キャッシュキー | 備考 |
|---|---|---|---|
| ① 構造定数（`E5`） | `0/1/-1`、シフト幅、`EXTRACT`/`DATE_TRUNC` 単位、`SUBSTR` 固定位置 | `kImm` として含む | `E7a`/`E7b`/`K9` を直接解放 |
| ② `ShapeClass`（`C13`） | `DivClass`（`Zero/±1/Pow2±/U32Magic/S64Magic`）、`LikeShape`（`Exact/Prefix/Suffix/Contains/Affix/General/Invalid`）、`InTier`（`Empty/Inline1..4/Mask64/Bitset/SmallStr/Hash/General × has_null`）、`SliceLenClass`（`0/1..4/5..12/>12`）、`DecScale`（`layout, scale`） | 有限タグのみ含む | ループ内 `switch` と不要ヘルパ呼出を消去 |
| ③ 閾値・数値域（`C8`+`C14`） | 比較閾値、除算逆数、`CASE` LUT 値、`LIKE`/`IN` 記述子、値域/有限性/指数窓/`ascii_only` | **正確な `[min,max]` は含めない**（`unchecked` ビット列のみ） | 入口 `O(1)` WP ガードで充足版 1＋一般版 1。`M8` で **最大 8 版/ステージ**（超過時は一般版） |

## 4. 規則一覧（7 直交軸・146 原子規則）

各行は 1 つの単一責務の原子規則を表す（146 本の独立パスを意味せず、§5 の 6 フェーズ・**16 本の合成可能パス**として実装する）。全行に G4 の効果判定と §5 の失効処理を適用する。証明できない候補は採用しない。ガードは破壊的更新の前に評価し、再試行する範囲と未公開状態を明確にする。

**`実態` 列の定義**（[scripts/check_rule_reachability.py](../../scripts/check_rule_reachability.py) `--check-doc` と照合）:
- `実SQL発火済`: [scripts/representative_sql_suite.sql](../../scripts/representative_sql_suite.sql) の実 SQL 実行で `Rules fired: lamb:<ID>=N`（`N > 0`）が確認済み（0 件なら `--check-doc` が FAIL）。
- `部分`: 本番経路に一部実装・接続済み（適用範囲が限定、または専用の `Rules fired: lamb:<ID>` カウンタ未配線；括弧内に補足）。
- `未接続`: ヘルパ/IR/構造体はリポジトリ内に存在するが本番呼出元・生成元が 0 件（実 SQL で発火したら `--check-doc` が FAIL）。
- `未着手`: 未実装（Phase 1–5 で導入予定；実 SQL で発火したら `--check-doc` が FAIL）。
- *表記注意*: `実態` 列の括弧内の `P0–P5`（例: `未着手（P1）`、`部分（P0一部・P1完遂）`）は**ロードマップ上の Phase 0–5**（[79 §3.2](79-lambir-roadmap.md)）を指し、`主 Phase` 列のコンパイル・実行時パス段階 `P0–P5`（§5）とは別である（例: `C13` はパス段階 `P2`・ロードマップ Phase 1 導入）。

| 区分 | 件数 | 説明 |
|---|---:|---|
| 維持 | 38 | 旧 48 規則の ID を維持し、条件を精密化 |
| 分割 | 24 | 旧 10 規則を単一責務の子 ID（`a–d`）へ分解 |
| 新規（12-21） | 24 | 2026-12-21 改訂で各接頭辞の末尾番号から追加（ここまで既存 86 規則） |
| 新規（12-22） | 41 | 2026-12-22 統合改訂で各接頭辞の末尾番号から追加（既存 ID の再利用 0、計 127 規則） |
| 新規（12-28） | 7 | 2026-12-28 Scale-Up Phase 0 改訂で末尾番号から追加（`E21, E22, K16, K17, L25, L26, M13`；既存 ID の再利用 0） |
| 新規（12-29） | 12 | 2026-12-29 Scale-Up v2 改訂で末尾番号から追加（`R19, C15, E23, K18, K19, K20, S11, L27, L28, L29, L30, M14`；既存 ID の再利用 0） |
| **合計** | **146** | 軸 1: 22 / 軸 2: 14 / 軸 3: 46 / 軸 4: 12 / 軸 5: 25 / 軸 6: 12 / 軸 7: 15 |

**実態集計（2026-12-29 `opt/unified-v3` Scale-Up v2 Wave S1 同期時点、146 原子規則）**: `実SQL発火済`: **9**（`C12, R1, R2, R3, R4a, R5, R7a, R7b, R11`） / `部分`: **130**（既存 125 ＋ `R19, S11, L28, L29, M14`） / `未接続`: **0** / `未着手`: **7**（`C15, E23, K18, K19, K20, L27, L30`）。

**前回集計（2026-12-29 `opt/unified-v3` Scale-Up Phase 4 コード完了［`07317c5d1`、`0f7508bd` R1 レビュー待ち］時点、134 原子規則）**: `実SQL発火済`: **9**（`C12, R1, R2, R3, R4a, R5, R7a, R7b, R11`；別途 `legacy_markers` は `check_rule_reachability.py --report-only` 計測値: `L12_explain=4`, `R1_identity_map=2`, `R3=2`, `R4a_empty_fold=1`, `R7b=3`, `jit_group_agg=356`, `lamb_agg_fused=141`, `lamb_dict_jit=530`, `lamb_for_jit=730`, `stage_opt_fused=58`, `stage_opt_in_range=1`, `stage_opt_unchecked=3`） / `部分`: **125** / `未接続`: **0** / `未着手`: **0**。`check_rule_reachability.py --check-doc`: `78/78`, `errors=0`, `downgrades=0`, `mismatches=0`。`check_wiring.py --strict-stale --phase 5`: **0 allowlisted**（21 headers / 1,223 symbols、0 findings）。Scale-Up Phase 4（`9c3702ed3..07317c5d1`、8 コードコミット）で (1) `C10`/`A2-4`: `BuildEncodedStageSsaProgram` の `single_rle` ループ `"es.rle"` で `SsaRegionKind::kLoopRun` を本番生成（`7c2c33f7a`）、`TryBulkAccumulateUngroupedRle` で非グループ化 RLE `kDouble` `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` を `ExactF64Sum::TryAddScaled` 対応へ拡張（`72d4c1818`）、(2) `C3`/`C4`（および `C5`/`C7`/`C11` 既存配線確認）: `table/pax_chunk/` に `EvalPaxSubRegionIntBetween` を追加（`284b0e8b2`）し、`EvalLSTableBlockFilter` への配線・`apply_int_cmp` の PAX 復号フォールバック `cb.is_unsigned` ガード修正・死変数 `consumed_simple` 削除を実施（`bc8bea2ba`）。`C5`/`C7`/`C11` は既に本番配線済みを確認（Phase 4 監査）、(3) `L2`: `PipelineRunner::WireMultiConsumerFanout`（`pipeline_ir.cpp`）が唯一の正規実行器として既に配線済みであり、`PlanMultiConsumerFanout`（`stage_opt.cpp`）は `HighProgram::Explain` 診断専用（アドバイザリ side-table 経由の接続は行わない）、(4) `L25`/`L26`: `kFlatPairs` の AMAC 適用を `tile_len >= 256` かつ `kFlatPairsAmacMinBytes = 512 MiB` にゲートして `l26_serial` 先読みを維持し（`8714a3410`、Phase 2 `Q03` O1 退行 `1.067x -> 0.9957x` 解消；`kTupleU128` は `50b658d86` の 3 相 256 行 L1 マイクロバッファ継続）、(5) `K5b`/GroupAgg: 3 件以上の同種 `tile_split ga.chk.fp` NaN 検査ループを `BeginWhile` 外側ループへ畳み込み（`07317c5d1`；`dom_latch=0`・`alloca=0` を維持したまま `compile_max=41.19ms`［旧 `49.23ms`、`-20/-21` スピル `-36`］；`dom_latch=0` 自体は `43c24edc9` 強化後の `8714a3410` で既に成立）、(6) 拡張 G5 ゲート（`43c24edc9`）: `P2-3`/`P2-4` クロスコーパス `--aggregate-scale-up --strict-scale-up` を強化し、`aggregate_strict_fu` で追跡 **6/6** 規則が稼働（`L25=3, E21=6, E22=13, K16=2, K17=2, L12=1`、`dead_passes=[]`、`unavailable_rules=[]`、`ir_l25_marker_modules=2`、`rc=1` は既存 `sql_g5` 2 障壁のみ；詳細は [78 §5.2](78-verification.md)）。残課題は `jit_probe` 未移行 6 カーネル（`kTupleMultiInt64`/`kTupleComposite`/`kStarStepDirect`/`kFlatHeads`/`kFlatFirstHit`/`kSwiss16`）・`OpKind::kRfApply` の `expression/` 降格・`CompileFusedGroupedAggStage` の `ng > 0` インラインフィルタ・退避安全 Grace 広幅ペイロード側セグメント分割（`R9`）・厳密 JIT ベースの取り込み時 2 相 Radix 局所集約（`R12`/`L24`）・`GroupAgg` 構造的 `%rsp < 5%`・`jit_scalar.cpp:pin_defer` 広ループ分割・未接続 `TinylambBc*` 分（`TinylambBcExactAddWindow3`/`TinylambBcHash*`/`TinylambBcSliceAsciiEqCi`/`TinylambBcDec64MulDiv`）である。

### 4.0 接頭辞別 ID 索引と分割済み親 ID（永久予約）

| 接頭辞 | 件数（維持 / 分割 / 12-21新規 / 12-22新規 / 12-28新規 / 12-29新規） | 原子規則 ID |
|:---:|---:|---|
| `R` | 27（7 / 11 / 2 / 6 / 0 / 1） | `R1, R2, R3, R4a, R4b, R5, R6a, R6b, R7a, R7b, R7c, R7d, R8a, R8b, R8c, R8d, R9, R10, R11, R12, R13, R14, R15, R16, R17, R18, R19` |
| `C` | 15（6 / 0 / 2 / 6 / 0 / 1） | `C1, C2, C3, C4, C5, C6, C7, C8, C9, C10, C11, C12, C13, C14, C15` |
| `E` | 25（5 / 4 / 6 / 7 / 2 / 1） | `E1, E2a, E2b, E3, E4, E5, E6, E7a, E7b, E8, E9, E10, E11, E12, E13, E14, E15, E16, E17, E18, E19, E20, E21, E22, E23` |
| `S` | 11（5 / 0 / 1 / 4 / 0 / 1） | `S1, S2, S3, S4, S5, S6, S7, S8, S9, S10, S11` |
| `K` | 22（5 / 4 / 4 / 4 / 2 / 3） | `K1a, K1b, K2, K3, K4, K5a, K5b, K6, K7, K8, K9, K10, K11, K12, K13, K14, K15, K16, K17, K18, K19, K20` |
| `L` | 32（6 / 4 / 6 / 10 / 2 / 4） | `L1, L2, L3, L4, L5a, L5b, L6, L7, L8a, L8b, L9, L10, L11, L12, L13, L14, L15, L16, L17, L18, L19, L20, L21, L22, L23, L24, L25, L26, L27, L28, L29, L30` |
| `M` | 14（5 / 0 / 3 / 4 / 1 / 1） | `M1, M2, M3, M4, M5, M6, M7, M8, M9, M10, M11, M12, M13, M14` |

以下の 10 親 ID は単独の原子規則としては退役し、子規則群を指す履歴上の総称（umbrella ID）として**永久予約**する。新しい別規則に割り当ててはならない。

| 予約親 ID | 旧名称 | 分割先（子規則） | 既知の互換・履歴参照 |
|---|---|---|---|
| `R4` | `EmptySingletonAndOltpGate` | `R4a`, `R4b` | `lean/TinylambOpt/Execution/DistinctOnTop1.lean` の docstring（`R4a` 相当。Lean 実行可能ホストで `lake build` 時に同期、定理名は不変） |
| `R6` | `MultiplicityAndSetDemand` | `R6a`, `R6b` | — |
| `R7` | `BoundAndDynamicFilterPlan` | `R7a`, `R7b`, `R7c`, `R7d` | `HighProgram::Explain`（`executor/detail/high_program.cpp`）は `R7b=bounded` / `R7b=stop(...)` を出力する（`dba9aa16` で旧 `R7=` から切替済み）。`lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean` の docstring も `R7b` 相当（定理名は不変） |
| `R8` | `CrossOperatorSharing` | `R8a`, `R8b`, `R8c`, `R8d` | — |
| `E2` | `PerOpCheckElimAndOptimisticFp` | `E2a`, `E2b` | — |
| `E7` | `CaseToLutAndSafeFactor` | `E7a`, `E7b` | — |
| `K1` | `KeyPackAndFdDrop` | `K1a`, `K1b` | — |
| `K5` | `HierarchicalAccumulator` | `K5a`, `K5b` | — |
| `L5` | `TileSizingPeelAndWordStripMine` | `L5a`, `L5b` | — |
| `L8` | `ScratchColorSwcAndWritePlan` | `L8a`, `L8b` | — |

**新規 ID を振らず既存規則・基盤へ吸収した項目（直交性チェック、2026-12-22）**:

| 元提案 | 吸収先 | 理由 |
|---|---|---|
| `RfPiggybackAndRoiGate` | `R7a` + `R8d` + `L2` | 相乗り・1 走査統合は合成で導出。ROI ゲートは `R7a` の本来仕様 |
| `ReadEmitSetSplit` | `R1` + `G3`（`U4c`）+ `C6` | `read_set`/`emit_set` 分離は需要解析と `DemandTypedDce` の完遂 |
| `WindowTopKAndMinSortChain` | Cascades（Q8=A）+ `R7b`/`R8a`/`K6` | 論理順位・順列並替えは Cascades、物理共有は既存規則 |
| `OrderDemandDropAndUniqueAggElim` | Cascades（Q8=A）+ `R4a`/`R5` | コスト・結合順に効くため Cascades 主所有 |
| `DirectArray`・単位元初期化 | `K2` + `K4` | `DirectArrayJoin`/`DenseArray`/`UniqueRef` は `K2`、1 語ヘッダ・番兵は `K4` |
| `CompiledWindowAndTwoStack` | `K6` | Two-Stack (DABA)・Segment Tree・SIMD 境界マスクを `K6` 完遂として実装 |
| `FourClassErrorSplit` | `U4c`（`G4`） | 変換規則ではなく共有解析の型定義 |
| 構造定数 `kImm` / `kDerivedFrame` | `E5` + `C8` | 有限タグ `ShapeClass` のみ `C13` として新設 |
| 型保持・`i1` 維持 | `U4b`（`PhysType`）+ `M3` | 狭幅 SIMD 幅選択・アンパックのみ `L21` へ統合 |
| SWC / NT-store 部分 | `L8b` | 列指向 `AddTile` 退避のみ `L23` として新設 |

### 4.1 軸 1 — Work Elimination（何を計算しないか・22 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `R1` | 維持 | `DemandTypedDce` | P1 | 実SQL発火済 | G3 の需要集合和から混合 Map、集約、結合、走査の不要列・不要集約・恒等写像を削り、物理スロットを再束縛する。 | HAVING、残余、Mark、照合、エラーの暗黙需要を保持する。`COUNT(*)` はゼロ列でも可視行数を維持する。 |
| `R2` | 維持 | `ConstAndEquivColElide` | P1 | 実SQL発火済 | G1・G2 で定数列・同値キーを搬送・HT・退避対象から外し、利用先で再構築する。 | 比較で等しくても元の文字列（`und:ci` の大小差）や `±0.0` が観測される場合は置換しない。NULL 補完域をまたがない。 |
| `R3` | 維持 | `LatticeFilterSimplify` | P1 | 実SQL発火済 | G2（`INT64`/`DATE`/`DOUBLE`/`Decimal`/NULL/文字長）で走査・写像・集約キーを通る制約を簡約し、恒真フィルタを削除、通過不能なら空にする。同一 AND 内も先行項から左→右へ簡約する。 | 述語自身を仮定した循環証明を禁じる。NULL、`NaN`、空入力の全体集約（1 行）と先行エラーを保存する。 |
| `R4a` | 分割 | `EmptyAndSingletonFold` | P1 | 実SQL発火済 | G3 の確定上限 `upper_bound == 0` で空枝を畳み、`≤ 1` の Order・TopN・Distinct の省略および GroupAgg のグループ化・ハッシュ省略を行う（Wave F `71423d8f` / `ba1d1253`: `OocSingletonReduceSink` で単一 `kReduce` 接続済み、`EXPLAIN` は `input_rows=` 出力）。 | `upper_bound == 0` では、非グループ全体集約と空グループ集合 `()` を含む `GROUPING SETS`（`ROLLUP`/`CUBE`）は 1 行を返すため空へ畳まない。`LEFT`/`RIGHT`/`FULL` の空側は保存側の NULL 補完を維持し、`ANTI` の右空は左入力をそのまま保持する。`upper_bound ≤ 1` では、Order・TopN は `OFFSET == 0`（TopN はさらに `LIMIT > 0` かつ `WITH TIES` なし）を要求し、GroupAgg は集約評価・最終化（`COUNT(NULL) = 0`、`HAVING`、空入力の全体集約等）を保持してグループ化・ハッシュのみ省く。エラーを持ち得る入力の消費省略は G4 で禁止し、推定行数は使わない。 |
| `R6a` | 分割 | `SetDemandToSemi` | P1 | 部分（P2完遂） | 下流が `Set` 需要で右側生存値が不要（または左キーで一意決定）なら `Inner → Semi` に縮約する。 | `DISTINCT` でも右側生存値が異なり得る場合は不可。残余後の全生存値が決まり復元可能な場合に限り、残余述語のエラーを保存する。 |
| `R6b` | 分割 | `DomainCardinalityNarrow` | P1 | 部分（P2完遂） | ① ビルド一意（PK または `Finalize` 時 `Guard`）なら結合を `Subset(1:0..1)` へ降格する。② 片側列のみ生存なら一致件数を `Weighted` で後続集約へ運ぶ。 | 重み積と集約の溢れ、外部結合の補完行を検査する。`ExactF64Sum` では `x * w` を `double` で先に丸めず厳密に加算する。 |
| `R7a` | 分割 | `JoinRuntimeFilterPlan` | P1 | 実SQL発火済（Scale-Up P3: 選択率順 RF 評価とバイパススキップを走査両経路へ配線） | 結合 RF・RPT・退避時 Split-Block Bloom の `rf.build`/`merge`/`apply` を単一計画化する（`Inner`/`Semi`/方向付き `Anti`）。Wave F（`07c0d7d3`, `98a45ab2`, `ec16b20c`）で `TableStatistics` の `est_ndv` による Bloom サイズ決定および拡張型（`kDouble`, `kBytes`, `kTimestamp`, `kDatetime`, `kInterval`, `kTime`; `kNumeric` 除外）の走査・シンク対応を有効化済み（`allow_extended_key_types = true`）。Phase 0 で `RptGraph{Node,Edge}` の `est_ndv` 配線・ROI ゲート・`EnableDynamicBypass` を接続済み。Scale-Up Phase 3（`6d40f1b50`, `e9c9d69c2`）で `ParallelTableScanSource` と `FullScanIterator` の両経路にスナップショット鍵の選択率順 RF 評価（`ObservedPassRate()` 昇順、`has_dense_bits()`＋元インデックス同順位タイブレーク、`RejectsAll()` を `IsDynamicallyBypassed()` より先に評価、全 NULL スキップ時も `RecordSampleRejectedBatch` 維持）を実装済み。`OpKind::kRfApply` の `expression/` 側降格は残課題。 | 偽陰性ゼロ。未完区画・飽和時は公開を停止する。通常 `Anti` の NULL 行を誤棄却しない。`kDouble` は Bloom のみ（`-0.0 → +0.0`、`NaN` 通過、`MinMax` なし）。 |
| `R7b` | 分割 | `LimitAndRankPushdown` | P1 | 実SQL発火済 | `LIMIT + OFFSET`（DAG 全読者の最大値）を Sort・`UNION ALL`・Window 順位へ伝播する。`EXPLAIN` は `R7b=` を出力する（`dba9aa16`）。 | `WITH TIES`・同順位の欠落・エラー隠蔽を禁じる。共有 CTE は全読者が確定した場合のみ。加算の飽和時は適用しない。 |
| `R7c` | 分割 | `TopNFencePushdown` | P1 | 部分（P4拡張） | TopN の暫定 K 番目閾値を動的 `rf.apply` としてスキャン・ZoneMap・射影へ送る。 | 照合・`NULLS FIRST/LAST`・同順位を保存する（`WITH TIES` は**棄却条件**を厳密不等号とし、保持条件は非厳密 — 例: `ASC` なら `<= fence` を保持し `> fence` のみ棄却）。先行エラーを隠し得る列には適用しない。 |
| `R7d` | 分割 | `GroupByLimitStop` | P1 | 部分（P4拡張） | `ORDER BY`・HAVING のない `GROUP BY ... LIMIT K` で K 群到達後に新規キー受付を停止する。 | 既存 K 群の更新は最後まで継続する。破棄群の集約エラー（`SUM` 溢れ等）が観測され得る場合は不可。`DOUBLE` の有限入力だけでは和の安全を証明できない。 |
| `R8a` | 分割 | `WindowSortAndBoundShare` | P1 | 部分（カウンタ未配線） | 複数 Window 間で互換なソートとパーティション境界計算を共有する（Wave F `1ed89e4f` で `ooc_window_sink.cpp` に正規化・接頭辞ソートおよび境界共有を実装済み）。 | フレーム（`ROWS`/`RANGE`/`GROUPS`）、`EXCLUDE`、同順位、照合、NULL 順を保存する。 |
| `R8b` | 分割 | `DistinctOnToTop1` | P1 | 部分（退避葉のみ） | `DISTINCT ON` を群ごとの Top1 選択・共有へ変換する（Wave F `aeffc829` で整列済み葉の grant 課金 Top1 ハッシュ縮約を実装済み）。 | 初出・順序キー・NULL・同順位・非キー列の対応と、後続行の評価エラー契約を保存する。 |
| `R8c` | 分割 | `RollupLatticeReagg` | P1 | 部分（P1/P3拡張） | `ROLLUP`/`GROUPING SETS` を最細粒度からの階層再集約（ラティス）で共有する。 | G6 で分解可能な状態のみ再集約する。空群と `GROUPING` ビットを保存し、Reduce 内の状態束縛は `K3` に任せる。 |
| `R8d` | 分割 | `SharedSnapshotScan` | P1 | 部分（P4完遂） | 同一スナップショットの N 枝走査を共有し、各枝述語の OR 包絡を走査へ押し下げる。 | 各読者の選択・取消・途中離脱・背圧を保存する。異なるスナップショットを混在させない。 |
| `R11` | 新規 | `DisjunctiveBranchMask` | P1 | 実SQL発火済 | 結合上の `∨(Ai(L) ∧ Bi(R))`（`k ≤ 64`）を左右で `u8/u16/u32/u64` の `l_mask`/`r_mask` に事前計算し、結合後を `(l_mask & r_mask) != 0` に置換する。`Inner` は `mask == 0` を事前棄却する（`LEFT ON` は右のみ棄却・左は探索スキップ）。 | TRUE-only 観測かつ持ち上げる項が G4 `total`（無例外・非揮発）であること。例外可能・両表またぎ項 `Ci` は後段に残しビット `i` でガードする。 |
| `R13` | 新規 | `RuntimeEmptyAndSingletonBypass` | P1/L0 | 部分（W7実装済・`r13_bypass`） | ビルド公開時に `build_rows == 0` ならプローブを即終了、`NullAwareAnti` で `build_has_null` なら即終了、`build_rows == 1` なら HT 探索をレジスタ定数比較へ置換する（Wave 7 `ooc_hash_join_sink.cpp`: `HasPotentiallyThrowingProbeOp` ガード＋DHJ 常駐 singleton 直接比較、`Pipeline:` に `r13_bypass` 出力）。 | `Strict` の観測可能なプローブ側エラーを隠さない。`LEFT`/`RIGHT`/`FULL` の保存側 NULL 補完と `ANTI` の右空＝左全通過を保存する。 |
| `R14` | 新規 | `ExistenceBuildDedup` | P1 | 部分（W7実装済・`r14_dedup_dropped`） | 残余述語のない `Semi`/`Anti`/`Mark`/`NullAwareAnti` のビルド側で重複キーを即時破棄し、`unique_keys = true` を確立する（Wave 7 `ooc_hash_join_sink.cpp`: `BuildIntegers`/`BuildTupleJoinIndexFromCollection`/`OocHashBuildSink::Finalize` 実装済、`Pipeline:` に `r14_dedup_dropped` 出力）。 | `NullAwareAnti`/`Mark` ではビルド側 NULL 存在の 1 bit を必ず保持する。`K1b` の同値性（`±0.0`・`NaN`・照合）に従う。 |
| `R15` | 新規 | `ExistenceAndMarkAsMask` | P1/P2 | 部分（W7実装済・`r15_mask`） | `Semi`/`Anti`/`NullAwareAnti` を無コピーの `domain.filter` へ、`Mark` を 3VL `(mark_bit, mark_null)` の `Word64` 出力へ降格する（Wave 7 `ooc_hash_join_sink.cpp`: Semi/Anti 無コピー選択出力＋Word64 2VL/3VL Mark マスク、`Pipeline:` に `r15_mask` 出力）。 | `build_empty` / `build_has_null` の 2 bit `Guard` で空ビルド・NULL 混在時の 3VL を保存する。残余述語のエラー順を維持する。 |
| `R16` | 新規 | `AggFinalizeBoundPrune` | P1 | 部分（W7実装済・`r16_pruned_groups`） | `HAVING` / `TopN` フェンスを `GroupAgg::Finalize` および区画マージへ押し込み、厳密上界で不要群を事前フィルタする（Wave 7 `ooc_group_agg_sink.cpp`: `CompactState::{SharedLeadFence,ExtractHavingBounds}`＋枝刈り前 `CheckAllGroupSumOverflows`、`pipeline_lowering.cpp` の安全スカラー `HAVING` 押込み、`EXPLAIN` に `[r16_pruned_groups=N]` 出力）。 | 省略される群の最終化・後続式が無例外であることを G2/G4 で証明する（`SUM` 溢れ等を隠さない）。 |
| `R17` | 新規 | `DistinctSetOpPhysicalCanon` | P1 | 部分（W7実装済・`r17_group_agg`） | `OocDistinct`/`OocSetOp` の `RowAt` 経路を廃止し、`GroupAgg(keys, {})`・`Semi`/`Anti`・`(cnt_L, cnt_R) + expand` へ物理正規化する（論理変換は Cascades 所有；Wave 7 `ooc_sort_distinct_sink.cpp`: 非整列全列非照合スカラー `DISTINCT` 1..16 列をゼロ集約 `OocGroupAggSink` へ委譲、`EXPLAIN` に `[r17_group_agg=true]` 出力。`SetOp` 統一は残課題）。 | `K1b` の NULL/`±0.0`/`NaN`/照合同値性と `ALL` の多重度（`min`/`max(0, L-R)`）を保存する。 |
| `R18` | 新規 | `SkewHotKeySplit` | P1/L0 | 部分（`ooc_group_agg_sink.cpp` で実装済・カウンタ配線済 `r18_hot_rows`） | `R12` の双対。MCV または実行時検出したホットキーを局所小キャッシュ / ブロードキャスト表へ分離し、単一区画の偏りを解消する。 | 外部結合・`Semi`/`Anti` の未一致フラグと重複度を保存し、ホット側と通常側で二重出力・欠落を起こさない。 |
| `R19` | 新規（12-29） | `UniversalGraceBloomAndCoalescedSpill` | P1 | 部分（Scale-Up v2 Wave S1a 実装済: R19-1 全型 K14 ハッシュ Grace Bloom［579bfb443］＋ R19-2 バケット別 >= 128 KiB grant 課金タイルステージング［1fbf0c651］；軽量ブロック圧縮・ペイロード分離は Wave S4 残課題） | 全型対応の `K14` パーティションハッシュ Grace Bloom、バケット別 `>= 128 KiB` 列指向合流ステージング＋軽量ブロック圧縮スピル、および Grace 退避時の広幅ペイロード分離（`R9` の OOC 拡張）を提供する。 | `NullSafe`・外部結合保存側を正確に除外し、`K1b` 同値性（`±0.0`/`NaN`/照合正規化）を保存する。ステージング確保は全量 `QueryMemoryGrant` に課金し、`SpillStore` / `kNoSpace` 契約を維持する。 |

### 4.2 軸 2 — Frequency, Fiber & Codec（どの頻度・符号化空間で計算するか・14 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `C1` | 維持 | `TwoStageCodecBoundary` | P2 | 部分（P3実装済・カウンタ未配線） | 11 方式 PAX / 14 タグ TLCS を固定長 `CodecDesc` に束縛し、前段（1 列 × SubRegion 圧縮処理）と後段（`Flat`/`Const`/`DictCodes`/`ForBitPack`/`Rle`/`RowRef` の 6 正規表現）を 2 段分離する。 | 境界ごとに型・幅・辞書世代・NULL・符号・実長・MVCC `visibility` を再確認する。非対応なら同じステージの正規表現へ復号する。 |
| `C2` | 維持 | `ScopeHoistGcmEarly` | P3 | 部分（P3実装済・カウンタ未配線） | GCM Schedule-Early。G1 の `safe_scope` に基づき、純粋式・記述子ロード・辞書上関数・辞書上 `ht.probe`・RLE run 評価・ガード判定を最外スコープへ移す。 | 支配マスク・初回実行の有無・状態公開・辞書世代を保存する。空入力で例外を新設しない（失敗可能式は `(val, err)` を前計算し要求時のみ観測）。 |
| `C3` | 維持 | `CodecPredPushdown` | P2 | 部分（P3・Scale-Up P4 統合済・カウンタ未配線） | `Const` 即値判定、`ForBp` の基底・刻みを含む広幅逆算、`Dict`/`OpDict` ビット集合・順序範囲、`Rle` の run 判定、`Alp` 単調閾値＋例外パッチ、`Fsst` 空文字判定を行う（Wave F `3087763d` で PAX サブ領域述語・`CanPushCodecPredicate` へ接続、Phase 3 `4e0899b6` で `requires_exception_patches`/`empty_only` 連携および `TileRleMeta::run_id` を統合、Scale-Up Phase 4 で `table/pax_chunk/` に `EvalPaxSubRegionIntBetween` を追加［`284b0e8b2`］し `EvalLSTableBlockFilter` へ配線・`apply_int_cmp` PAX 復号フォールバックの `cb.is_unsigned` 修正・`consumed_simple` 削除を実施［`bc8bea2ba`］）。 | 逆算の溢れ、`Alp` の丸めと例外配列、`OpDict` の照合一致を確認する。`Fsst` は非正準符号のため証明済みの空文字判定に限定する。 |
| `C4` | 維持 | `DictFunctorAndLutFuse` | P2 | 部分（P3・Scale-Up P4 統合済・カウンタ未配線） | 辞書上の多段関数適用を 1 枚の `(val, err)` LUT に合成する。小表（`dict_size ≤ 16`）は `pshufb`/`tbl` シャッフル、述語は `u64` ビット集合にする（Wave F `3087763d` の整数辞書述語 LUT［`EvalPaxDict16IntSub` AVX2 `pshufb`/NEON `tbl1`］に加え、Phase 3 `73e5c08d` で `OpTraits::{injective,monotonicity}` および `PlanCodecStage` 経由の `ExecuteStageTierC0` 遅延 LUT 評価、Scale-Up Phase 4 で `EvalPaxSubRegionIntBetween`［`284b0e8b2`/`bc8bea2ba`］による圧縮整数/日付 `BETWEEN` 押込みを統合済み）。 | 未参照辞書エントリの例外を出さず実参照行でのみ発火する。非単射写像では一意性を、非単調写像では順序を独立に再判定する（`injective` と `monotonicity` を分離、Phase 0）。範囲外コードを拒否する。 |
| `C5` | 維持 | `CodecAggPushdown` | P2 | 部分（P3統合済・Scale-Up P4 配線確認済・カウンタ未配線） | ブロック/SubRegion 要約から件数・極値・和を直接応答する。`Const`/`Rle` は重み付き更新、ローカル `Dict` はコード添字のブロック内 2 段集約へ渡す（Phase 3 `4e0899b6` で `AllVisible` TLCS/PAX ブロック要約の `COUNT`/`MIN`/`MAX`/`SUM` 直接応答・`pipeline_ops.cpp` の `AllVisible` PAX サブ領域厳密整数 min/max および `CanPushCodecAggregate`［`stage_opt.cpp`］を統合・配線確認済み）。 | `visibility == AllVisible` かつ対象行と要約・述語範囲が一致し、NULL・削除・差分・群・精度を反映できる場合のみ。`Alp` の `SUM(DOUBLE)` を整数和で代用しない（`ExactF64Sum` 維持）。 |
| `C7` | 新規 | `DictCodeJoinAndRemap` | P2 | 部分（P3実装済・Scale-Up P4 配線確認済・カウンタ未配線） | 同一辞書・同一照合ならコードを直接比較する。異なる小辞書やビルド側 HT には `Dict(d)` スコープで `code → (bucket_head / target_code / miss)` 変換表を 1 回構築する（`ooc_hash_join_sink.cpp` に `BuildPaxDictCodeRemap`＋`kDictProbe`［`ProbeDictCodesTierC0` フォールバック付］および複合辞書リマップ［`jit_probe.cpp`］が本番配線済み、`kNullAwareAnti`・`is_probe_outer` は fail-closed 除外）。 | 照合で複数項目が同値になる場合、NULL、重複チェーン、辞書寿命、`dict_size << rows` の費用条件を確認する。 |
| `C8` | 新規 | `DerivedFramePrecompute` | P2 | 部分（P1拡張） | `kFrameSlot` から `Query` スコープで補助値（除算逆数 `{mul, shift, sign}`、`StringSlice` 8 B ヘッダ、コンパイル済み `LIKE`/Regex/`IN` 記述子、`DATE` 単位、再スケール済み `Decimal`）を生成する。 | コードキーを増やさず再束縛ごとに再計算する。空入力や未選択腕で不正パターン等の SQL エラーを先行発火させない（`err_tag` をフレームに保持し遅延観測）。 |
| `C9` | 新規 | `NullBitmapWordLift` | P3 | 部分（P0最小・P1完遂） | NULL 厳格な部分グラフを `Word64` 平面へ昇格し、`u64` レジスタ累積で 64 行 1 ストアにする。全非 NULL は書込 0（`null_bm == nullptr`）とし、`bm.scan` ループと毎行 NULL RMW を全廃する。 | 非 NULL 厳格演算（`IS NULL`・`COALESCE`・`AND`/`OR`・`IFERROR` 等）は境界で分離する。末尾語の無効ビットをマスクする。 |
| `C10` | 新規 | `RunAlignedIntersection` | P2 | 部分（W7カウンタ配線済・`c10_run_aligned_{batches,runs}`；Scale-Up P4 で `kLoopRun` 本番接続・`kDouble` RLE 集約拡張済） | 複数の `Rle`/`Const` 列を共通細分し、`Weighted` ドメインのまま後段へ渡す（Wave 7 `pipeline_ir.cpp`: `c10_run_aligned_{batches,runs}` 及び `Rules fired: lamb:C10` 配線済；標準スイートでは 0 件。Scale-Up Phase 4 で `BuildEncodedStageSsaProgram`［`expression/jit_encoded.cpp`］の `single_rle` ループ `"es.rle"` を `SsaRegionKind::kLoopRun` へ切替［`7c2c33f7a`］し、`TryBulkAccumulateUngroupedRle`［`ooc_group_agg_sink.cpp`］を `ExactF64Sum::TryAddScaled` 経由の非グループ化 RLE `kDouble` `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` へ拡張［`72d4c1818`、`len==0` NULL run スキップ］。グループ化集約は引き続き `kRle` 対象外）。 | 平均 run 長 `< 4` は `Flat` へ戻す。`ExactF64Sum` は `x * w` の先行丸めをせず厳密重み加算し、整数和は `Int128` 溢れを検査する。 |
| `C11` | 新規 | `ProductDictAndDictGroupBy` | P2 | 部分（P3 1/2キー実装済・Scale-Up P4 配線確認済・カウンタ未配線） | `∏(card(D_i) + has_null_i) ≤ B_lut` のとき複数辞書列を合成コード化し、多列 LUT またはハッシュなし `DenseArray` 集約へ渡す（`ooc_group_agg_sink.cpp` の `DictGroupBy` が 1 キー `u8`/`u16`［`<= 65536`］および 2 キー `u8` 非照合 `kDict` VARCHAR で grant 課金 `CompactState` gid 表へ本番配線済み）。 | 照合同値（`und:ci`）の縮約、NULL 専用コード、積の溢れ検査、範囲外コード拒否（`kCorrupt`）を行う。 |
| `C12` | 新規 | `EncodingPreservingTransfer` | P2 | 実SQL発火済（W7カウンタ配線・`c12_encoded_transfer_cols`） | `Const`/`Dict`/`Rle` を `TileView` 演算子間で `Flat` 化せず保持して受け渡す（Wave 7 `pipeline_ir.cpp`/`pipeline_ops.cpp`: `c12_encoded_transfer_cols` 及び `Rules fired: lamb:C12` 配線済、代表スイートで 102 回発火確認）。 | 借用寿命を `BufferPin` で管理し、退避前に所有化する。`dict_size > rows` 等で不利な場合は `Flat` へ解除する。 |
| `C13` | 新規 | `FrameSlotShapeClassify` | P2 | 部分（P1で全8 `DivClass` タグ特化済・カウンタ未配線） | `kFrameSlot` の有限 `ShapeClass` タグ（`DivClass`/`LikeShape`/`InTier`/`SliceLenClass`/`DecScale`、§3）を IR・G2・JIT キャッシュキーへ昇格し、ループ内 `switch` と不要ヘルパ呼出を消去する（Phase 1 で `expression/jit_scalar.cpp` のスカラー/ベクトル `kDivMagicI64` が `DivClass` 全 8 タグ `kZero`/`kReplay`/`kPosOne`/`kNegOne`/`kPow2Pos`/`kPow2Neg`/`kI32Magic`/`kI64Magic` を特化済；他タグ・`lamb:C13` カウンタは後続課題）。 | 正確な値・閾値・`[min, max]` はキーに混ぜない。P2 最先頭で確定し、版数上限を `M8`（最大 8 版/ステージ）で管理する。 |
| `C14` | 新規 | `WeakestPrecondGuardInject` | P3 | 部分（W1実装済・カウンタ未配線） | 検査除去・高速経路の後方最弱事前条件（WP）を導出し、ブロック/タイル入口の `O(1)` ビットマスク検査へ集約する（充足版 1＋一般版 1）。 | 厳密要約（`Proven`/`Guard`、ZoneMap 等）のみ使用し、`Estimate` は厳禁。`[min, max]` は JIT キーに含めず `unchecked` ビット列のみ含める。 |
| `C15` | 新規（12-29） | `DirectCodecBlockLowering` | P2 | 未着手 | `LSTable`/`Tlcs` 圧縮ブロック（`Flat`/`FoR`/`FastLanes BitPack`/`Dict`/`RLE`/`ALP`）＋ Runtime Filter 評価を C++ `EvalLSTableBlockFilter` 往復なしで単一 `LambSSA` ブロックステージへ直結し、生存マスクのみ `Schedule-Late` 復号する。 | `pax_num` 等の無制限ヒープ確保を廃止し `L8a` 固定スクラッチへ統一する。非 `AllVisible` ブロックの MVCC 可視性ビットマスクを親 `active_mask` へ AND 合成する。 |

### 4.3 軸 3 — Algebraic, Type & Representation Lowering（どの代数形・物理幅・構造で表すか・46 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `E1` | 維持 | `CanonicalizeAnd3VlStrip` | P2 | 部分（P1完遂） | 可換項を正規化し、TRUE-only 観測点（`WHERE`/`ON`/`CASE` 条件）で 3VL `(bits, null)` を `i1` に縮約する。`i1 ↔ i64` 往復と証明済み `bool_canonical` の `EmitNonBool` を除去する。 | `NOT`、投影、`IS NULL`、短絡に必要な `UNKNOWN` を失わない。`FALSE AND` エラー式の交換を禁じる。 |
| `E2a` | 分割 | `ProvenCheckElim` | P3 | 部分（P1完遂） | G2 の `Proven` 事実で `sadd/ssub/smul.with.overflow`、ゼロ除算、`INT64_MIN / -1`、シフト幅、`DOUBLE` の `IsFinite`/`IsInf`、`DATE` の冗長クランプを命令別に除去する。 | 全入力・中間結果・全有効レーンで成立すること。`DATE` は格納・境界で検証済みの場合のみ内部クランプを省く。 |
| `E2b` | 分割 | `GuardedOptimisticCheck` | P3 | 部分（P0接続・P1完遂） | ZoneMap/`SubRegion`/`Tile` の `Guard` で「溢れなし・全有限・`NaN` なし」を検査し、成功枝を `unchecked` 版へ分岐する。 | 統計（`Estimate`）の使用は厳禁。ガード失敗・非正規数・`±0.0`・境界外は未公開のまま一般形で正確に評価する。 |
| `E4` | 維持 | `NarrowAndStrengthReduce` | P3 | 部分（P0一部・P1完遂） | G2 値域で整数演算を `i8/i16/i32` へ狭幅化する。範囲判定 `(u)(x - lo) <= (hi - lo)`、定数/`C8` 除算・剰余の `mulhi`、`2^k` シフト、数学 intrinsic（`sqrt`/`floor`/`ceil`/`trunc`/`round` 等）へ簡約する。 | 符号拡張、負数の丸め、ゼロ除算、`INT64_MIN / -1`、`lo > hi`、暦境界、中間幅の溢れを確認する。`DOUBLE` の FMA 融合（`contract`）は禁止する。 |
| `E5` | 維持 | `SelectiveConstSpecialize` | P3 | 部分（P1完遂） | 命令選択が変わる定数（シフト幅、短い固定長比較、`SUBSTR` 固定位置、除数 `2^k`、`DATE_TRUNC` 単位、小 `IN` 要素数）だけを予算内で `kImm` 特化する。 | 通常の比較閾値は `kFrameSlot` のまま読む。特化値は鍵またはガードに含め、版数・コード量上限を `M8` で管理する。 |
| `E6` | 維持 | `MaskedGvnAndDce` | P3 | 部分（P0修正・P1完遂） | ステージ全体（フィルタ・射影・キー・ハッシュ・集約引数）で値番号付け（GVN）による共通式統合と効果考慮 DCE を行う。物理配置は `C2`/`C6` に委譲する（P3 内で 2 回実行）。 | 型、照合、ドメイン、状態版、`ErrorRegime`、`eq_group`、定義マスクを照合する。共有元が全利用を支配し、失敗し得る式の評価域を広げない。 |
| `E7a` | 分割 | `CaseToLut` | P2 | 部分（P1/P3完遂・Scale-Up P2で `kImm` 定数 `StringSlice` グローバル化済） | 狭い整数・辞書コード上の単純 `CASE` を定数表引き（または `pshufb`/`tbl`）へ変換する（Scale-Up Phase 2 で `kImm` リテラル向けに `AddConstTableBytes` / `AddConstSlice` による定数 `StringSlice` グローバル発行と `Select` 異ドメイン `alias_set` マージを導入済；`TinylambLiteralSlice` は `kFrameSlot` 向けのコールド経路フォールバックとして残置）。 | 未選択腕の例外・副作用がないこと。`ELSE` と `NULL` を別スロットで保持する。 |
| `E7b` | 分割 | `AffineAggFactor` | P2 | 部分（ng=0接続済） | `SUM(a * x + c)` を `a * SUM(x) + c * COUNT(x)` へ分解する（Phase 2 で `OocGroupAggSink::TryRunUngroupedFactoredAggs` の非グループ化 `INT64` `SUM`/`AVG`・`kPartial` に `TryFactorAffineSum`/`FinalizeAffineSum` 経由で接続済み、`[affine_sum_batches=N]`。`ng > 0` および `ForBp` の `base + code` は残課題）。 | 整数・固定小数点のみ（`DOUBLE` は丸めが変わるため禁止）。行式 `a * x + c` の非溢れ・NULL・空群を確認し、`Int128` 以上で合成して最後に 1 回だけ範囲検査する。`SUM(x)` の先行最終化は禁止。 |
| `E8` | 新規 | `FrameConstEquivClass` | P2 | 部分（P0接続・カウンタ未配線） | 束縛時に同一 `(type, raw_bits, collation, scale)` の `kFrameSlot` に同じ `eq_group` を付与し、`E6` の CSE を可能にする。 | `-0.0` と `+0.0`、`NaN` ペイロード、数値スケールを区別する。再束縛で同値関係が分裂したら別キーまたは非共有版を使う。 |
| `E9` | 新規 | `InSetPhysicalLower` | P2 | 部分（P3完遂） | 定数 `IN` を集合特性で段階化する（`0/1` 比較、`2..4` 分岐なし比較、`span < 64` 単一 `u64` マスク、`span ≤ 65536` 密ビットセット、小文字列 8 B 接頭辞、大規模は凍結オープンアドレス表）。 | 集合内 `NULL` 有無フラグを分離し `NOT IN` の 3VL を保存する。照合、`-0.0`/`NaN`、`INT64`/`DOUBLE` 混合に注意する。 |
| `E10` | 新規 | `DecimalScaleAlgebra` | P2 | 部分（格納のみ・P3完遂） | `NUMERIC(p, s)` を `Decimal64(i64)`（`p ≤ 18`）/ `Decimal128(i128)`（`p ≤ 38`）のレジスタ演算へ下ろし、共通スケール化・定数事前スケーリング・再スケール遅延を行う。 | `U3` の固定小数点物理格納が前提。中間精度上限（`i128` 超過時は広幅/C++ へ）と丸めモードを AST と完全一致させる。 |
| `E11` | 新規 | `TextPatternDecompose` | P2 | 部分（P3完遂） | `LIKE`/`CONTAINS_SUBSTR`/`REGEXP_CONTAINS` を「安価な必要条件プリフィルタ（最小長・固定接頭辞/接尾辞・希少 2 B 対 SIMD 走査・必須リテラル）`AND` 厳密照合」へ分解する。 | 偽陰性ゼロ。`und:ci` の UTF-8 大小変換、エスケープ、`%`/`_`、正規表現のアンカー・改行を保存する。 |
| `E12` | 新規 | `SliceViewAndConcatFuse` | P2 | 部分（P3完遂） | `BYTES` および `ascii_only` 証明済み `STRING` の `SUBSTR`/`LEFT`/`RIGHT`/`TRIM`/`REGEXP_EXTRACT` を借用スライス化し、連鎖 `CONCAT` を 1 パス長計算＋1 回確保＋直書きへ統合する。 | 借用元の `BufferPin` 寿命を `C6` で管理する。非 ASCII は UTF-8 コードポイント経路へ `Guard` 分岐する。`kTooBigData` 上限検査を維持する。 |
| `E13` | 新規 | `MultiExtractFuse` | P2 | 部分（P3完遂） | 同一 `DATE` からの複数 `EXTRACT` を 1 回の `civil_from_days` に統合し、同一 `JSON` からの複数抽出を単一パースに統合する。 | `DATE` の範囲検査は 1 回行う。`JSON` は各パスのエラー・NULL と `active_mask` を保存する。 |
| `K1a` | 分割 | `FunctionalDepKeyDrop` | P3 | 部分（P2完遂） | 証明済み関数従属性（PK→他列、`x → f(x)`、定数等値）で `GROUP BY`/`ORDER BY`/`DISTINCT` の冗長キーを比較・ハッシュ対象から除外し、`ANY_VALUE` として保持する。 | 照合、`±0.0`、`NaN`、NULL の一意性（`UNIQUE` の複数 NULL）を確認する。 |
| `K1b` | 分割 | `KeyBitPackAndOrderNorm` | P3 | 部分（P2完遂） | 等値キーを `u64`/`u128` へビットパックし、順序キーを `ASC/DESC`・`NULLS FIRST/LAST`・符号・IEEE-754 全順序・接頭辞込みの `memcmp` 可能な正規化列へ詰める。 | NULL・`NaN`・`±0.0`・照合を正規化する。切り詰めた文字列接頭辞には完全比較を残し、元値復元が必要な列を失わない。 |
| `K2` | 維持 | `LookupStructSpecialize` | P3 | 部分（P2接続済） | `Single(ng=0)` / `Bitset` / `DenseArray` / `DirectArrayJoin` / `UniqueRef` / `SaltedOpenAddr` / `TwoStageRadix` から探索・集約構造を選ぶ。 | 値域・一意性は `Proven` または公開時 `Guard`。全配置を `QueryMemoryGrant` に計上し、容量超過時は未処理分を失わず拡張・退避する。 |
| `K3` | 維持 | `AggStateAlgebra` | P3 | 部分（INT64・P2完遂） | G6 と `E6` 後の SSA ID（計算式含む）から Reduce 内で `SUM`/`AVG`/`COUNT`・モーメントの `StateBindings` を共有し、`COUNT(non_null)` を `COUNT(*)` へ簡約する。 | 引数、`FILTER`、`DISTINCT`、順序、NULL、精度、重みを一致させる。`SUM` の `INT64` 範囲検査と `AVG` の 1 回丸めは最終化で独立に行う。 |
| `K4` | 維持 | `StateLayoutAndSentinel` | P3 | 部分（P2接続済） | 一律 24 B `JitGroupAggSlot` を廃止し、集約種別ごとの可変狭幅パック配置（`AggStateLayout`、`ef62c5bc` で導入＋Phase 2 Slice B で 64 bit 以下のヘッダを 1 語 8 B へ統合）・単位元初期化・静的型での `tags` 毎行書込除去を行う。 | 空群判定、浮動小数の初値、`±0.0`、`NaN`、更新・結合・退避・復元のレイアウト互換（既存の `tag 5` と `pending` の意味を含む）を保存する。 |
| `K5a` | 分割 | `HierarchicalIntAccum` | P3 | 部分（P2完遂） | `SUM(INT64)` のタイル内部分和を G2 値域または `sadd` ガード付き `i64`/`i32` で累積し、タイル末に `Int128` 状態へ 1 回加算する。 | 重み積と全接頭和の非溢れを証明するか、溢れ検出時に未公開タイルを `Int128` で再実行する。末尾だけの拡幅は不可。 |
| `K5b` | 分割 | `ExactF64RegWindow` | P3 | 部分（Scale-Up P2で `ReduceStage` 多鎖 ILP・grouped SoA OOW 非離脱フラッシュ実装、P4 で `ga.chk.fp` 畳み込み済） | `SUM`/`AVG(DOUBLE)` で固定指数窓 `[w0, w0+1]`（64-bit 指数幅）の 3-limb `<W x i64>` レジスタ累積器を置き、窓内正規数と `±0.0` を分岐なし累積してタイル末に `ExactF64Sum` へ 1 回反映する。窓外レーンのみ `TryAddBits` へ送る（`TinylambBcExactAddBits` を接続済；Scale-Up Phase 2 で非グループ化 `ReduceStage` に多鎖 `ExactF64WinStep` ILP［厳密ペアワイズ limb マージ＋`.t` 末尾］を追加し、grouped SoA/単一群では `FlushSoaOowLanes` / `ga.k5b.chunk` によるタイル非離脱 OOW フラッシュと全昇格後の `kSoaInl -> kSoa` 再開を実装済。Scale-Up Phase 4 `07317c5d1` で 3 件以上の同種 `tile_split ga.chk.fp` NaN 検査ループを `BeginWhile` 外側ループへ畳み込み、`dom_latch=0`・`alloca=0` を維持したまま `ga.chk.fp` IR サイズとスピル（`-20/-21` で `-36`）・`compile_max=41.19ms`（旧 `49.23ms`）を削減（`dom_latch=0` 自体は `43c24edc9` 強化後の `8714a3410` で既に成立）；既存 `rsp=6.60%` / worst `tinylamb_group_agg_exec$tl33=13.16%` は構造課題として継続。`TinylambBcExactAddWindow3` は本番未接続）。 | タイル長 `≤ 1,024`（`1024 × 2^52 = 2^62 < INT64_MAX` で溢れ不能）。`kSeen` と `kNonNegativeZero` を別ビットで保持し、`-0.0`・`NaN`・`±Inf`・非正規数をビット厳密に保存する。`fast`/`reassoc`/`contract` 禁止。 |
| `K6` | 維持 | `WindowKernelSelect` | P3 | 部分（P4完遂） | 累積・逆更新スライディング・Two-Stack（DABA）・Segment Tree・SIMD 境界マスク・再集約、および単一巨大区画の並列レンジ評価を選ぶ。 | `ROWS`/`RANGE`/`GROUPS`、同順位、`EXCLUDE` を保存する。特殊値の有無だけを記録する `ExactF64Sum` は個数管理なしに逆更新しない。 |
| `K7` | 維持 | `HashAndRfDedup` | P3 | 部分（P2完遂・Scale-Up P1で `BuildFusedGroupAggSsa` 再利用接続済・カウンタ未配線） | 同一 `HashSpec`（キー正規化・照合・NULL・関数・seed）のハッシュを `rf.apply`・区画化・`ht.probe`・`agg.upsert`・再分割間で共有する（Phase 1 で `expression/lamb_facts.hpp` の `HashEquivKey`/`HashEquivMap` と `expression/stage_opt.{hpp,cpp}` の `PlanStageHashReuse` を `BuildFusedGroupAggSsa` へ接続済）。 | `HashSpec` が異なれば共有不可。`Semi` の探索省略は全キー・残余なしの正確な存在判定（非近似）に限る。通常 `Anti` の NULL 行を誤棄却しない。 |
| `K8` | 新規 | `SurrogateDimId` | P1 | 部分（CompactState接続済・P2吸収） | 結合ビルド側の低 NDV な `GROUP BY` 列を `Finalize` 時に `[0, D)` の密 ID（`u8/u16/u32`）へ写像し、バッチ副経路で渡す（Wave F.2 `1ec0eba3`–`15af0035`, `c76f94bf`）。Phase 2 で `59ca58dc` の非 compact 制限（`WillTryCompactMode()`）を撤去し、`TryConsumeCompactChunk` が `batch_ids[r] -> surrogate_slot_to_gid_[id] -> compact_gids_[idx]` へ直接写像して通常の列指向/JIT `apply_aggregates` へ流す（`TryWireGroupJoinFuse` とは排他、退避・`DemoteCompactToAggTable`・`Finalize` 冒頭で解放、`[surrogate_dim_rows=N]`）。 | `LEFT`/`FULL` の NULL 補完用に専用 ID `D` を予約する。列別照合・重複・L2 予算を検査する（`CompactState`・`lamb_agg`・`lamb_group_jit` を置き換えない）。 |
| `K9` | 新規 | `MaskedAggNormalize` | P2 | 部分（ng=0接続済） | `SUM(CASE WHEN p THEN x ELSE 0 END)` / `COUNT(CASE WHEN p THEN 1 END)` / `COUNTIF(p)` / `agg(x) FILTER (WHERE p)` を遷移の `active_mask = m & is_true(p)` へ統一する（Phase 2 で `OocGroupAggSink` の非グループ化 `SUM`/`AVG`/`COUNT`/`COUNTIF` に `TryExtractConditionalAggMask` + `SelectStageRows` + `CombineConditionalAggResult` 経由で接続済み、`expression/rewrite.cpp` が畳み込む `IS [NOT] TRUE/FALSE/NULL` も対応、`[cond_agg_batches=N]`。`ng > 0`・`FILTER (WHERE p)` は残課題）。 | 全行 `p = false` でも `SUM(CASE ... ELSE 0 END)` は `0`（非 NULL）、`FILTER` は `NULL` となる差を `zero_on_false` フラグで厳密に区別する。空群、`x` の NULL、`ELSE` 側エラーを保存する。 |
| `K10` | 新規 | `MultiDistinctAggFuse` | P3 | 部分（P4完遂） | 同一キー上の複数 `DISTINCT` 集約（狭値域はビットセット/密配列）を単一走査の共有区画・タグ付き重複排除へ統合する。 | NULL 除外、非 `DISTINCT` 集約との多重度分離、OOC 退避時の区画互換を保存する。 |
| `K11` | 新規 | `PhysicalGroupJoinFuse` | P1 | 部分（P2吸収） | Cascades が決めた `Join → Reduce` で結合キー＝集約キーかつビルド側が常駐・一意（または統合可能）なとき、ビルド HT と集約状態スロットを 1 回の探索で更新する（Wave F.2 `f2b7548e`, `9b16a2bd`: `plan/` 無変更・`K8` バッチ ID 副経路再利用で実装済み。外部結合の複数 `NULL` ビルドキーと `DOUBLE` キーは fail-closed）。 | 結合順は変えない。`LEFT` の未一致行、`INNER` の未一致ビルド行除外、並列ワーカー間の状態所有（局所または区画所有）を保存する。ビルド保存型外部結合では `FilterOp` を禁止する。 |
| `E14` | 新規 | `PathSensitiveFactRefine` | P3 | 部分（実装済・カウンタ未配線） | `kMask` エッジおよび `Filter → Project/Agg` 越しに e-SSA/CVP で G2 事実を精密化する。 | 合流点では値域を `Union`、`FactStrength` を `Meet` とする。非選択レーンや `kGuarded` 事実の `kProven` 昇格を禁じる。 |
| `E15` | 新規 | `ScalarAlgebraAndIntervalMerge` | P3 | 部分（実装済・`stage_opt_in_range` 確認済・カウンタ未配線） | 定数 RHS 正規化、N-ary `AND`/`OR` 平坦化、非隣接・全 4 開閉の `kInRange` 直接書換え、`CAST` 簡約、非溢れ証明済み整数/固定小数点の再結合・括り出しを行う。 | `DOUBLE` の再結合・括り出しは除外する。中間溢れ・短絡・先行エラー・NULL・符号差を保存する。 |
| `E16` | 新規 | `MaskUnionAndLcaHoist` | P3 | 部分（W7実装済・カウンタ未配線） | 兄弟 `CASE`/`OR` 腕の重複式を支配木の LCA または `mask.or` マスクへ昇格する（PRE、1-shot；Wave 7 `expression/stage_opt.cpp`: `HoistAcrossSiblingMasks` 実装済。`lamb_scalar.hpp` に `mask.or` 未導入のため失敗可能式の昇格は共通祖先完全被覆時に限定）。 | `Strict` で失敗し得る式の評価域を広げない。縮小反復（#9）には混ぜない。 |
| `E17` | 新規 | `TemporalNativeLower` | P2 | 部分（P3実装済・カウンタ未配線） | `ts128`（`TIMESTAMP`/`DATETIME`）・`TIME`・`INTERVAL` を第一級降格し、`i32` `mulhi` の `civil_from_days` と 9 桁 ns 非負正規化を行う。 | 非 UTC タイムゾーン・暦境界外は `call.tile` へ委譲する。`DATE` 下限 `-719,162` と 9 桁 ns / 24 B `IntervalValue` 契約を維持する。 |
| `E18` | 新規 | `StringSliceSimdLower` | P2 | 部分（P3実装済・カウンタ未配線） | 来歴分離 `slice16` 上で、`len ≤ 12` は 2×`u64` SIMD、`len > 12` は先頭 8 B SIMD＋疎 `bcmp`、`ascii_only` 下の `und:ci` を SIMD 化する。 | `slice_zero_padded` 保証が前提。非 ASCII 検出時は `Deopt` で厳密 UTF-8/照合経路へ戻す。`ptrtoint` 禁止。 |
| `E19` | 新規 | `WideIntSimdLower` | P3 | 部分（P0一部・P1完遂） | `smul.with.overflow.vWi64`（`i32×i32→i64` または上位 33 bit OR ガード）と、`sdiv`/`srem` の `Pow2` / `kDivMagicI32` / `vpmuludq` 64-bit `mulhi` へ降格する（Phase 0 `2784c91c`/`1bf50049` で `<W x i64>` 符号付き `mulhi64`［`EmitSignedMulHi64Vec`］と検査付きベクトル乗算の溢れ降格を先行導入。`kDivMagicI32`・上位 33 bit ガード等は Phase 1 で完遂）。 | ゼロ除算・`INT64_MIN / -1`・無効レーン上の溢れ・負数丸めを保存し、AVX2/NEON で同値を保つ。 |
| `E20` | 新規 | `FpDomainStayAndCheckCoalesce` | P3 | 部分（実装済・カウンタ未配線） | `double`/`<W x double>` を `i64` 往復せず保持し、`fdiv` 前の不要 `select` を除去、連続 `fadd`/`fsub`/`fmul` の非有限検査を根の `is_nonfinite`（`vfpclasspd` 等）へ集約して失敗時のみ再生する。 | **`fdiv` 境界では必須検査**（`0/0`・`x/0`・`inf/inf` 隠蔽防止）。`fast`/`reassoc`/`contract`/`nsz` 厳禁。 |
| `K12` | 新規 | `ColocatedBucketLayout` | P3 | 部分（P2接続済） | 16/32/64 B AoS スロット（`FlatAoS16` / 16-bit salt / SwissTable）で `head + key (+ 小 state)` を共配置し、探索を 1 キャッシュミス化する。 | 整列・`QueryMemoryGrant` 課金・可変長キーの溢れ/退避・`K1b` 同値性を保存する。 |
| `K13` | 新規 | `MultiAggAndTieredExactF64` | P3 | 部分（P2接続済） | 任意 `N` 混在 SIMD 集約（`ctpop` `COUNT`）、`±0.0` インライン、適応 `w0`（2/3-limb）、窓外レーンのみ `miss_buf`、低 NDV インライン 3-limb、高 NDV `TwoSum`+`miss_buf` を構成する。 | `ExactF64Sum` ビット厳密（`±0.0`・`NaN`・`±Inf`・非正規数・相殺）と `Int128` 整数和を維持する。fast-math 厳禁。 |
| `K14` | 新規 | `UnifiedSimdHashSpec` | P3 | 部分（P2接続済） | 単一 `HashSpec`（互いに素な bucket/radix/salt ビット）、SIMD `<W x i64>`、`wyhash`/`rapidhash`（1 B `Fnv1a64` 廃止済、`74d9131b`）、SIMD Split-Block Bloom、OOC ハッシュ保持へ統一する。 | AVX2/AVX-512/NEON/スカラーで**同一ハッシュ値**を返す。`±0.0`・`NaN`・NULL・照合正規化を統一する。 |
| `K15` | 新規 | `CompiledSortAndTopNKernel` | P3 | 部分（カウンタ未配線・P4 JIT契約/カーネル実装済） | JIT `key.norm`（列/行・`out_diff_mask` 付）＋タイブレーク比較器（`CompareSortRows`）、インライン `topn.fence`（`FilterTopNFenceColumns`）および `Tier C0` 同値参照を `CompileSortStage` として生成する（`4P-5` で `ExternalSorter`/`OocSortSink` へ接続）。 | `ASC`/`DESC`・`NULLS FIRST/LAST`・`nullable` タグ省略・照合（v1 `kNone`）・`WITH TIES`・切詰め接頭辞および組込 NUL の完全比較・OOC 外部マージ互換を保存する。 |
| `E21` | 新規（12-28） | `DoubleRangeAndZoneMapLattice` | P3 | 部分（Scale-Up P2実装・P3で `double_range_proven` 転送配線・P4 実 SQL `e21_fub` で `E21=6` 確認済） | スキャン ZoneMap と `NOT NULL` を `StageOpt`/`LambSSA` へ供給し、`DoubleRange`（有限性・`may_be_nan`）・`KnownBits`・`IntRange` 格子を `LambSSA` および `StageOpt` に配線、`high_program` ベース走査 `NOT NULL` 伝播・実行時 `FrameGuardSpec` `not_null` ガード（不要な `no_null` ラッチ回避）・スカラー `EmitBinaryDouble` の証明済み有限オペランド `IsFinite` 除去を実装済。Scale-Up Phase 3（`47b1fd8c8`）で `RecordDoubleRangeProvenStats` が `jit_scalar.cpp` でのコンパイル時非自明 `double_range.IsFiniteNoNan()` 除去件数を `JitLambSsaStats::double_range_proven` へ転送（`kTierD` はスキップ、TLS は無条件ドレイン）。なお TPC-H `Q01/Q03/Q06/Q10` では `stage_opt` が `IsFinite` 到達前に `unchecked_guarded=4` を発火するため `E21=0` のままであり、`unchecked_guarded` への別名化は行わず、Phase 4 で実 SQL `e21_fub`（`CAST(a AS DOUBLE) / b > 0.5`）の `E21=6` および `aggregate_strict_fu` 6/6 稼働を確認済。 | `kGuarded` → `kProven` 昇格と `Estimate` 使用を禁止する。`NaN`/`±Inf`/`±0.0`/丸めを保守的に扱い、`fast`/`reassoc`/`contract`/`nsz` を付与しない。 |
| `E22` | 新規（12-28） | `StructuredLoopUnswitchAndDeadRegion` | P3 | 部分（Scale-Up P1実装済・`jit_stats` 出力済） | `LambSSA` 上で定数比較畳み込み、デッド `kIf` 平坦化、空 `kLoop` 除去、ループ不変条件の `kLoop` 外側への構造化アンスイッチ、`C13` 定数除数特化（`MOD` 等）、および `ReplaceAllUses` の `O(1)` use-list RAUW 化を実施する（`expression/lamb_ssa.cpp` の `RunUnswitchAndDeadRegionPass`/`SsaSubstTable` として実装済、`jit_stats` の `lamb_ssa.{loop_unswitch,dead_regions_removed}` に出力）。 | ガード外出しで空入力時の先行エラーや副作用を発火させない（`S8`/`G4` 遵守）。不変条件の展開は予算付き 1-shot とし縮小反復に混ぜない。 |
| `K16` | 新規（12-28） | `SparseTouchedSoaCommit` | P3 | 部分（Scale-Up P2実装済・`G > 16` SoA で `sparse_touched_soa` 実発火確認済） | Mid-NDV Dense SoA タイル集約（`num_groups > 16`）で毎タイル全 `num_groups` ゼロ初期化・全コミットを廃止し、`touched_meta` の `touched_bm[]`/`touched_list[]` による `O(min(N_tile, G))` の疎初期化・疎コミット（`SparseTouchedSoaCommit`）と `jit_stats` の `sparse_touched_soa` 集計を `expression/jit_agg.cpp`/`jit_core.cpp` に実装済（`kTierD` では無効）。 | `touched` 記録の重複・漏れを排除し、未公開タイルのエラー・中断ロールバック時に全変更済みスロットのみを破棄・再初期化する。 |
| `K17` | 新規（12-28） | `MonomorphicProbeKernelSpecialize` | P3 | 部分（Scale-Up P1実装済・`jit_stats` 出力済） | `JitHtProbeStage`（`kTupleComposite`/`kStarStepDirect` 等）の動的 `num_keys` ループと不変フラグ（`code_bytes`, `has_remap`, `active_in`, `row_map`, `key_nulls`, `invert_anti`, `out_build`）をスキーマ/nullability から特殊化コンパイルし、ループ内分岐とキー二重計算を除去する（`expression/jit_probe.cpp` の `StarStepDirectSpecCache`/`BuildHtProbeStarStepDirectSpecSsa` および `CompositeSpecCache`/`BuildHtProbeCompositeSpecSsa` として実装済；`RecordMonomorphicProbeSpecStats` が Tier D を除き `jit_stats` の `lamb_ssa.monomorphic_probe_spec` に記録し、`check_jit_ir_gate.py` が `_s[0-9a-f]+` を照合）。 | 版数上限を `M8` で管理し、特殊化条件に当てはまらない入力には一般版/`Tier C0` を保持する。`K1b` の同値性と 3VL を保存する。 |
| `E23` | 新規（12-29） | `MultiWayDiscriminantDispatch` | P2 | 未着手 | 同一判別列への `k >= 2` 個の排他比較・範囲・`IN` 腕を単一の `branch_id` 生成へ因数分解する。辞書列は `Dict` スコープの `slot_lut[dict_size]`、平面列は小完全ハッシュ・SIMD 8 B 接頭辞・二分木の単一パスを用いる。 | 排他性・未選択腕の無例外・NULL・照合（`und:ci`）を検証し、`E23` 単体で疎列マテリアル化を行わない。 |
| `K18` | 新規（12-29） | `ColocatedSaltedBlockTable` | P3 | 未着手 | 複合/文字列 HashJoin と高 NDV GroupAgg（`G > 256`）の 5 段ポインタ追跡を、64-bit タグ付ディレクトリ `(salt16 << 48) | record_offset`＋64 B 整列同居レコードスラブ（最大 1–2 cache line）へ統一する（`K12` 完遂）。低 NDV（`G <= 256`）は SoA を維持する。 | 全スラブ確保を `QueryMemoryGrant` に課金し、超過時は未処理分を失わず OOC 区画へ退避する。`K1b` の `±0.0`/`NaN`/照合同値性と 12 B 超文字列外部参照を保存する。 |
| `K19` | 新規（12-29） | `BlockWindowSimdExactF64` | P3 | 未着手 | ビット厳密 `ExactF64Sum` を維持しつつ行毎 TwoSum 分岐嵐を廃止し、インライン 3-limb 固定小数点窓（`K5b` モデル、`count == 1024` まで無溢れ）＋`S11`/`E21` 有限ガード＋非離脱 `cold preserve_most` ヘルパ／OOW キューへ置換する。 | `kSeen`/`kNonNegativeZero` を分離保持し、`-0.0`/`NaN`/`±Inf`/非正規数/桁落ち相殺で AST とビット単位一致する。`fast`/`reassoc`/`contract` 禁止。 |
| `K20` | 新規（12-29） | `GroupedConditionalAggDispatch` | P2 | 未着手 | `K9` を任意の `ng >= 0`（グループ化集約）へ一般化し、`E23` の `branch_id` または条件述語マスクで `group_state[gid].agg[branch_id]` を疎列マテリアル化なしに直接更新する。 | `ELSE 0` と `FILTER (WHERE p)` の空群差異を `zero_on_false` フラグで厳密区別し、NULL・`ELSE` 側エラー・`Strict` エラー順を保存する。 |

### 4.4 軸 4 — Control, Mask & Speculation（順序・分岐/マスク・エラー確定・12 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `E3` | 維持 | `DataflowErrorAlgebra` | P3 | 部分（P1完遂） | `(val, null, err)` をデータフロー伝播し、`SAFE_*`/`IFERROR`/`ISERROR`/`NULLIFERROR` をマスク演算化する。`PermissiveConj` では他項が正常に `FALSE`/`NULL` のレーンの `err` を消去する。 | `fatal` チャネル（OOM・過大・破損・取消）を捕捉しない。`Strict` では元の行・式順の最初のエラーを保存し、状態更新より先に確定する。 |
| `S1` | 維持 | `ColumnAwarePredOrder` | P3 | 部分（Tier C0接続済） | `C3`・`E11` 後の `(評価費 + 未復号列の追加復号費)` を、AND は `P(停止=FALSE)`、OR は `P(停止=TRUE)` で割った昇順に並べる。 | G4 で相互交換可能な区間のみ。NULL と相関を考慮し、停止確率ゼロは末尾に置く。 |
| `S2` | 維持 | `PredicateClustering` | P3 | 部分（Tier C0接続済） | 安価な純粋述語を SIMD クラスタにまとめ、太い列の読出し・`decode`・`ht.probe`・`call_builtin` の直前に空マスク検査（`Word64`/`Tile`）を置く。 | G4 の投機可能性と G5 の読出し安全範囲を確認する。 |
| `S3` | 維持 | `SelectionReprSelect` | P3 | 部分（Tier C0接続済） | 各境界で `Empty` / `All` / `Range` / `Bitmask(u64[])` / `RowList(u16/u32[])` / `RunWeighted` を選択率と後段特性から選ぶ。 | タイル内 `u16` 添字は `tile ≤ 65536` のみ。行順・重複度・末尾ビットを保存し、NULL と行選択を混同しない。 |
| `S4` | 維持 | `HybridIfConversion` | P3 | 部分（Tier C0接続済） | 軽い純粋腕は `select`、重い腕はマスク検査分岐、疎なら `RowList` 抽出、相関副問合せ・揮発呼出しは `active_mask` 領域呼出しに分割する。 | `select` の両腕は罠無害化済み（`sdiv`/`srem` 除数、シフト幅、`fptosi` 範囲）かつ無副作用であること。相関・揮発呼出しの回数と順序を保存する。 |
| `S5` | 維持 | `SpeculativeLoadSelect` | P3 | 部分（Tier C0接続済） | 密度とキャッシュライン当たり要素数から「一括連続ロード＋マスク」と「`gather`/選択ロード」を選ぶ。 | 非選択位置も初期化済み・範囲内の `Flat` に限る。末尾の越境を後続 `select` で隠さない。 |
| `S6` | 新規 | `ErrorBarrierSink` | P3 | 部分（P0修正・カウンタ未配線） | 毎行の `CBr(failed)` を廃止し、純粋・再実行可能な区間で `active & lane_err` を `err_acc` へ OR 集約して `ErrorBarrier` をループ外（タイル末／不可逆更新直前）へ移し、単一出口ループにする。 | 失敗時は未公開出力を破棄し、当該タイルを厳密順で再生して最初のエラーを確定する。不可逆更新・外部副作用・`fatal` エラーを越えない。 |
| `S7` | 新規 | `FourBandWord64Dispatch` | P3 | 部分（実装済・カウンタ未配線） | `Word64` の `popcnt` で 4 帯域（`0` スキップ / `1..τ` `cttz` / `τ+1..63` マスク付き SIMD+`M9` / `64` 無マスク SIMD）へ振り分ける。 | 末尾語の無効ビットを先にマスクする。全帯域で同一の値・NULL・出力順・最初のエラーを返す。 |
| `S8` | 新規 | `PrologueErrorAndGuardHoist` | P3 | 部分（実装済・カウンタ未配線） | `Query` スコープの `err_tag` と `Tile` ガードをループ入口（プロローグ）へ外出しする（`S6` より前に実行）。 | 空入力・全行短絡・未選択腕での先行エラー発火を禁止し、実際に要求する有効行が 1 行以上ある場合のみ観測する。 |
| `S9` | 新規 | `TwoLevelShortCircuit` | P3 | 部分（W7実装済・`s9_short_circuit`） | 重い RHS に対し、外側 `Word64` 粗粒度スキップ（`rhs_mask_word != 0`）＋内側 `Vec<W>` マスク評価（極疎時は `cttz`）の 2 段短絡を行う（Wave 7 `pipeline_ops.cpp`: `FilterOp` の `s9_lhs_stage` 2 段短絡＋`ProjectOp::ProcessTile` の `HasCallGuard`、`Pipeline:` に `s9_short_circuit` 出力）。 | 無効レーンでの罠・例外・外部呼出を禁止し、3VL（`AND` は `TRUE/NULL`、`OR` は `FALSE/NULL`）の要求マスクを保存する。 |
| `S10` | 新規 | `AdaptivePredClusterOrder` | P3/L0 | 部分（W7実装済・`s10_adaptive`） | 定期的な `popcnt` 観測により、述語/RF クラスタ順と `Bitmask ↔ RowList` を再コンパイルなしで切り替える（L0 適応；Wave 7 `pipeline_ops.cpp`: ワーカー局所 `AdaptiveClusterState`、`MaybeReorderAdaptiveClusters`/`UpdateAdaptiveMaskRepr`/`TryApplyFlatInt64Bitmask` 実装済、`Pipeline:` に `s10_adaptive` 出力）。 | G4 で相互交換可能・無例外（`Total`）と証明されたクラスタ間のみ対象とする。共有カタログやキャッシュ済み IR へ書き戻さない。 |
| `S11` | 新規（12-29） | `LambSsaSemanticFactBridge` | P3 | 部分（Scale-Up v2 Wave S1 実装済: `SsaFactTable` と lattice/unswitch シード［25d5693c7］、`jit_encoded` での `StageOptResult` 橋渡し［f35ce39b9］；lowering 側 `StageInputGuards` 接続は S2/S3 残課題） | `G1–G5`（`NullState`/`IntRange`/`DoubleRange`/`SliceLenClass`/`UniqueFlag`/`FactStrength`）を保持する第一級 `SsaFactTable` を `LambSsaProgram` に導入し、`PipelineLowering` → `StageOpt` → 全 `LambSSA` ビルダーへ橋渡しする。 | `kGuarded` 事実は入口 `O(1)` ガード成功枝のみで使用し、`kGuarded -> kProven` 昇格と `Estimate` 使用を禁止する。合流点の `FactStrength` は `Meet`。 |

### 4.5 軸 5 — Loop Structure & Schedule（融合・分割・反復階層・MLP・25 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `R5` | 維持 | `PhysicalPropsExploit` | P1 | 実SQL発火済 | 順序・一意性・区画を伝播し、隣接 `DISTINCT`・増分ソート・`StreamAgg`・再区画省略を選ぶ。 | キー接頭辞、方向、NULL 順、照合、同順位、単射性、区画数・`HashSpec`・所有範囲を照合する。局所順序を全体順序へ昇格しない。 |
| `L1` | 維持 | `VerticalFusion` | P4 | 部分（P2完遂・Scale-Up P2で非グループ化アフィン/条件付 `Filter→Reduce` 融合済） | `DomainKind` に従い、同一パイプライン内の `Source → RF → Filter → Map → Probe(Subset) → Sink.Consume` を極大融合する（`Filter → Project` は `TryRunFusedStage` で融合済；Scale-Up Phase 2 で非グループ化アフィン/条件付 `Filter → Reduce` を `TryConsumeFilteredTile` へ融合済。`ng > 0` `CompileFusedGroupedAggStage` のインラインフィルタは今後の課題）。 | 状態公開・待機・ドメイン変更・再開位置・`ErrorBarrier` を消さない。 |
| `L2` | 維持 | `HorizontalFanoutFusion` | P4 | 部分（`WireMultiConsumerFanout` 本番配線済；`PlanMultiConsumerFanout` は `Explain` 診断専用） | 同一ドメインの複数出力・複数集約引数・複数消費者を `L1` と共通の融合 DAG に統合する（唯一の正規実行器として `PipelineRunner::WireMultiConsumerFanout`［`pipeline_ir.cpp`］が既に配線済み: Pass 1 で `OocSharedCteSink` を `FanoutPipelineSink` へ迂回、Pass 2 で `OocSharedCteState`/`DeferredPipelineSource`/`PipelineSource*` 共有ステージを協調実行、Pass 3 でベース `Table*` 走査を `ParallelTableScanSource` `SharedFanoutScan` へ統合し、`multi_consumer_fanout_{groups,branches}` カウンタを記録。`stage_opt.cpp` の `PlanMultiConsumerFanout` は `HighProgram::Explain` 診断専用であり、アドバイザリ side-table として `pipeline_lowering.cpp` へは意図的に接続しない［`check_wiring.py --phase 5`］）。 | 読者ごとのマスク、順序、背圧、効果の独立性を確認する。 |
| `L3` | 維持 | `RofFissionAndTwoPhase` | P4 | 部分（Scale-Up P1で `L25` へ統合・P2で `kFlatPairs` 有効化・P3 R2で `kTupleU128` は 3 相 L1 マイクロバッファ化済；他 6 `jit_probe` カーネルは `enable_micro_buffer=false` 維持） | 極大融合 DAG を下記の 6 定量カット条件で **1-shot** に `KernelRegion` へ分割し、失敗し得る前段と不可逆更新を `ErrorBarrier` で 2 相分離する（`RunMicroBufferPass` は `L25` `RunAutoAmacAndMicroBufferPass` に統合され `jit_window_sort.cpp`/`jit_encoded.cpp` および `kFlatPairs`［`opt.enable_micro_buffer=(k==kFlatPairs)`］で有効化済；`kTupleU128` は Phase 3 R2 `50b658d86` で `HtTupleU128Desc::amac_scratch`［4096 B・64 B 整列・`0 alloca`］を再利用する明示 3 相 256 行 L1 マイクロバッファへ切替済；`kTupleMultiInt64`/`kTupleComposite`/`kStarStepDirect`/`kFlatHeads`/`kFlatFirstHit`/`kSwiss16` は手書き `mbuf`/prefetch 二重化回避のため `enable_micro_buffer=false` を維持）。 | 融合と分割を往復させない。更新自身が失敗し得る場合は未公開状態または順次処理を使う。 |
| `L4` | 維持 | `BudgetedLoopVersioning` | P4 | 部分（P1分離） | `dense_sel`/`all_nonnull`/`unit_weight`/`unchecked`/`aligned` をループ外へ unswitch し、直積 `2^k` を避けた「2+1 版」（最頻ホット／準ホット／一般版）に抑える。 | 全ガードをループ外で実測検査する。版数・生成時間・コード容量に予算を設け、ガード失敗側の一般版を必ず保持する。 |
| `L5a` | 分割 | `CacheAwareTileSizing` | P4 | 部分（W7実装済・`l5a_tile_rows`） | 同時生存列・マスク・状態・スクラッチとコア当たり L1/L2・共有 LLC・並列度・grant から `Tile` 長を解析式で決定する（Wave 7: `stage_opt.cpp` の `EstimateFrameRowBytes`/`ComputeCacheAwareTileRows` と `jit.cpp` の `EmitTiledLoopRegion` で複数パス領域をタイル化し、`pipeline_ir.cpp` `StageFrame::Open` で `EstimateSchemaRowBytes`/`PlannedTileRows` と合成して `Pipeline:` に `l5a_tile_rows` 出力。単一融合パスは対象外）。 | 64 の倍数（`Word64` 整列）。`K5b` の上限（1,024 行）等の累積器制約を含める。 |
| `L5b` | 分割 | `BoundaryPeelAndStripMine` | P4 | 部分（P1/P3完遂） | `BitUnpack`・非整列配列・SIMD 端数を先頭・整列安全本体・末尾に 3 分割し、`BitUnpack` をワード単位で展開する。 | 本体で範囲内ロードを保証し、語境界をまたぐ場合も末尾の実バイト長を厳守する。 |
| `L6` | 維持 | `AccInterleaveAndReplicate` | P4 | 部分（P2完遂・Scale-Up P2で `ReduceStage` 多鎖 `K5b` ILP・grouped SoA OOW フラッシュ接続済） | 依存鎖（`SUM`/`MIN`/`MAX`/ハッシュ/低 NDV `DenseArray`）を `K` 本の独立累積器・小状態複製に展開し、ループ外で 1 回併合する（Scale-Up Phase 1 の `M13` でループ役割タグ別 interleave/unroll を付与し、Phase 2 で非グループ化 `ReduceStage` 多鎖 `ExactF64WinStep` ILP［厳密ペアワイズ limb マージ＋`.t` 末尾］および grouped SoA/単一群の `FlushSoaOowLanes` / `ga.k5b.chunk` を接続済）。 | 結合・交換律（G6）が必須。`DOUBLE` は `K5b` の整数 limb のみに適用し、生 `fadd` の再結合は禁止する。同一群衝突・空群・重み・メモリ増課金を扱う。 |
| `L7` | 維持 | `GroupPrefetchAndAmac` | P4 | 部分（Scale-Up P1で `L25` へ統合・P2で `kFlatPairs` 移行済・P3 R2で `kTupleU128` は 3 相 256 行 L1 マイクロバッファへ切替済；他 6 `jit_probe` カーネルは未移行） | 状態サイズに応じ、`≤ L2` は先読みなし、`L2..LLC` は Group Prefetch、`> LLC` かつ多段追跡・高衝突は AMAC（リング状態機械）を選ぶ（`kLoopStateMachine`/`LowerCountedLoopToAmacRing`/`LowerWhileChainToAmacRing` を `L25` `RunAutoAmacAndMicroBufferPass` へ統合し、`kFlatPairs`［Phase 2］は宣言的 `L25` `kLoopWhile` AMAC＋`L26` 実行時分岐＋`L8a` スクラッチへ移行済；`kTupleU128` は Phase 3 R2 `50b658d86` で 3 相 256 行 L1 マイクロバッファへ切替済［`LowerWhileChainToAmacRing` は 1 段支配鎖で約 22 ns/行のリング負担と 8.55% `%rsp` を生み 384 MiB 純 DRAM までの 6 スケールで `1.28–1.76x` 劣化したため；`u128-2=2.37%`、`Q09` `u128-5=1.69%`、`0 alloca`、`Q09` ABBA `1T 0.955x`/`8T 0.945x`/`32T 0.995x`、`O1_32t Q09 0.952x`］；`kTupleMultiInt64`/`kTupleComposite`/`kStarStepDirect`/`kFlatHeads`/`kFlatFirstHit`/`kSwiss16` は未移行）。 | NULL と `rf.apply` 棄却後の生存行のみ対象にする。有効参照・寿命・出現順・重複・未完スロットの継続保存を保証する。 |
| `L9` | 新規 | `RegisterStatePromote` | P4 | 部分（P2完遂・Scale-Up P2で Tiny-NDV レーン複製 SoA バンク実装済） | `K2(Single, ng=0)`・`StreamAgg` の現在群・極小定数群の状態をループ内 SSA `phi` レジスタへ昇格する（入口 1 ロード・出口 1 ストア；Scale-Up Phase 2 で Tiny-NDV `1 <= G <= 16` 向けにレーン私有複製 SoA バンク［`soa_lanes <= 2`］と水平パッキングを実装済）。 | エラー・中断時は出口ストアを抑止し、未公開のまま安全に再生可能とする。 |
| `L10` | 新規 | `Word64MaskSkip` | P4 | 部分（P1完遂） | 64 行単位で `active_word = vis & sel & ~null` を `u64` で保持し、全 0 スキップ／全 1 密パス／疎 `cttz`+`blsr` 列挙を切り替える。 | 末尾語は `(1ULL << rem) - 1` でマスクする。`cttz` の 0 入力をガードする。 |
| `L11` | 新規 | `HitMissSplit` | P4 | 部分（P2接続済・`miss_rows` バッチ蓄積と `FlushSoaOowLanes` 非離脱確認済） | `agg.upsert`・`ht.insert`・`ExactF64Sum` 昇格で既存キーヒット（＋窓内更新）のみ融合ループ内で完結させ、新規・満杯・昇格・長大衝突は `miss_buf` へ退避し C++ Proxy で一括処理する（Scale-Up Phase 2 で `miss_rows` バッチ処理を確認し、grouped SoA/単一群の `K5b` 窓外レーンを `FlushSoaOowLanes` / `ga.k5b.chunk` による非離脱フラッシュ＋全昇格後 `kSoaInl -> kSoa` 再開へ拡張済）。 | グループ初出順・エラー順が観測される場合は `miss` 位置までの確定接頭辞を管理し、二重更新しない。 |
| `L12` | 新規 | `PartitionWiseStageChain` | P1 | 部分（W4 lowering 接続・Scale-Up P3で多段 `HashJoin` チェーン拡張済・`L12_explain=4`） | 同一 `HashSpec` で区画化された連続ブロッキング段を区画 `p` ごとに L2/LLC 常駐のまま連続実行し、`p` を解放してから `p+1` へ進む。Scale-Up Phase 3（`4f5006618`, `6b9734787`, `12c9ff59c`, `ae9a99a73`）で `BindPartitionChains`/`VerifyLamb` が `inputs[0]`（プローブ側・独立ビルド・安全結合モード）の `stage_index > 0` `HighOp::kJoin` を許可、`OocWindowSink::DescribePartitionChainParticipant` を追加し、`JoinPartitionChainSource`/`AutoWirePartitionChains` を多段 `HashJoin -> ... -> HashJoin -> GroupAgg/Distinct/Window` へ拡張済（チェーン内 RF 公開の省略は `SpillRequested() || AlwaysSpillEnabled()` 時に限定して常駐走査 RF 押込みを保護し、ルート streaming probe は `p_bytes = 0` とする）。 | 全入力の区画封印（`kReady`）、偏り区画の分割・退避、全体出力順の非要求を確認する。 |
| `L15` | 新規 | `FirstHitExpandSplit` | P4 | 部分（W3 `JitHtProbeStage` 実装済・カウンタ未配線） | 非一意 `1:N` 結合の 1 件目ヒットを `Subset` として同一ループに融合し、2 件目以降を `overflow_buf` へ退避して継続処理する。 | `OrderDemand == None` かつ観測可能なエラー順を保存できる場合のみ。`overflow_buf` は `QueryMemoryGrant` 課金し、二重出力・欠落を起こさない。 |
| `L16` | 新規 | `FinalizeToConsumerFusion` | P4 | 部分（W7実装済・Scale-Up P2で非グループ化 `Filter→Reduce` 融合済；`Sort`/`Window` 出口・`ng > 0` は残課題） | `GroupAgg`/`Sort`/`Window` 出口の `state_finalize → HAVING → Project → TopN/Output` を 1 ループへ融合する（Wave 7: `OocGroupAggSink`/`OocDistinctSink` の `SetDirectTopNConsumer` と `OocSortSink::AcceptDirectFinalizedTopN` を `pipeline_lowering.cpp` で接続、`EXPLAIN` に `[l16_fused_topn_groups=N]` / `[l16_direct_groups=N]` 出力；Scale-Up Phase 2 で非グループ化アフィン/条件付 `Filter → Reduce` を `TryConsumeFilteredTile` へ融合済。`ng > 0` `CompileFusedGroupedAggStage` インラインフィルタおよび `Sort`/`Window` 出口融合は残課題）。 | 最終化の溢れ検査・`AVG` の 1 回丸め・空群・`HAVING` と後続射影のエラー順を保存する。 |
| `L17` | 新規 | `OuterTailPeelAndDeferredReduce` | P4 | 部分（P0最小・P1完遂） | `< 64` 行の端数を `Word64` 外ループの外へ 1 回だけピールし、ベクトル累積器（`K5a/b`、`MIN/MAX`、`err_acc`）をタイル末まで保持して水平縮約を 1 回にする。 | タイル長上限（`K5b` は `≤ 1,024`）と `err_acc` による未公開ロールバックを厳守する。 |
| `L18` | 新規 | `VersionOutlineAndLazyEmit` | P4 | 部分（W4 レイアウト別遅延 `JitHtProbeStage` 接続済・カウンタ未配線） | モードフラグを unswitch し、`hot`/`warm`/`gen`/`ng==0`/`unit_weight` を別 LLVM 関数（別コンパイル単位）へ分離する。`warm`/`gen` は初回ヒットまで遅延生成し、`replay` は `Tier C0` へ委譲する（Q12a=A）。Wave 4 で `JitHtProbeStage` を 12 レイアウト別の単一関数遅延 Tier A モジュール（`max_fns/mod=1`、`compile_ms p50=5.96ms`）へ分離済み。 | `L4`/`L11`/`L17` より後に実行する。`RegAllocGreedy` の生存区間を隔離し、ガード失敗時の一般版/`Tier C0` 到達を保証する。 |
| `L19` | 新規 | `RegPressureScheduleAndSlice` | P4 | 部分（W2 `PlanStageRegions` 垂直スライス実装済・カウンタ未配線） | ベースポインタ・定数・PHI 込みの SSA 生存幅を算出し、Sethi-Ullman / Goodman-Hsu スケジューリングと幅広 `Project`/`GroupAgg` の垂直スライスを行う（`L3` より前）。 | G4 の評価順・エラー順・`ErrorBarrier` を越えない。 |
| `L20` | 新規 | `MorselOuterLoopAndTileRefill` | P4 | 部分（W4 実装済・`stage4=refill` 確認済・カウンタ未配線） | コンパイル済み `for (tile in morsel)` 外ループで束縛・timeout・grant 検査を償却し、疎フィルタ後タイルを満幅再充填する（Wave 4 で 64 タイル・モーセル外ループと `TileRefillBuffer` を接続済み）。 | 協調的タイムアウト・取消・`OnSpillRequested`・非同期 Tier-up 差替の安全点をタイル/モーセル境界で維持する。 |
| `L21` | 新規 | `WidthMatchedSimdAndBitUnpack` | P4 | 部分（P3 FastLanes v5実装済・カウンタ未配線） | `W = VecBits / elem_bits` の狭幅 SIMD、`Const`/`Rle` サブラン即脱出、FastLanes 1024 値 LE SIMD `ForBp` 展開、`2^b` 番兵パディング辞書 LUT を使う。 | 範囲外辞書コードは `kCorrupt` で fail-closed とする。AVX2/NEON 対称性と LN-17 の読取長境界を維持する。 |
| `L25` | 新規（12-28） | `AutoAmacAndMicroBuffer` | P4 | 部分（Scale-Up P1実装・P2/P4で `kFlatPairs` 512 MiB/256 行ゲート・P3で `jit_agg` `alloca=0` 済・P3 R2で `kTupleU128` は 3 相 L1 マイクロバッファへ切替済；他 6 `jit_probe` カーネルは未移行） | 任意の自然ループ（`kLoopTile`/`kLoopVec`/`kLoopWhile`）に対するエミッタ非依存の汎用自動ループ変換パスとして、`L3`（N 段 L1 Micro-Buffer 分割）と `L7`（K 段 AMAC リング状態機械合成・段境界 `kPrefetch`・衝突チェーン再投入）を統合駆動する（[74 §6.9](74-lambir.md)；`expression/lamb_ssa.cpp` の `RunAutoAmacAndMicroBufferPass` が `RunMicroBufferPass`/`LowerCountedLoopToAmacRing`/`LowerWhileChainToAmacRing` を駆動し、`P1-5` の `AttachLoopMetadata` が手動 `BeginAmac` ではなく L25 降格ループのみへ永続メタデータ `!"tinylamb.l25.amac"` / `!"tinylamb.l25.mbuf"` を発行、`jit_stats` の `lamb_ssa.{amac_loops_lowered,micro_buffers_inserted}` に出力。`kFlatPairs`［Phase 2、`aggregate_strict_fu` で `L25=3`・`ir_l25_marker_modules=2`（`pairs-1`, `pairs-3`）］は Scale-Up Phase 4 `8714a3410` で `tile_len >= 256` かつ `kFlatPairsAmacMinBytes = 512 MiB` にゲートし（Phase 2 `Q03` O1 退行 `1.067x -> 0.9957x` 解消）、`GroupAggDesc::amac_scratch` で `JitTest.*GroupAgg*` も `alloca 140 -> 0` を達成済。`kTupleU128` は Phase 3 R2 `50b658d86` で `L25` AMAC リングから `HtTupleU128Desc::amac_scratch` 再利用の 3 相 256 行 L1 マイクロバッファへ切替済［`LowerWhileChainToAmacRing` が 1 段支配鎖で約 22 ns/行のリング負担と 8.55% `%rsp` を生み 384 MiB 純 DRAM までの全 6 スケールで `1.28–1.76x` 劣化したため；`u128-2=2.37%`、`Q09` `u128-5=1.69%`、`0 alloca`］；`kTupleMultiInt64`/`kTupleComposite`/`kStarStepDirect`/`kFlatHeads`/`kFlatFirstHit`/`kSwiss16` は `enable_micro_buffer=false` のまま未移行）。 | 5 つの安全性前提（メモリ依存鎖・副作用境界・同一グループ RMW 衝突分離・`S6`/`S8` 行順エラー決定性・`preserve_order`）をすべて静的に証明できた場合のみ変換（未証明時は元ループ保持）。`L8a` スクラッチ／`G5` 契約と整合させ、4-way パリティ（[78 §5.2](78-verification.md)）を通す。 |
| `L26` | 新規（12-28） | `AdaptiveWorkingSetRegimeDispatch` | P4 | 部分（Scale-Up P1 R2で `group_agg`・P2/P4で `kFlatPairs` 512 MiB ゲート＆`l26_serial` 先読み維持済；`kTupleU128` は P3 R2で解除、他 6 `jit_probe` カーネルは未移行） | バッチ/シンク入口で `ht_bytes` 対 `L3_per_core` および `num_groups` 対 L1/L2 閾値により密直列版（L3 収容）と `L25` AMAC/Radix 版（L3 超過）を動的切替する（`expression/lamb_ssa.{hpp,cpp}` の `ResolveWorkingSetRegime`/`WrapLoopWithRuntimeRegimeDispatch` として実装済、`kAuto` かつ `working_set_bytes == 0` は `kFitsL3Serial` へ fail-closed；`group_agg` および `kFlatPairs` に配線済。Scale-Up Phase 4 `8714a3410` で `kFlatPairs` の実測クロスオーバー閾値を `kFlatPairsAmacMinBytes = 512 MiB`・`tile_len >= 256` とし、`l26_serial` 側の先読みを維持［`l26_amac` クローンからは `L25` が自動除去］、`Q03` O1 退行を解消済。`kTupleU128` は Phase 3 R2 `50b658d86` で 3 相 256 行 L1 マイクロバッファへ切替えたため `L26` 配線解除、`kTupleMultiInt64`/`kTupleComposite`/`kStarStepDirect`/`kFlatHeads`/`kFlatFirstHit`/`kSwiss16` は未移行）。 | Lane R0（SF=1 常駐）の無劣化を構造保証する。閾値は実行時実サイズ・`Estimate` に留め、意味論・結果の差異を許さない。 |
| `L27` | 新規（12-29） | `WholePipelineStageFusion` | P4 | 未着手 | `Subset`/`Weighted` 全段（`Source -> Filter -> Map -> Probe* -> HashUpsert/AggUpdate`）を単一 `LambSSA` ループへ融合し、`G > 256`・`VARCHAR`・`Partitioned` 融合崖と `kCompWin = 128` 往復を撤廃、1024 件非離脱 miss/expand キューでタイル末尾まで完走する（`L1` 完遂）。 | `Strict` エラー順はタイル末 `ErrorBarrier`＋リプレイで保存し、`1:N` 展開・外部結合未一致行・`PollCancel` をタイル境界で厳密保証する。 |
| `L28` | 新規（12-29） | `MonomorphicControlSpecAndSimdHash` | P4 | 部分（Scale-Up v2 Wave S1 実装済: `SsaSpecBits`［37e546733］＋ `SsaOp::kSliceEq16`/`kBloomWordMask`［d1028c060］＋ `u128` での `SsaSpecBits`・SIMD Phase A および `SwcScatter` での `BloomWordMask` 配線［278cdd302］；5-bit `StarStepDirectSpecCache` は維持） | `LambSSA` 汎用 `SsaSpecBits` 制御フラグ単相化（`K17` 汎用化、`M8` 上限 8 版）および `<W x i64>` SIMD ハッシュ・12 B ゼロ埋め `StringSlice` 16 B 比較・Bloom マスク計算（`SsaOp::kSliceEq16`/`kBloomWordMask` 等）を全 Probe/Build/Agg へ適用する。 | AVX2/AVX-512/NEON/スカラーで `K14` ビット完全一致を保ち、16 B 比較は `slice_zero_padded` 検証済のみ許可する（`len > 12` は完全比較を残す）。 |
| `L29` | 新規（12-29） | `DecoupledGroupPrefetchPipeline` | P4 | 部分（Scale-Up v2 Wave S1 実装済: 2 段 AoS GP が `LowerWhileChainToAmacRing` を置換［876ceacd8］；`FlatAoS16` は serial 先読み優位のため `kFlatPairsAmacMinBytes = 512 MiB` を維持［5ccf659ac］、ポインタ追跡 GP は約 48 MiB 超で 1.5–1.6× 有利で Wave S2 `K18`/chain 表配線が次課題） | 7 配列 SoA AMAC FSM（`L25` `LowerWhileChainToAmacRing`）を、caller 提供 `L8a` スクラッチ（`alloca = 0`）上の 16 B AoS アクティブ集合（`G = 32..64`）2 段 Group-Prefetch へ置換し、`L26` 発動閾値を `2–4 MiB`（L2/L3 境界）へ引き下げる。 | 出力順・厳密エラー順を `slot.row` またはタイル末確定で保存し、NULL・`StringSlice`・複合キー・`GroupAgg` upsert でも安全に適用する。 |

**`L3` の 6 定量カット条件**:

| # | カット境界 | 判定条件（`Estimate` / G5 / G6） | 境界表現（`S3`） |
|:---:|---|---|---|
| 1 | SIMD 連続域 ↔ ランダム参照域 | 下流が `ht.probe`/`agg.upsert`/`gather` かつ状態サイズ `> L2_per_core`、前段が SIMD 可 | `RowList`（`u16[]`）＋事前計算 `hash[]` |
| 2 | 急激な選択率低下 | 選択率 `σ < τ_compact`（初期値 `0.25`、実測校正）かつ後段が重い（極疎で `Word64` がほぼ全 0 なら `L10` で融合維持） | `Bitmask` → `RowList` 圧縮 |
| 3 | ドメイン拡大 `Expand(1:N)` | 非一意ビルド `Join`・`UNNEST`（継続カーソルが必要） | `(probe_idx, build_ref)` ペアの `Tile` バッファ |
| 4 | 外部呼出し・確定点 | タイル ABI `call_builtin`、相関副問合せ、不可逆更新直前の `ErrorBarrier` | `Bitmask` / `RowList` ＋引数スクラッチ |
| 5 | レジスタ圧・I-cache 超過 | 同時生存 `GPR > 12`（x86-64）/ `24`（AArch64）、`VEC > 12`（AVX2）/ `24`（AVX-512・NEON）、または推定命令数 `> I_budget` | 最小カット（`L14` で安価な式は再計算） |
| 6 | Hit/Miss 分離（`L11`） | `agg.upsert` の新規キー・リサイズ・`ExactF64Sum` 昇格 | `miss_buf`（`u16[]`、満杯・タイル末で C++ Proxy） |

### 4.6 軸 6 — Memory, Lifetime & Placement（配置・遅延・再利用・書込・12 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `R9` | 維持 | `RelationalLateMaterialize` | P1 | 部分（Scale-Up P3で常駐多段 DHJ 一般化済；退避安全 Grace 広幅ペイロード側セグメント分割は Phase 3b） | 太い非キー列の代わりに `RowRef` を選択・結合・Sort/TopN に通し、生存行だけ後段で `gather` する。Scale-Up Phase 3（`1078b175a`, `5ecb0a75e`）で `LMJ` に加えて常駐多段 DHJ（`OocDhjLookupSource`/`OocDhjExpandSource`、`OpenParallel` で `nworkers == 1U` に限定した `TryBuildDhjChain`、`TryWireDhj` の射影・チェーン押込み、`GatherRowRefFixed8`＋`Tier C0` フォールバック、退避時の `kDhjFallbackRef`）へ一般化済。退避安全な Grace 広幅ペイロード側セグメント分割は Phase 3b 残課題。 | スナップショット・`LayoutGeneration`・行対応・ピンを保持でき、再読費込みで有利な場合のみ。NULL 補完行には無効参照を使う。 |
| `R10` | 維持 | `StateLifetimeRelease` | P1 | 部分（P4完遂） | 状態 DAG の最終読者完了直後に `release` を置き、`QueryMemoryGrant` を即時返却する。 | `kReady` は読者完了を意味しない。継続・共有・再読・非同期 I/O・取消を数え、最後の参照消滅後に一度だけ解放する。 |
| `C6` | 維持 | `SinkGcmLateAndPin` | P3 | 部分（P3実装済・カウンタ未配線） | GCM Schedule-Late。`decode`・`gather`・`Rle` 展開・所有コピーを全利用先を支配する最遅・最疎マスクへ移し、連続 `gather` を合成する。 | 借用スライスの `BufferPin` を最終利用まで保持する。退避・解放前に所有コピーを完了し、生ポインタを永続化しない。高価なランダム復号の複数利用は共有する。 |
| `L8a` | 分割 | `WorkerScratchColoring` | P4 | 部分（P2完遂・Scale-Up P2/P3で 64 B スクラッチ配線・`GroupAgg`/`kTupleU128` `alloca=0` 済） | ROF 分割境界のスクラッチ・記述子・アリーナをワーカー常駐（ステージ寿命）で確保し、生存区間彩色で再利用する（`amac_scratch_{base,capacity,alias}` を導入し、Phase 2 の `kFlatPairs` に加え Phase 3 `6b92ebb89`/`6e652b6dc` で `jit_agg` `GroupAggDesc::amac_scratch`［2048 B・64 B 整列、`JitTest.*GroupAgg*` `alloca 140 -> 0`］および `kTupleU128` へ配線済；R2 `50b658d86` で `kTupleU128` は AMAC リングではなく 3 相 256 行 L1 マイクロバッファ用に `HtTupleU128Desc::amac_scratch`［4096 B・64 B 整列・`alloca=0`］を再利用）。 | 単独所有の最終利用時のみ in-place 上書きし、その際は G5 の `AliasSetId` を必ず統合する。常駐分を `QueryMemoryGrant` に課金する。 |
| `L8b` | 分割 | `SwcAndStorePolicy` | P4 | 部分（Scale-Up P3で正規 `JitSwcScatterStage` を 3 経路へ配線済・カウンタ未配線；取り込み時 2 相 Radix 局所集約は延期） | 基数区画へのランダム書込に宛先別 64 B Software Write Combining（`executor/detail/ooc/swc_buffer.hpp`）を挿入し、直後に再読しない巨大出力のみ NT-store を評価する。Scale-Up Phase 3（`b7a781eb4`, `47e7ea8c7`, `1c624b5c7`, `9e911f112`, `ff8e46e73`）で正規 `JitSwcScatterStage`（`LazyKernelFamily`、4 変種 `{has_bloom} x {has_phys_rows}`、`SwcScatterDesc`、`ScatterRowIndicesTierC0` フォールバック、強制退避 `%rsp 0.00%`・`alloca=0`、`MixHashWithDepth` 再混合回避の `level_offset + fanout_bits <= 16` ガード）を `RecursivePartitioner`・Grace Hash Join（`GraceBucketRef::AppendTile` 全 4 呼出元）・`OocGroupAggSink`（`kPartitionOwned` マージ散乱）へ配線済（`OpKind::kSwcScatter` は `IsLoopFusable == false` 専用維持）。厳密 JIT ベースの取り込み時 2 相 Radix 局所集約は残課題（`expression/` のシャード別 JIT ハッシュ upsert とシャード別 `Combine`/`Finalize` が必要）。 | 宛先別局所バッファを課金し、`Yield`・退避・エラー・公開前に必ず排出する。NT-store は対象 CPU の完了順序（`sfence` 等）を保証して公開する。 |
| `L13` | 新規 | `DestPassingStyle` | P4 | 部分（P1完遂） | カーネルから最終 `ColumnVector`（または `StringArena`）と `uint64_t` NULL ビットマップへ直接書き込み、中間コピーと `uint8_t` NULL 再パックを廃止する。パススルー列は `SelectionVector` ビュー参照を使う。 | 未公開バッファのみ直書きし、失敗時は論理長・アリーナ水位を公開せず巻き戻す。 |
| `L14` | 新規 | `RematVsMaterialize` | P4 | 部分（P2接続済） | `L3` の分割境界でスクラッチ書込・読出費と再計算費を比較し、安価な純粋式は再計算する。 | G4 `can_duplicate` かつ無例外（または前段で成功証明済み）のみ。 |
| `R12` | 新規 | `AdaptivePreAggBypass` | P1 | 部分（MA-5/MA-6実装済・マージ時 `kPartitionOwned` は `JitSwcScatterStage` 配線済；取り込み時 2 相 Radix 局所集約は延期） | 2 段 Radix `GroupAgg` で保持済みの局所前段 HT（予算容量の 50% 以上）のヒット率が低い（高 NDV）とき、前段 HT を破棄せず保持したまま新規ミスのみを列指向 `TileView`（`PartialTileBatch`）で `RecursivePartitioner::AddTile`（`swc.scatter`）へ迂回する（L0 適応）。Scale-Up Phase 3 でマージ時 `kPartitionOwned` は `JitSwcScatterStage` を使用済。なお純 C++ 取り込み時 Radix 局所集約の試作は、JIT `CompactState` 迂回と `TryGrowOperatorBudget` / 2x RAM concat 欠如による早期退避で非退避 `Q18` が `2.37x` 低速化したため破棄しており、厳密 JIT ベースの取り込み時 2 相 Radix 局所集約は引き続き延期（`expression/` のシャード別 JIT ハッシュ upsert とシャード別 `Combine`/`Finalize` が必要）。 | 既に局所 HT に入った部分状態を欠落なく同一区画へ排出する。偏り（ホットキー）発生時は局所小キャッシュを再有効化できること。 |
| `L22` | 新規 | `AlignedPaddedUninitDps` | P4 | 部分（`TileArena` として `expression/tile_view.hpp` に実装済・カウンタ未配線） | `TileView` バッファを 64 B 整列＋64 B 初期化済み末尾パディング＋非ゼロクリア DPS とし、タイル内動的確保・巨大 `memset` を廃止して `StringArena` へ直書きする。 | 有効レーンを全上書きし、ストアは常にマスクする。MSan ビルド時は初期化を維持し、失敗時は論理長・アリーナ水位のみ巻き戻す。全領域を `QueryMemoryGrant` へ課金する。 |
| `L23` | 新規 | `ColumnarOocSpill` | P4 | 部分（W4 実装・Scale-Up P3で `JitSwcScatterStage` を 3 経路へ配線済・カウンタ未配線） | `RecursivePartitioner`/`ExternalSorter` の `AddTile` で `TileView`/`TupleData` を `L8b` `swc.scatter` 経由で列指向直退避し、`RowAt`・1 B NULL を廃止する。Scale-Up Phase 3（`b7a781eb4`, `47e7ea8c7`, `1c624b5c7`, `9e911f112`, `ff8e46e73`）で正規 `JitSwcScatterStage`（`LazyKernelFamily`、4 変種 `{has_bloom} x {has_phys_rows}`、`SwcScatterDesc`、`ScatterRowIndicesTierC0` フォールバック、強制退避 `%rsp 0.00%`・`alloca=0`、`level_offset + fanout_bits <= 16` ガード）を `RecursivePartitioner`・Grace Hash Join（`GraceBucketRef::AppendTile` 全 4 呼出元）・`OocGroupAggSink`（`kPartitionOwned` マージ散乱）へ配線済（`OpKind::kSwcScatter` は `IsLoopFusable == false` 専用維持）。 | `SpillStore` 経由・`QueryMemoryGrant` 課金・`kNoSpace`（`53100`）/`kMemoryLimitExceeded`（`53200`）契約と、借用スライスの退避前所有化を厳守する。 |
| `L24` | 新規 | `PartitionOwnedParallelBuild` | P1/P4 | 部分（`ooc_group_agg_sink.cpp` で区画並列構築実装・マージ時 `JitSwcScatterStage` 配線済；取り込み時 2 相 Radix 局所集約は延期） | `WritePlan {ThreadLocal, PartitionOwned(P), ReservedRange}`（`P ≥ 4 × DOP`）により、無ロックで区画並列構築し単一バリアで公開する。Scale-Up Phase 3（`ff8e46e73`）でマージ時 `kPartitionOwned` 散乱を `JitSwcScatterStage` へ切替済。厳密 JIT ベースの取り込み時 2 相 Radix 局所集約は引き続き延期（`R12` 参照、`expression/` のシャード別 JIT ハッシュ upsert とシャード別 `Combine`/`Finalize` が必要）。 | 全ワーカー・再分割タスク完了前に公開しない（TL-00/TL-01）。失敗・取消時も全予約を回収する。 |
| `L30` | 新規（12-29） | `JitAdaptiveRadixPartitionedAgg` | P4 | 未着手 | Phase 1a の L2 小事前集約（`<= 256 KiB`、`K18` HT、`L27` JIT）から高 NDV 検知＋`TryGrowOperatorBudget` 確定時に Phase 1b の JIT `SwcScatter`（`P = 64/128`）へ適応切替し、Phase 2 で区画独立並列 JIT 集約を行う（`R12`/`L24` の JIT-Native 完遂）。 | 2× RAM 膨張を避けて満杯区画のみ排出・再利用し、予算逼迫時は区画単位で `SpillStore` へ OOC 退避する。 |

### 4.7 軸 7 — LLVM-IR Lowering Contract & Compile Policy（生成保証・コンパイル制御・15 規則）

| ID | 区分 | 規則名 | 主 Phase | 実態 | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|---|
| `M1` | 維持 | `ExplicitSimdAndSafeOvf` | P5 | 部分（カウンタ未配線・P1） | 密・マスク付き `KernelRegion` で明示固定長ベクトル（`<W x T>`）を生成し、`llvm.loop.vectorize.enable = false` を付与する。 | 幅・末尾・無効レーンを確認し、未証明の整数演算は溢れ検出を残す。ゼロ除算・`INT64_MIN / -1`・過大シフト・`fptosi` の危険オペランドを実行前に無害化する。AVX2 と NEON で同値を保つ。 |
| `M2` | 維持 | `AliasProvenanceAndAbi` | P5 | 部分（カウンタ未配線・P1） | 記述子ロードをエントリで展開し、内側 `alwaysinline` 関数トランポリンを使わず（Phase 1 で `always-inline` パス削除済み）、エントリ引数へ `nonnull`/`align`/`dereferenceable` を直接付与しつつ全ロード・ストア・ヘルパ呼出へ直接 `!alias.scope`/`!noalias` メタデータ（M11）を付与する（入力は共有スコープ `readonly`、出力は互いに素スコープ）。外部ヘルパは ORC `absoluteSymbols` の関数宣言＋`nounwind`/`memory(...)` で呼ぶ（`inttoptr` ゼロ；Tier D は属性・メタデータを除去）。 | 入力同士は重なり得るため `readonly` に留める（`noalias` は互いに素な出力のみ）。借用ポインタを保存する引数に `nocapture` を付けない。LLVM 版差（下限 21、`>= 23` 差分のみ）は `expression/jit_runtime.hpp` に隔離する。ゼロ行・再利用・オフセットを確認する。 |
| `M3` | 維持 | `FactMetadataPoisonSafe` | P5 | 部分（カウンタ未配線・P1） | G2・G5 の `Proven`/`Guard` 根拠付きで `nsw`/`nuw`/`inbounds`/`!range`/`align`/`nonnull`/`dereferenceable` を付与し、`i1` 述語を `i1` のまま保持する。 | ガードの支配と全対象レーンの成立が必要。再束縛・次バッチ更新されるバッファに `!invariant.load` を付けない。`ExactF64Sum`/`TwoSum`/一般 FP に `fast`/`reassoc`/`contract`/`nsz` を付けない。無効レーン由来の poison を分岐・ストア・`select` 条件へ漏らさない。 |
| `M4` | 維持 | `WidePrimitivesAndTileAbi` | P5 | 部分（カウンタ未配線・P3） | `StringSlice` 先頭 8 B＋12 B 以下第 2 語比較、短文字列の広幅比較、`mask → RowList` 圧縮、`u64` NULL ビットマップ直出力、汎用タイル ABI `call_builtin`（`active_mask`＋列ビュー）を使う。 | 長さゼロを先に扱い、先頭・末尾ロードを範囲内に収める。`StringSlice` パディング比較は `U3` の全構築点監査後のみ。ビット走査のゼロ入力、出力余白、選択番号範囲、所有権を検査する。 |
| `M5` | 維持 | `TieredLeanLlvmPipeline` | P5 | 部分（カウンタ未配線） | 下表の Tier C0 / A / B / D で LLVM パス列と診断生成を使い分ける。無条件 `O3` を廃止する。 | 全版で最適化前後の `verifyModule` 成功を公開条件にする。CPU 機能・ABI・版を鍵に含め、継続参照消滅とコード解放後に予算を返す。 |
| `M6` | 新規 | `RegReturnHelperAbi` | P5 | 部分（カウンタ未配線） | 単一行 C ABI ヘルパの共有 `alloca` out-param を廃止し、16 B 構造体 `{i64, i64}` / `{ptr, i64}` をレジスタ返却する。アリーナ `cursor` は確保時のみインラインで巻き戻す。 | `ptrtoint`/`inttoptr` を避け、ポインタ返却ヘルパは `{ptr, i64}` を返す。 |
| `M7` | 新規 | `BranchWeightAndColdSplit` | P5 | 部分（カウンタ未配線） | `ErrorBarrier` 出口・`ExactF64Sum` 昇格・`miss_buf` 溢れ・ハッシュ衝突・`Guard` 失敗に `MD_prof`（`branch_weights`）と `cold` 配置を付与する。 | `Estimate` 由来の重みはコードキーを汚染しないよう粗いバケットのみ。LLVM 23 は `.ll` に `!prof` を合成するため発行検査は `.pre.ll` で行う。 |
| `M8` | 新規 | `CacheKeyAndBudget` | P5 | 部分（カウンタ未配線・P1） | JIT キャッシュの容量配分を是正・統合し、キーに `ABI + CPU + Tier + 構造 + eq_group + 特化値 + ガード` を含め、`L4`/`E5` の版数上限と `ScopedReclaimHook` を一元管理する。 | 実行時ポインタをキー・IR に埋め込まない。構造ハッシュ衝突時も完全等価検証を行う。 |
| `R4b` | 分割 | `OltpAndJitCostGate` | P0 | 部分（P1全入口統一） | 全ステージの入力 `upper_bound` が小さい（OLTP/点検索）とき重い OLAP パスと JIT を `O(1)` 短絡する。JIT 昇格は `残処理量 × 推定短縮 > 生成費` とし、キャッシュヒット時は即時利用する。 | 出力 `LIMIT` 単独で判定しない（`LIMIT 1` でも大量走査し得る）。 |
| `M9` | 新規 | `SimdCompressAndMaskedIo` | P5 | 部分（実装済・G5 `vpcompress` 確認済・カウンタ未配線） | AVX-512 `llvm.masked.compressstore` / AVX2 256-entry `vpermd` LUT / NEON `tbl` LUT および `masked.{load,store,gather}` を発行する。 | 出力先境界・選択順・件数を保存し、AVX2/NEON 対称性を維持する（G1+ の AVX-512 フィルタで `vpcompress` 発行必須）。 |
| `M10` | 新規 | `SmallCodeModelAndSlabJitLink` | P5 | 部分（実装済・G5 `ltext=0`/`movabs=0` 確認済・カウンタ未配線） | `CodeModel::Small` + `Reloc::PIC_` + 明示 `ObjectLinkingLayer` + 2 GiB スラブ `JITLinkMemoryManager` へ移行し、`.ltext` / `movabs` 再配置を廃止する（Q12b=A）。 | `> 2 GiB` 外部シンボルは GOT/PLT スタブ経由とし、実割当ページを `M8` / `ProcessMemoryBudget` に課金する。スラブ満杯時は `Tier C0` へ安全フォールバックする。 |
| `M11` | 新規 | `PreciseEffectsAndInlineSafeMeta` | P5 | 部分（P0一部・P1完遂） | `HelperMemoryEffects` を `none()` 起点化し、`nosync`/`nofree`/`noundef`/`cold`/`nofpclass`、`!alias.scope`/`!noalias`（64 引数上限撤廃）、`llvm.assume` bundle、preheader 局所記述子ロード、`freeze` を付与する。 | インライン後も `dereferenceable` 等の根拠を失わない。`Tier D` の除去表と必ず同期し、過小なメモリ効果申告を禁じる。 |
| `M12` | 新規 | `PooledCompilerAndAsyncTierUp` | P5 | 部分（カウンタ未配線・P0プール/P4 `RunStage`・`RunReduceStage` 非同期Tier-up実装済） | `TargetMachine`/`LLVMContext`/`PassManager` を有界プール化し、`RunStage` と `RunReduceStage` の非同期 Tier-up（`TrySubmitBackgroundTask` 有界プール上で単一フライト生成、完了まで `Tier C0` または `kReducePending` で即実行しモーセル境界で `atomic` 差替）、`PlanCache` 内の不変 `HighQuery` 経由の `StageProgram` 保持、`TINYLAMB_JIT_DISABLE_OPT` のキー組込みを行う（Q13a=A）。 | 0/1 行 eager コンパイルを禁止し、`rows_seen` をワーカー間で共有する。旧コードは最終実行者の離脱後に解放する（IR ゲート・決定性試験用に `TINYLAMB_JIT_SYNC=1` および単一スレッド時自動同期を提供；`tlaplus/JitAsyncTierUp.tla` で契約をモデル化）。 |
| `M13` | 新規（12-28） | `ContractLicmAndBcFullWiring` | P5 | 部分（Scale-Up P1実装・P4 で G5 ゲート強化済；一部 `deref_bytes=0`/`pin_defer`/`.bc` ヘルパは実測残置） | (1) `expression/jit_agg.cpp`/`jit_probe.cpp` の `is_volatile` は **0** へ撤廃済。一方、`expression/jit_scalar.cpp` の `pin_defer`（`hot_loop_load_volatile=2`）および特定 `deref_bytes=0` 箇所（`tinylamb_ht_build_flat16` 等）は `%rsp <= 8%` と `!alias.scope`/`!noalias` 維持のため実測残置し（allowlist 隠蔽なし、詳細は [78 §5.2](78-verification.md)）、`RunLicmPass`・`!invariant.load`・コールド経路属性を実装済。(2) `expression/jit_runtime_bc.cpp` の `TinylambBcExactAddBits`（`jit_agg.cpp`）および `TinylambBcSliceEq`/`TinylambBcSliceCmp`/`TinylambBcProbeInInt64`（`jit_scalar.cpp`、`Fmix64` 修正込）を接続済；`TinylambBcExactAddWindow3`/`TinylambBcHash*`/`TinylambBcSliceAsciiEqCi`/`TinylambBcDec64MulDiv` は未接続。(3) `SsaLoopRole`（`kReduction`/`kTinyConstTrip`/`kAmacRing`）・`AttachLoopMetadata`（`P1-5` で L25 降格ループのみへ `!"tinylamb.l25.{amac,mbuf}"` を発行）および `kTierAVecPipeline`（`loop(indvars)`・メタデータ限定 `loop-unroll`）を実装済。(4) Scale-Up Phase 4 `43c24edc9` で G5 `--aggregate-scale-up --strict-scale-up`（`P2-3`/`P2-4`）を強化し、`aggregate_strict_fu` で 6/6 追跡規則稼働（`L25=3, E21=6, E22=13, K16=2, K17=2, L12=1`、`dead_passes=[]`、`unavailable_rules=[]`、`ir_l25_marker_modules=2`）を確認済。 | 再束縛・更新され得る領域へ `!invariant.load` を付けない。拡張 `G5` ゲート（[78 §5.2](78-verification.md)）でホットループ内 `load volatile == 0` および未巻上げ descriptor load `== 0` を検査する。 |
| `M14` | 新規（12-29） | `HotColdAbiSplitAndPostLicmCse` | P5 | 部分（Scale-Up v2 Wave S1 実装済: `M14-core` LICM 後 `early-cse<memssa>`［5bbb67c57］、`jit_window_sort` の 5 箇所 `.deref_bytes=0` 撤去［cb85cfae0］、`jit_probe` Hot/Cold ABI 分離［6a24ca736］、`FusedGroupAggDesc` Hot/Cold ABI 分離および `pin_defer_in`/`pin_out` volatile 撤去［537c0e17c；e5e9c964d, d9cb85573］；`BuildHtProbeCompositeSsa` / `GroupAggDenseDesc` の `.deref_bytes=0` 等は Wave S2 `K18` 残課題） | ホット不変記述子 `HotDesc*`（`readonly noalias dereferenceable` + `!invariant.load`）とコールド遅経路 `ColdCtx*`（`internal fastcc cold noinline preserve_most`）の ABI 分離で `.deref_bytes = 0`・`pin_defer` volatile を全廃し、`kTierAVecPipeline` の `loop-mssa(loop-rotate,simple-loop-unswitch<nontrivial>,licm)` 直後に `early-cse<memssa>` を追加して重複 GEP/ロードを除去する。 | `ColdCtx*` 経由の外部書込みを `noalias` に含めない。LLVM-OFF `Tier C0` は同一 C++ 構造体をそのまま受ける。 |

**`M5` のコンパイル Tier 構成**:

| Tier | 対象 | パス構成 |
|:---:|---|---|
| **C0** | ベクトル化 C++ 実行器（LLVM-OFF / 短命 OLTP / `replay` / 非同期 Tier-up 待機の 4 役、および薄い制御ラッパ） | JIT せず同一 `StageProgram` を C++ で直接実行する（Phase 3 W2.3 `bfeb7a68` で `BytecodeProgram` を置換・撤去済） |
| **A** | `M1` で明示 SIMD 化した融合ステージ（`want_simd == true`）および `GroupedAggStage`（旧単独 `JitGroupAggKernel` は Phase 2 Slice B で吸収・廃止） | 軽量パス列（`AlwaysInline → SROA → EarlyCSE → InstCombine → SimplifyCFG → LICM → GVN → DSE → ADCE → InstCombine → SimplifyCFG`、`LoopVectorize`/`SLPVectorize` を除外。実パス列を記録する） |
| **B** | スカラー中心・自動ベクトル化委譲 | `OptimizationLevel::O2`（`ModuleInlinerWrapperPass` は単回使用のため `MPM` はコンパイル毎に構築） |
| **D** | 診断・差分試験 | `M2`/`M3`/`M7`/`M11` の任意属性・メタデータを全除去し、同じ領域から単一レーン（`O0`）で生成＋入口で入出力ポインタ非重複を実測検査する（`CompileLambSsaProgram` は無最適化参照オラクル維持のため `enable_lattice_fold = false` を設定） |

LLVM 下限は **LLVM 21** とする（`LLVM_VERSION_MAJOR < 21` は拒否し、`>= 23` の差分のみ `expression/jit_runtime.hpp` に隔離）。`verifyModule` は最適化前後で常時実行し、Phase 1（`L18`＋プール化）後も `Tier A` `compile_ms` の 20% 超かつ `> 0.3 ms` を占める場合のみ `Debug`/`Tier D`/CI/環境変数限定へ緩和する（Q13b）。

LLVM が後から推論した属性と発行者の主張を区別する。検証器の成功だけでは SQL 同値性や属性の真偽は決まらない。実生成した最適化前後の IR、ターゲット、機能、コマンド、機械語を保存し、AST、Tier C0、Tier D、本番版（Tier A/B）の値・NULL・最初のエラーを照合する。

## 5. 適用順、16 直交パス、失効、停止性

[79](79-lambir-roadmap.md) の `Phase 0–5` および後継 `Scale-Up Phase 0–4`（旧 `W0–W5` / `Wave A–F`）は開発順である。実行時は次の 6 フェーズ・**16 本の合成可能パス**の順に処理する（主所属の合計 = **146**；`L24`・`R15` は主所属 `P1`、`K20` は主所属 `P2`［#8 でも連携］、`L28` は主所属 `P4`［#9 でも連携］、`L30` は主所属 `P4`［#3 でも連携］、`E6` は #9 と #11 の 2 回実行のため `P3` で 1 回計上、`K16` は主所属 `P3` #8 で #14 でも連携、`L25` は #13/#14 にまたがり主所属 `P4` として計上）。

| Phase | 名称 | 主所属数 | パス番号 |
|:---:|---|---:|---|
| **P0** | Import & Verify | 1 | #1 |
| **P1** | Tier R（関係 DAG） | 30 | #2–#4 |
| **P2** | Stage Formation & Canonicalize | 25 | #5–#7 |
| **P3** | Key/State, GVN & Control | 46 | #8–#11 |
| **P4** | Tier L（Schedule & Memory） | 30 | #12–#15 |
| **P5** | Tier M（Codegen） | 14 | #16 |

### 5.1 16 本の合成可能パス（全 146 原子規則を網羅）

| # | Phase | パス名 | 収容する規則 | 反復 |
|:-:|:---:|---|---|---|
| 1 | P0 | `ImportVerifyAndOltpGate` | `U1–U4`, `R4b` | 1-shot |
| 2 | P1 | `RelShrinkFixpoint` | `R1, R2, R3, R4a, R5, R6a, R6b, R15, R17` | 縮小不動点 `≤ 8` |
| 3 | P1 | `RelBoundShareAndRf` | `R7a–d, R8a–d, R9, R11, R12, R13, R14, R16, R18, R19, K8, K11, L12, L24`（`L30` 連携） | 1-shot（変更時 #2 を 1 回再実行） |
| 4 | P1 | `StateLifetimePlace` | `R10` | 1-shot（P1 末尾固定） |
| 5 | P2 | `StageFormAndShapeBind` | `C1, C8, C13, E8` | 1-shot（`ShapeClass` 最先頭） |
| 6 | P2 | `DomainAndTypeLower` | `E1, E7a–b, E9–E13, E17, E18, E23, K9, K20` | 1-shot |
| 7 | P2 | `CodecAndFiberLift` | `C3–C5, C7, C10–C12, C15` | 1-shot |
| 8 | P3 | `KeyStateAndKernelSelect` | `K1a–b, K2, K4, K5a–b, K6, K7, K10, K12–K19`（`K20` 連携） | 1-shot |
| 9 | P3 | `FactWpAndSccpGvnFixpoint` | `C14`（1-shot）, `E5`（1-shot）, `E16`（1-shot）, `E22`（不変条件外出しは 1-shot）, `S11`, 縮小反復: `E2a–b, E3, E4, E6, E14, E15, E21, K3, C9`（`L28` 単相化連携） | 縮小不動点 `≤ 8` |
| 10 | P3 | `ControlMaskAndBarrier` | `S8` → `S1–S6, S7, S9, S10, E19, E20` | 1-shot |
| 11 | P3 | `GcmScheduleAndCleanup` | `E6` → `C2`（Early）→ `C6`（Late） | 1-shot（冪等） |
| 12 | P4 | `MaximalFusion` | `L1, L2, L15, L16, L27` | 1-shot |
| 13 | P4 | `RegSchedRofSplitAndRemat` | `L19` → `L3`/`L25` Stage B（N 段 L1 Micro-Buffer, 1-shot）→ `L14` | 1-shot |
| 14 | P4 | `LoopShapeAndVersion` | `L4, L5a–b, L6, L7`/`L25` Stage C（K 段 AMAC リング）, `L9–L11, L17, L18, L20, L21, L26, L28, L29`（＋`K16` 疎コミット） | 1-shot |
| 15 | P4 | `MemoryPlanAndAliasVerify` | `L8a–b, L13, L22, L23, L30` → `G5` 再検証 | 1-shot |
| 16 | P5 | `EmitRegionAndTierCompile` | `U4d, M1–M14`（`verifyModule`, ORC/JITLink, 非同期 Tier-up） | 1-shot / 非同期 |

フェーズ順の **13 個の不変条件**（既存 1–4 ＋ 2026-12-22 追加 5–10 ＋ 2026-12-28 追加 11–13）:
1. **`C3`/`E11` を `S1` の前に固定**: 圧縮述語化・パターン分解後の実コスト（未復号列の追加復号費込み）で述語順を決める。
2. **GVN（`E6`）と配置（`C2`/`C6`）の分離**: `S1` による述語順変更で支配関係を壊さないよう、`S1–S10` の後に `E6 → C2 → C6` を走らせる。
3. **派生式の回収**: `K1b`/`K7`/`C3`/`E9` が生む新しい式・不変式を P3 末尾の `E6 → C2` で共有・外出しする。
4. **融合と分割の非振動と `G5` 再検証**: `L1`/`L2` → `L3` は 1-shot とし、`L8a` の in-place 再利用で統合された `AliasSetId` を `G5` 再検証後に `M2`/`M11` が参照する。
5. **P1 再縮小と `R10` 末尾固定**: `#3` が IR を変更した場合は `#2` を 1 回再実行し、最後に `#4` で `R10` の `release` を再配置する。
6. **`C13` の P2 先頭固定**: `ShapeClass` 確定を `DomainAndTypeLower`（#6）・`CodecAndFiberLift`（#7）より前に終える。
7. **展開の 1-shot 隔離**: `C14`/`E5`/`E16` の展開は 1-shot とし、`#9` の縮小反復に混ぜない。
8. **`S8` は `S6` より前**: `Query` スコープ `err_tag` と `Tile` ガードの外出しを `ErrorBarrierSink` より前に行う。
9. **`L19` は `L3` より前**: レジスタ圧スケジューリング・垂直スライス後の正確な生存幅で ROF カットを判定する。
10. **`L18` は `L4`/`L11`/`L17` より後**: バージョン化・Hit/Miss 分離・外側ピール確定後に版別 LLVM 関数へ分離する。また `kReusable` でも `ParameterSlot` 非依存の変換は有効化する。
11. **`E21`/`E22` を `L25` より前に完了**: #9 で `DoubleRange`/`KnownBits`/ZoneMap 伝播（`E21`）とデッド領域除去・不変条件アンスイッチ・`O(1)` use-list RAUW（`E22`）を終えてから `L25` のステージ分割へ渡す（不変条件外出し自体は 1-shot 隔離）。
12. **`L25` の単方向合成（`#13 → #14`）**: #13（Stage B: N 段 L1 Micro-Buffer 分割、`L3` 統合）→ #14（Stage C: K 段 AMAC リング状態機械合成、`L7` 統合 → Stage D: `L26` 動的 Working-Set 切替）を 1 回だけ適用し、エミッタ手書き `BeginAmac`/`mbuf` と併存させない。
13. **`M13` は #16 で契約検証を完結**: `L25` 後の構造化 IR に対して契約ベース `RunLicmPass`・`!invariant.load`・`.bc` ヘルパ全面接続・ループ役割タグ別 `L6` interleave/unroll を適用し、`G5` 拡張ゲート（[78 §5.2](78-verification.md)）で `load volatile == 0` と未巻上げ descriptor load `== 0` を検査する。

**実行時の再入（L0 / L1a / L1b）**: JIT はタイル・公開境界で実行件数、選択率、使用量、退避を集約して返す。推定誤差と残作業の削減見込みが再生成費を上回る場合、実行器が完了・公開済みの入力を固定し、未実行の下流だけを新しい版として再計画する（[74 §4.12](74-lambir.md)；Wave 4 で `L1a` の DF/RPT 付ビルド側反転と `AdaptiveWaveBoundaryExecutor` による `L1b` 波境界再計画を本番接続済み）。部分観測は `Estimate` に留め、セッション内の有界 `CeFeedbackCache`（Wave 4 でリテラル汎化テンプレート CE キャッシュ拡張済み）も `kComplete` 観測のみを次回計画の費用推定に使う。再入回数と費用を制限し、旧継続と新しい状態配置を混用しない。

### 解析の失効

各規則は読取集合・書込集合・読んだ版を記録する。一方の書込みが他方の読取りまたは書込みと交わる場合、候補の並列列挙後に直列で再検証する。同費用なら安定した演算 ID と規則 ID で決める。変更点から前方の利用者と後方の供給者へ依存をたどり、再解析が完了するまで古い証明を使わない。

| 変更点 | 最低限の失効範囲 |
|---|---|
| 行ドメイン、列対応、結合、共有読者 | G1–G5、状態寿命、ステージと生成物 |
| 式、マスク、評価順、集約引数 | G1–G4、型依存の G5・G6 参照、GVN、StateBindings |
| 表現、ピン、バッファ、状態配置 | G5、対応する G1・G4、領域、ABI 属性と生成物 |
| 公開・解放、継続、再計画 | G3 の読者需要、G4 の効果順、G5 の寿命、旧版を参照する候補 |
| 統計のみ | 費用と候補順位。証明の強化には使わない。 |

### 停止条件と受入れ

- 正規化は各版の対象ごとに一度だけ行う。縮小反復（#2・#9）は辞書式尺度 `(命令数, 生存出力列数, 検査付き命令数, 3VL ノード数, 物理ビット幅合計)` が厳密に減る変換に限定する（上限 `kMaxIter = 8`）。単純な左右交換や定数特化・展開（`C14`/`E5`/`E16`）はこの反復に入れない。
- ノードを増やす展開・選択規則は開始時に候補集合を固定した **1-shot** とし、処理済み印と追加量の上限を設ける。新設ノードから同じ展開を再帰生成しない。`G1–G5` は有限高さ格子（区間は widen で `⊤`）とする。上限で打ち切った場合は固定点到達と区別し、直前の検証済み版を維持してトレースに記録する。
- 変更ごとに規則 ID、適用・棄却理由、証明またはガード、失効と再解析、打切り、生成費を追跡する。[78](78-verification.md) の意味検証・並行性検証と [79](79-lambir-roadmap.md) の温間純実行・資源・正答ゲートを通して採用する。既存の個別コード量上限を維持し、固定の全体 LOC 上限は設けず各 Phase で旧経路削除と LOC 純増減を追跡する（Q5=A）。
