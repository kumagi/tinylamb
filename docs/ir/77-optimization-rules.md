# 77. LambIR 最適化規則と LLVM 生成契約

[73 の実行契約](73-execution-contract.md)と [74 の設計](74-lambir.md)に対する実装規範。上流の `U1–U3` と LambIR の **86 原子規則**（2026-12-21 改訂: 旧 48 規則のうち維持 38・10 規則の単一責務分割 24・末尾番号での新規追加 24）を 7 つの直交軸と 6 フェーズで定義する。番号はテスト、証明、最適化ログで共有し、廃止・分割しても**再利用しない**（分割元の 10 親 ID は §4.0 で永久予約する）。各行は採用に必要な条件を示す。既存実装が全条件を満たすという宣言は含まない。検証方法は [78](78-verification.md)、着手順と達成状況は [79](79-lambir-roadmap.md) に従う。

> **記号の区別**:
> - `Tier R / S / E / L` は同一 LambIR を操作する 4 つの観点（IR ビュー）であり、`M5` のコンパイル構成 `Tier A / B / C0 / D` とは別概念である。特に `Tier C0`（JIT せず C++ 実行する薄い制御ループ）は `C` 群の規則 ID ではない（`C` 群は `C1–C8`）。
> - 実行時再計画レベル `L0 / L1a / L1b / L2`（[74 §4.12](74-lambir.md)）はループ規則 `L1–L14` ではない。

## 1. 一つの LambIR を四つの観点から操作する

物理プランを LambIR に落とし、同じステージから CodegenBuilder が直接 LLVM IR を生成する。PipelineExecutor が状態、実行フレーム、継続、再開を管理する。Tier 間の直列変換、独立した Low IR の命令列・検証器・インタプリタは作らない。

| 観点 | 所有する情報 | 結果の利用者 |
|---|---|---|
| Tier R | 関係 DAG、入出力スロット、行ドメイン、重み、状態の完了・公開・読者 | ステージ構築、PipelineExecutor |
| Tier S | ステージ内の複数出力 SSA、選択、NULL、エラー、キー、状態更新、書込先 | 式評価、演算子、CodegenBuilder |
| Tier E | 同じ SSA 上の符号化ビュー、辞書、表現変換、所有権 | 走査、Tier S の利用者 |
| Tier L | ステージに付く構造化領域と反復・バッファの属性 | CodegenBuilder、タイル境界を扱う実行器 |

### 3 層の責務境界

| 層 | 所有する決定 | ここでやらないこと |
|---|---|---|
| **Cascades**（[74 §3](74-lambir.md)） | 結合順、初期ビルド側、索引選択、論理 `EagerAggOverJoin`、非相関化、Magic Sets、上流 `U1–U2` | 物理符号化、ループ融合、SIMD 幅、タイル長、レジスタ圧 |
| **LambIR**（本書） | 関係簡約・需要・RF/RPT、評価頻度（GCM）、符号化実行、3VL/エラー代数、キー/状態/累積器表現、ROF 融合・分割、3 階層ループ、先読み/AMAC、DPS/彩色/SWC、明示 SIMD と証明付き LLVM 属性 | 結合順の再探索、汎用レジスタ割当、局所 peephole、ターゲット命令選択、クエリ形状特化 |
| **LLVM**（Tier A / B） | `SROA`・`InstCombine`・局所 `SimplifyCFG`・`GVN`/`DSE`/`ADCE`、アドレスモード畳み込み、命令スケジューリング、レジスタ割当、命令選択 | SQL 3VL/エラー順、2 段間接ポインタの非別名推測、ストリーム圧縮、辞書/RLE/Block 移動、`ExactF64Sum` の再結合（`reassoc` 禁止） |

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
  4. **半順序 `FreqScope` 格子**: `Static < Query < Block < SubRegion < {Dict(dict_id, gen), Run} < Tile < Word64 < Row`（`Dict` と `Run` は `SubRegion` と `Tile` の間で比較不能）。
  5. **値・NULL・エラーの 3 つ組と `ErrorBarrier`**: 各 SSA 値は `(val, null_bit, err_bit)`（`Proven` で静的 `0` なら `err_bit` を生成しない）。`ErrorBarrier(err_mask, regime, token)` で失敗の観測・確定境界を明示する。致命的失敗（`kMemoryLimitExceeded` / `kNoSpace` / `kTooBigData` / `kCorrupt` / 取消）は `SAFE_*`・`IFERROR` で捕捉されない別チャネル `fatal` に置く。
  6. **ステージ内演算の第一級化と編集**: `scan.col`（`CodecDesc`＋`visibility`）、`decode`、`gather`、`rf.apply`、`rf.insert`、`hash(HashSpec)`、`key.pack`、`ht.probe`、`ht.upsert_hit`、`agg.update`、`topn.fence`、`topn.offer`、`swc.scatter`、`call_builtin`（タイル ABI と単一行 ABI）を命令に含める。`LambEditor` は挿入・削除・置換・全利用先置換（RAUW: `ReplaceAllUsesWith`）・再採番・スキーマ縮小で利用リストと出力を同期更新する。
- `outputs[]` で順序・型・NULL・観測点を指定する。同じ入力・リテラルの複数利用と入力ゼロの式を許し、行数は行ドメインから得る。検証器は定義の先行と支配、型、補助範囲、フレームの束縛、状態の効果順、マスク包含を確認する。
- 各値は **active mask** 内だけ定義される。親マスクに可視行、選択、末尾の有効長を反映する。AND の右辺は左が TRUE または NULL、OR は FALSE または NULL、CASE の選択腕は TRUE、COALESCE の次項は未決の NULL、IFERROR の回復腕は捕捉可能な失敗だけで評価する。合流には各腕の定義域を使う。無効レーンからの読出し、例外、呼出し、状態更新、公開を禁止する。
- 厳密評価では元の行と式の順で最初に観測するエラーを残す。投機が証明できなければ順次評価する。未対応の組込みは同一の `ScalarFunctionId` を列ビューとマスクで呼ぶ（汎用タイル ABI `call_builtin`）。純粋性、照合、NULL、境界値、エラーの AST 一致を確認した関数からインライン化する。`BytecodeProgram`（VM）は意図的に維持する（全体の LOC はハード上限ではない）。完全撤去を行う場合は LLVM 無効構成、短い問合せ、残余関数を含め代替を確認して行う。

Tier L の領域はタイル、ガード、マスク分岐、一時バッファ、ベクトル本体と末尾、先読みを表す。葉の `KernelRegion` は SSA 範囲、ドメイン、反復方式（単発、辞書、密、マスク付き、疎な行列挙、重み付き run、先行 probe、1:N 展開）、処理特性（SIMD、ランダムアクセス、外部処理・展開）、エラー確定点を持つ。ここで新しい SQL 式や任意の制御フローを定義しない。

## 2. 共有解析 LambAnalyses

静的証明 `Proven`、検査成功側に限る `Guard`、費用比較用の `Estimate` を型で区別する。事実には導出元の版、行ドメイン、効力範囲を持たせる。欠落、期限切れ、ガード不成立なら元の意味を保持する一般形を使う。統計、標本、直前の実行の観測から行の棄却、検査省略、メモリ属性を導かない。

| ID | 方向・内容 | 使用条件 |
|---|---|---|
| G1 FreqScope | 前方。半順序格子 `Static < Query < Block < SubRegion < {Dict(dict_id, gen), Run} < Tile < Word64 < Row`。値の依存頻度 `value_scope` と安全に評価できる最外頻度 `safe_scope`（G4 考慮）を分離保持 | 依存値のうち最も頻繁に変わるものと G4 が限界。静的事実だけを無条件にキャッシュし、残りは実行フレームで再束縛する。 |
| G2 DataFacts | 前方。`DomainKind`、整数区間・刻み（stride）・既知ビット、`DATE` 範囲、`DOUBLE`（有限性・指数区間 `[e_min, e_max]`・`no_nan`・`no_neg_zero`）、`Decimal(p, s)`、`String`（`len ∈ [lo, hi]`・`ascii_only`・固定接頭辞）、`bool_canonical`（`{0, 1}` 証明）、`non_null`、同値類（`eq_group` 含む） | 合流では全経路で成立する事実だけ残す。外部結合の NULL 補完、照合、符号、表現上の差を区別する。解析自身の演算が溢れる場合は未知へ戻す。 |
| G3 PhysicalAndDemand | 前方に順序・区画（`partition_spec`）・一意性（`unique_keys`: `Proven` と `Finalize` 時 `Guard`）・可視性・確定行数と上限・`domain_kind`。後方に列需要、真偽の観測、エラー、順序、重複度（`Bag`、`Weighted`、`Set`） | 需要は `None` を空集合とし、`ExistenceOnly`、`NullOnly`、`LengthOnly`、`kPrefix8`、`kDictCode`、`kHash(HashSpec)`、`Value` の**集合和**を取る。長さとハッシュは独立。辞書本体・照合・NULL も含め全要求を供給できる表現を選ぶ。 |
| G4 EffectAndError | 双方向。状態読書き、例外理由、揮発性、確保、公開、待機、外部 I/O。6 ビット `EffectFlags`（`can_speculate` / `can_hoist` / `can_sink` / `can_reorder` / `can_duplicate` / `can_drop`）と `ErrorRegime = {Strict, PermissiveConj, Suppressed}` | 削除・移動・投機・交換・複製・境界越えの可否を個別判定する。OOM、過大値、辞書破損、取消等の致命的失敗は `fatal` チャネルとし、`SAFE_*` 系でも捕捉しない。 |
| G5 ReprAndAlias | 双方向。`CodecDesc`、辞書 ID と世代・範囲、符号、NULL 符号化、値・選択・状態の配置、`AliasSetId`（入力間共有可・出力間互いに素・in-place 統合可）、`Alignment`、`BufferPin` と寿命、`tail_padding_bytes`（既定 0）、`slice_zero_padded` | 入力、辞書、出力、作業領域の重なりを追う。共有・再利用で `AliasSetId` を統合する。実行時の配置や整列は束縛時に再確認する。 |
| G6 OpTraits | 型・演算別。単調性・逆像（`monotone_inv`）、単射性、NULL 厳格性、結合・交換・冪等・逆更新（`can_invert`）・重み（`can_weight`）・線形集約（`affine_agg`）・分解・順序・直列化の可否、ビュー返却性（`borrows_input`）、ASCII 高速経路可否、推定サイクル費とレジスタ圧（GPR/VEC/MASK） | 状態の結合と公開値の演算を分ける。丸め、例外、空集合を含めて成立する性質だけを明示登録する。未登録は許可しない。 |

## 3. 上流の前提

上流の 3 項目は LambIR の 86 原子規則とは別枠で管理する。

| ID | 責務 | 採用条件 |
|---|---|---|
| U1 MonotoneInverseLift | 式書換え・Cascades で日付切捨て、定数倍、接頭辞、型変換の逆像を列範囲にする。 | 区分単調性、端点、時刻境界、丸め、溢れと照合を検査する。必要条件しか得られなければ残余を保持し、元の例外を隠す押込みを禁じる。 |
| U2 DisjunctionMerge | 重なる範囲、離散値の IN、共通接頭辞、表別の必要条件を統合する。 | 隣接性は型ごとに判定する。NULL、揮発性、短絡を保存し、包絡なら元の OR を残す。 |
| U3 基盤整備 | 状態束縛、プラン再利用、集約経路差、既存規則の接続・検証を先に監査する。時刻・期間の独立型化（`VARCHAR` 相乗り廃止）、`Decimal64/128` 物理格納、`GROUPING SETS` の保持、`StringSlice` のインライン未使用部ゼロ埋めを各利用規則の前提にする。 | 符号付き整数 `SUM`・`AVG` は `Int128` 内部和を統一し、`SUM` の範囲検査と `AVG` の丸めは最終化時に一度行う。時刻・期間は既存の 9 桁 ns・広域期間契約を保ち、`kTimestamp`/`kDatetime` は 16 B `{int64_t seconds, int32_t nanos}`（`nanos ∈ [0, 999'999'999]`）、`kTime` は 8 B `int64_t` ns、`kInterval` は 24 B `IntervalValue`（`sizeof(Value) <= 32` 維持）とする。`NUMERIC` は単一論理タグ `ValueType::kNumeric` のまま `ColumnVector` 物理格納に `kDec64`（`p ≤ 18`）/ `kDec128`（`19 ≤ p ≤ 38`）を持ち、混在スケール・`BIGNUMERIC` は一般格納へ戻す。永続形式の変更は [ADR-0011](../adr/0011-no-on-disk-compatibility.md) と `.tlcs` スタブ保護例外に従う。全構築点の監査完了まで `StringSlice` のパディングを読まない。 |

## 4. 規則一覧（7 直交軸・86 原子規則）

各行は 1 つの単一責務の原子規則を表す（86 本の独立パスを意味せず、§5 の 6 フェーズの直交パス群として実装する）。全行に G4 の効果判定と §5 の失効処理を適用する。証明できない候補は採用しない。ガードは破壊的更新の前に評価し、再試行する範囲と未公開状態を明確にする。

| 区分 | 件数 | 説明 |
|---|---:|---|
| 維持 | 38 | 旧 48 規則の ID を維持し、条件を精密化 |
| 分割 | 24 | 旧 10 規則を単一責務の子 ID（`a–d`）へ分解 |
| 新規 | 24 | 各接頭辞の末尾番号から追加（既存 ID の再利用 0） |
| **合計** | **86** | 軸 1: 15 / 軸 2: 7 / 軸 3: 27 / 軸 4: 7 / 軸 5: 13 / 軸 6: 8 / 軸 7: 9 |

### 4.0 接頭辞別 ID 索引と分割済み親 ID（永久予約）

| 接頭辞 | 件数（維持 / 分割 / 新規） | 原子規則 ID |
|:---:|---:|---|
| `R` | 20（6 / 12 / 2） | `R1, R2, R3, R4a, R4b, R5, R6a, R6b, R7a, R7b, R7c, R7d, R8a, R8b, R8c, R8d, R9, R10, R11, R12` |
| `C` | 8（6 / 0 / 2） | `C1, C2, C3, C4, C5, C6, C7, C8` |
| `E` | 15（5 / 4 / 6） | `E1, E2a, E2b, E3, E4, E5, E6, E7a, E7b, E8, E9, E10, E11, E12, E13` |
| `S` | 6（5 / 0 / 1） | `S1, S2, S3, S4, S5, S6` |
| `K` | 13（5 / 4 / 4） | `K1a, K1b, K2, K3, K4, K5a, K5b, K6, K7, K8, K9, K10, K11` |
| `L` | 16（6 / 4 / 6） | `L1, L2, L3, L4, L5a, L5b, L6, L7, L8a, L8b, L9, L10, L11, L12, L13, L14` |
| `M` | 8（5 / 0 / 3） | `M1, M2, M3, M4, M5, M6, M7, M8` |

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

### 4.1 軸 1 — Work Elimination（何を計算しないか・15 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `R1` | 維持 | `DemandTypedDce` | P1 | G3 の需要集合和から混合 Map、集約、結合、走査の不要列・不要集約・恒等写像を削り、物理スロットを再束縛する。 | HAVING、残余、Mark、照合、エラーの暗黙需要を保持する。`COUNT(*)` はゼロ列でも可視行数を維持する。 |
| `R2` | 維持 | `ConstAndEquivColElide` | P1 | G1・G2 で定数列・同値キーを搬送・HT・退避対象から外し、利用先で再構築する。 | 比較で等しくても元の文字列（`und:ci` の大小差）や `±0.0` が観測される場合は置換しない。NULL 補完域をまたがない。 |
| `R3` | 維持 | `LatticeFilterSimplify` | P1 | G2（`INT64`/`DATE`/`DOUBLE`/`Decimal`/NULL/文字長）で走査・写像・集約キーを通る制約を簡約し、恒真フィルタを削除、通過不能なら空にする。同一 AND 内も先行項から左→右へ簡約する。 | 述語自身を仮定した循環証明を禁じる。NULL、`NaN`、空入力の全体集約（1 行）と先行エラーを保存する。 |
| `R4a` | 分割 | `EmptyAndSingletonFold` | P1 | G3 の確定上限 `upper_bound == 0` で空枝を畳み、`≤ 1` の Order・TopN・Distinct の省略および GroupAgg のグループ化・ハッシュ省略を行う（Wave F `71423d8f` / `ba1d1253`: `OocSingletonReduceSink` で単一 `kReduce` 接続済み、`EXPLAIN` は `input_rows=` 出力）。 | `upper_bound == 0` では、非グループ全体集約と空グループ集合 `()` を含む `GROUPING SETS`（`ROLLUP`/`CUBE`）は 1 行を返すため空へ畳まない。`LEFT`/`RIGHT`/`FULL` の空側は保存側の NULL 補完を維持し、`ANTI` の右空は左入力をそのまま保持する。`upper_bound ≤ 1` では、Order・TopN は `OFFSET == 0`（TopN はさらに `LIMIT > 0` かつ `WITH TIES` なし）を要求し、GroupAgg は集約評価・最終化（`COUNT(NULL) = 0`、`HAVING`、空入力の全体集約等）を保持してグループ化・ハッシュのみ省く。エラーを持ち得る入力の消費省略は G4 で禁止し、推定行数は使わない。 |
| `R6a` | 分割 | `SetDemandToSemi` | P1 | 下流が `Set` 需要で右側生存値が不要（または左キーで一意決定）なら `Inner → Semi` に縮約する。 | `DISTINCT` でも右側生存値が異なり得る場合は不可。残余後の全生存値が決まり復元可能な場合に限り、残余述語のエラーを保存する。 |
| `R6b` | 分割 | `DomainCardinalityNarrow` | P1 | ① ビルド一意（PK または `Finalize` 時 `Guard`）なら結合を `Subset(1:0..1)` へ降格する。② 片側列のみ生存なら一致件数を `Weighted` で後続集約へ運ぶ。 | 重み積と集約の溢れ、外部結合の補完行を検査する。`ExactF64Sum` では `x * w` を `double` で先に丸めず厳密に加算する。 |
| `R7a` | 分割 | `JoinRuntimeFilterPlan` | P1 | 結合 RF・RPT・退避時 Split-Block Bloom の `rf.build`/`merge`/`apply` を単一計画化する（`Inner`/`Semi`/方向付き `Anti`）。Wave F（`07c0d7d3`, `98a45ab2`, `ec16b20c`）で `TableStatistics` の `est_ndv` による Bloom サイズ決定および拡張型（`kDouble`, `kBytes`, `kTimestamp`, `kDatetime`, `kInterval`, `kTime`; `kNumeric` 除外）の走査・シンク対応を有効化済み（`allow_extended_key_types = true`）。 | 偽陰性ゼロ。未完区画・飽和時は公開を停止する。通常 `Anti` の NULL 行を誤棄却しない。`kDouble` は Bloom のみ（`-0.0 → +0.0`、`NaN` 通過、`MinMax` なし）。 |
| `R7b` | 分割 | `LimitAndRankPushdown` | P1 | `LIMIT + OFFSET`（DAG 全読者の最大値）を Sort・`UNION ALL`・Window 順位へ伝播する。`EXPLAIN` は `R7b=` を出力する（`dba9aa16`）。 | `WITH TIES`・同順位の欠落・エラー隠蔽を禁じる。共有 CTE は全読者が確定した場合のみ。加算の飽和時は適用しない。 |
| `R7c` | 分割 | `TopNFencePushdown` | P1 | TopN の暫定 K 番目閾値を動的 `rf.apply` としてスキャン・ZoneMap・射影へ送る。 | 照合・`NULLS FIRST/LAST`・同順位を保存する（`WITH TIES` は**棄却条件**を厳密不等号とし、保持条件は非厳密 — 例: `ASC` なら `<= fence` を保持し `> fence` のみ棄却）。先行エラーを隠し得る列には適用しない。 |
| `R7d` | 分割 | `GroupByLimitStop` | P1 | `ORDER BY`・HAVING のない `GROUP BY ... LIMIT K` で K 群到達後に新規キー受付を停止する。 | 既存 K 群の更新は最後まで継続する。破棄群の集約エラー（`SUM` 溢れ等）が観測され得る場合は不可。`DOUBLE` の有限入力だけでは和の安全を証明できない。 |
| `R8a` | 分割 | `WindowSortAndBoundShare` | P1 | 複数 Window 間で互換なソートとパーティション境界計算を共有する（Wave F `1ed89e4f` で `ooc_window_sink.cpp` に正規化・接頭辞ソートおよび境界共有を実装済み）。 | フレーム（`ROWS`/`RANGE`/`GROUPS`）、`EXCLUDE`、同順位、照合、NULL 順を保存する。 |
| `R8b` | 分割 | `DistinctOnToTop1` | P1 | `DISTINCT ON` を群ごとの Top1 選択・共有へ変換する（Wave F `aeffc829` で整列済み葉の grant 課金 Top1 ハッシュ縮約を実装済み）。 | 初出・順序キー・NULL・同順位・非キー列の対応と、後続行の評価エラー契約を保存する。 |
| `R8c` | 分割 | `RollupLatticeReagg` | P1 | `ROLLUP`/`GROUPING SETS` を最細粒度からの階層再集約（ラティス）で共有する。 | G6 で分解可能な状態のみ再集約する。空群と `GROUPING` ビットを保存し、Reduce 内の状態束縛は `K3` に任せる。 |
| `R8d` | 分割 | `SharedSnapshotScan` | P1 | 同一スナップショットの N 枝走査を共有し、各枝述語の OR 包絡を走査へ押し下げる。 | 各読者の選択・取消・途中離脱・背圧を保存する。異なるスナップショットを混在させない。 |
| `R11` | 新規 | `DisjunctiveBranchMask` | P1 | 結合上の `∨(Ai(L) ∧ Bi(R))`（`k ≤ 64`）を左右で `u8/u16/u32/u64` の `l_mask`/`r_mask` に事前計算し、結合後を `(l_mask & r_mask) != 0` に置換する。`Inner` は `mask == 0` を事前棄却する（`LEFT ON` は右のみ棄却・左は探索スキップ）。 | TRUE-only 観測かつ持ち上げる項が G4 `total`（無例外・非揮発）であること。例外可能・両表またぎ項 `Ci` は後段に残しビット `i` でガードする。 |

### 4.2 軸 2 — Frequency & Domain Lifting（どの頻度・符号化空間で計算するか・7 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `C1` | 維持 | `TwoStageCodecBoundary` | P2 | 11 方式 PAX / 14 タグ TLCS を固定長 `CodecDesc` に束縛し、前段（1 列 × SubRegion 圧縮処理）と後段（`Flat`/`Const`/`DictCodes`/`ForBitPack`/`Rle`/`RowRef` の 6 正規表現）を 2 段分離する。 | 境界ごとに型・幅・辞書世代・NULL・符号・実長・MVCC `visibility` を再確認する。非対応なら同じステージの正規表現へ復号する。 |
| `C2` | 維持 | `ScopeHoistGcmEarly` | P3 | GCM Schedule-Early。G1 の `safe_scope` に基づき、純粋式・記述子ロード・辞書上関数・辞書上 `ht.probe`・RLE run 評価・ガード判定を最外スコープへ移す。 | 支配マスク・初回実行の有無・状態公開・辞書世代を保存する。空入力で例外を新設しない（失敗可能式は `(val, err)` を前計算し要求時のみ観測）。 |
| `C3` | 維持 | `CodecPredPushdown` | P2 | `Const` 即値判定、`ForBp` の基底・刻みを含む広幅逆算、`Dict`/`OpDict` ビット集合・順序範囲、`Rle` の run 判定、`Alp` 単調閾値＋例外パッチ、`Fsst` 空文字判定を行う（Wave F `3087763d` で `pipeline_ops.cpp` に接続済み）。 | 逆算の溢れ、`Alp` の丸めと例外配列、`OpDict` の照合一致を確認する。`Fsst` は非正準符号のため証明済みの空文字判定に限定する。 |
| `C4` | 維持 | `DictFunctorAndLutFuse` | P2 | 辞書上の多段関数適用を 1 枚の `(val, err)` LUT に合成する。小表（`dict_size ≤ 16`）は `pshufb`/`tbl` シャッフル、述語は `u64` ビット集合にする（Wave F `3087763d` で `pipeline_ops.cpp` に接続済み）。 | 未参照辞書エントリの例外を出さず実参照行でのみ発火する。非単射写像では一意性と順序を再判定する。範囲外コードを拒否する。 |
| `C5` | 維持 | `CodecAggPushdown` | P2 | ブロック/SubRegion 要約から件数・極値・和を直接応答する。`Const`/`Rle` は重み付き更新、ローカル `Dict` はコード添字のブロック内 2 段集約へ渡す（Wave F `3087763d` で `pipeline_ops.cpp` に接続済み）。 | `visibility == AllVisible` かつ対象行と要約・述語範囲が一致し、NULL・削除・差分・群・精度を反映できる場合のみ。`Alp` の `SUM(DOUBLE)` を整数和で代用しない（`ExactF64Sum` 維持）。 |
| `C7` | 新規 | `DictCodeJoinAndRemap` | P2 | 同一辞書・同一照合ならコードを直接比較する。異なる小辞書やビルド側 HT には `Dict(d)` スコープで `code → (bucket_head / target_code / miss)` 変換表を 1 回構築する。 | 照合で複数項目が同値になる場合、NULL、重複チェーン、辞書寿命、`dict_size << rows` の費用条件を確認する。 |
| `C8` | 新規 | `DerivedFramePrecompute` | P2 | `kFrameSlot` から `Query` スコープで補助値（除算逆数 `{mul, shift, sign}`、`StringSlice` 8 B ヘッダ、コンパイル済み `LIKE`/Regex/`IN` 記述子、`DATE` 単位、再スケール済み `Decimal`）を生成する。 | コードキーを増やさず再束縛ごとに再計算する。空入力や未選択腕で不正パターン等の SQL エラーを先行発火させない（`err_tag` をフレームに保持し遅延観測）。 |

### 4.3 軸 3 — Algebraic & Representation Lowering（どの代数形・物理幅・構造で表すか・27 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `E1` | 維持 | `CanonicalizeAnd3VlStrip` | P2 | 可換項を正規化し、TRUE-only 観測点（`WHERE`/`ON`/`CASE` 条件）で 3VL `(bits, null)` を `i1` に縮約する。`i1 ↔ i64` 往復と証明済み `bool_canonical` の `EmitNonBool` を除去する。 | `NOT`、投影、`IS NULL`、短絡に必要な `UNKNOWN` を失わない。`FALSE AND` エラー式の交換を禁じる。 |
| `E2a` | 分割 | `ProvenCheckElim` | P3 | G2 の `Proven` 事実で `sadd/ssub/smul.with.overflow`、ゼロ除算、`INT64_MIN / -1`、シフト幅、`DOUBLE` の `IsFinite`/`IsInf`、`DATE` の冗長クランプを命令別に除去する。 | 全入力・中間結果・全有効レーンで成立すること。`DATE` は格納・境界で検証済みの場合のみ内部クランプを省く。 |
| `E2b` | 分割 | `GuardedOptimisticCheck` | P3 | ZoneMap/`SubRegion`/`Tile` の `Guard` で「溢れなし・全有限・`NaN` なし」を検査し、成功枝を `unchecked` 版へ分岐する。 | 統計（`Estimate`）の使用は厳禁。ガード失敗・非正規数・`±0.0`・境界外は未公開のまま一般形で正確に評価する。 |
| `E4` | 維持 | `NarrowAndStrengthReduce` | P3 | G2 値域で整数演算を `i8/i16/i32` へ狭幅化する。範囲判定 `(u)(x - lo) <= (hi - lo)`、定数/`C8` 除算・剰余の `mulhi`、`2^k` シフト、数学 intrinsic（`sqrt`/`floor`/`ceil`/`trunc`/`round` 等）へ簡約する。 | 符号拡張、負数の丸め、ゼロ除算、`INT64_MIN / -1`、`lo > hi`、暦境界、中間幅の溢れを確認する。`DOUBLE` の FMA 融合（`contract`）は禁止する。 |
| `E5` | 維持 | `SelectiveConstSpecialize` | P3 | 命令選択が変わる定数（シフト幅、短い固定長比較、`SUBSTR` 固定位置、除数 `2^k`、`DATE_TRUNC` 単位、小 `IN` 要素数）だけを予算内で `kImm` 特化する。 | 通常の比較閾値は `kFrameSlot` のまま読む。特化値は鍵またはガードに含め、版数・コード量上限を `M8` で管理する。 |
| `E6` | 維持 | `MaskedGvnAndDce` | P3 | ステージ全体（フィルタ・射影・キー・ハッシュ・集約引数）で値番号付け（GVN）による共通式統合と効果考慮 DCE を行う。物理配置は `C2`/`C6` に委譲する（P3 内で 2 回実行）。 | 型、照合、ドメイン、状態版、`ErrorRegime`、`eq_group`、定義マスクを照合する。共有元が全利用を支配し、失敗し得る式の評価域を広げない。 |
| `E7a` | 分割 | `CaseToLut` | P2 | 狭い整数・辞書コード上の単純 `CASE` を定数表引き（または `pshufb`/`tbl`）へ変換する。 | 未選択腕の例外・副作用がないこと。`ELSE` と `NULL` を別スロットで保持する。 |
| `E7b` | 分割 | `AffineAggFactor` | P2 | `SUM(a * x + c)` を `a * SUM(x) + c * COUNT(x)` へ分解する（`ForBp` の `base + code` を含む）。 | 整数・固定小数点のみ（`DOUBLE` は丸めが変わるため禁止）。行式 `a * x + c` の非溢れ・NULL・空群を確認し、`Int128` 以上で合成して最後に 1 回だけ範囲検査する。`SUM(x)` の先行最終化は禁止。 |
| `E8` | 新規 | `FrameConstEquivClass` | P2 | 束縛時に同一 `(type, raw_bits, collation, scale)` の `kFrameSlot` に同じ `eq_group` を付与し、`E6` の CSE を可能にする。 | `-0.0` と `+0.0`、`NaN` ペイロード、数値スケールを区別する。再束縛で同値関係が分裂したら別キーまたは非共有版を使う。 |
| `E9` | 新規 | `InSetPhysicalLower` | P2 | 定数 `IN` を集合特性で段階化する（`0/1` 比較、`2..4` 分岐なし比較、`span < 64` 単一 `u64` マスク、`span ≤ 65536` 密ビットセット、小文字列 8 B 接頭辞、大規模は凍結オープンアドレス表）。 | 集合内 `NULL` 有無フラグを分離し `NOT IN` の 3VL を保存する。照合、`-0.0`/`NaN`、`INT64`/`DOUBLE` 混合に注意する。 |
| `E10` | 新規 | `DecimalScaleAlgebra` | P2 | `NUMERIC(p, s)` を `Decimal64(i64)`（`p ≤ 18`）/ `Decimal128(i128)`（`p ≤ 38`）のレジスタ演算へ下ろし、共通スケール化・定数事前スケーリング・再スケール遅延を行う。 | `U3` の固定小数点物理格納が前提。中間精度上限（`i128` 超過時は広幅/C++ へ）と丸めモードを AST と完全一致させる。 |
| `E11` | 新規 | `TextPatternDecompose` | P2 | `LIKE`/`CONTAINS_SUBSTR`/`REGEXP_CONTAINS` を「安価な必要条件プリフィルタ（最小長・固定接頭辞/接尾辞・希少 2 B 対 SIMD 走査・必須リテラル）`AND` 厳密照合」へ分解する。 | 偽陰性ゼロ。`und:ci` の UTF-8 大小変換、エスケープ、`%`/`_`、正規表現のアンカー・改行を保存する。 |
| `E12` | 新規 | `SliceViewAndConcatFuse` | P2 | `BYTES` および `ascii_only` 証明済み `STRING` の `SUBSTR`/`LEFT`/`RIGHT`/`TRIM`/`REGEXP_EXTRACT` を借用スライス化し、連鎖 `CONCAT` を 1 パス長計算＋1 回確保＋直書きへ統合する。 | 借用元の `BufferPin` 寿命を `C6` で管理する。非 ASCII は UTF-8 コードポイント経路へ `Guard` 分岐する。`kTooBigData` 上限検査を維持する。 |
| `E13` | 新規 | `MultiExtractFuse` | P2 | 同一 `DATE` からの複数 `EXTRACT` を 1 回の `civil_from_days` に統合し、同一 `JSON` からの複数抽出を単一パースに統合する。 | `DATE` の範囲検査は 1 回行う。`JSON` は各パスのエラー・NULL と `active_mask` を保存する。 |
| `K1a` | 分割 | `FunctionalDepKeyDrop` | P3 | 証明済み関数従属性（PK→他列、`x → f(x)`、定数等値）で `GROUP BY`/`ORDER BY`/`DISTINCT` の冗長キーを比較・ハッシュ対象から除外し、`ANY_VALUE` として保持する。 | 照合、`±0.0`、`NaN`、NULL の一意性（`UNIQUE` の複数 NULL）を確認する。 |
| `K1b` | 分割 | `KeyBitPackAndOrderNorm` | P3 | 等値キーを `u64`/`u128` へビットパックし、順序キーを `ASC/DESC`・`NULLS FIRST/LAST`・符号・IEEE-754 全順序・接頭辞込みの `memcmp` 可能な正規化列へ詰める。 | NULL・`NaN`・`±0.0`・照合を正規化する。切り詰めた文字列接頭辞には完全比較を残し、元値復元が必要な列を失わない。 |
| `K2` | 維持 | `LookupStructSpecialize` | P3 | `Single(ng=0)` / `Bitset` / `DenseArray` / `DirectArrayJoin` / `UniqueRef` / `SaltedOpenAddr` / `TwoStageRadix` から探索・集約構造を選ぶ。 | 値域・一意性は `Proven` または公開時 `Guard`。全配置を `QueryMemoryGrant` に計上し、容量超過時は未処理分を失わず拡張・退避する。 |
| `K3` | 維持 | `AggStateAlgebra` | P3 | G6 と `E6` 後の SSA ID（計算式含む）から Reduce 内で `SUM`/`AVG`/`COUNT`・モーメントの `StateBindings` を共有し、`COUNT(non_null)` を `COUNT(*)` へ簡約する。 | 引数、`FILTER`、`DISTINCT`、順序、NULL、精度、重みを一致させる。`SUM` の `INT64` 範囲検査と `AVG` の 1 回丸めは最終化で独立に行う。 |
| `K4` | 維持 | `StateLayoutAndSentinel` | P3 | 一律 24 B `JitGroupAggSlot` を廃止し、集約種別ごとの可変狭幅パック配置（`AggStateLayout`、`ef62c5bc` で完了）・単位元初期化・静的型での `tags` 毎行書込除去を行う。 | 空群判定、浮動小数の初値、`±0.0`、`NaN`、更新・結合・退避・復元のレイアウト互換（既存の `tag 5` と `pending` の意味を含む）を保存する。 |
| `K5a` | 分割 | `HierarchicalIntAccum` | P3 | `SUM(INT64)` のタイル内部分和を G2 値域または `sadd` ガード付き `i64`/`i32` で累積し、タイル末に `Int128` 状態へ 1 回加算する。 | 重み積と全接頭和の非溢れを証明するか、溢れ検出時に未公開タイルを `Int128` で再実行する。末尾だけの拡幅は不可。 |
| `K5b` | 分割 | `ExactF64RegWindow` | P3 | `SUM`/`AVG(DOUBLE)` で固定指数窓 `[w0, w0+1]`（64-bit 指数幅）の 3-limb `<W x i64>` レジスタ累積器を置き、窓内正規数と `±0.0` を分岐なし累積してタイル末に `ExactF64Sum` へ 1 回反映する。窓外レーンのみ `TryAddBits` へ送る。 | タイル長 `≤ 1,024`（`1024 × 2^52 = 2^62 < INT64_MAX` で溢れ不能）。`kSeen` と `kNonNegativeZero` を別ビットで保持し、`-0.0`・`NaN`・`±Inf`・非正規数をビット厳密に保存する。`fast`/`reassoc`/`contract` 禁止。 |
| `K6` | 維持 | `WindowKernelSelect` | P3 | 累積・逆更新スライディング・Segment Tree・再集約、および単一巨大区画の並列レンジ評価を選ぶ。 | `ROWS`/`RANGE`/`GROUPS`、同順位、`EXCLUDE` を保存する。特殊値の有無だけを記録する `ExactF64Sum` は個数管理なしに逆更新しない。 |
| `K7` | 維持 | `HashAndRfDedup` | P3 | 同一 `HashSpec`（キー正規化・照合・NULL・関数・seed）のハッシュを `rf.apply`・区画化・`ht.probe`・`agg.upsert`・再分割間で共有する。 | `HashSpec` が異なれば共有不可。`Semi` の探索省略は全キー・残余なしの正確な存在判定（非近似）に限る。通常 `Anti` の NULL 行を誤棄却しない。 |
| `K8` | 新規 | `SurrogateDimId` | P1 | 結合ビルド側の低 NDV な `GROUP BY` 列を `Finalize` 時に `[0, D)` の密 ID（`u8/u16/u32`）へ写像し、バッチ副経路で渡して最終化時だけ元値を復元する（Wave F.2 `1ec0eba3`–`15af0035`, `c76f94bf`, `59ca58dc`: `WillTryCompactMode()` により非 compact 集約のみに制限。`CompactState` への密 ID 直接接続は将来課題）。 | `LEFT`/`FULL` の NULL 補完用に専用 ID `D` を予約する。列別照合・重複・L2 予算を検査する（`CompactState`・`lamb_agg`・`lamb_group_jit` を置き換えない）。 |
| `K9` | 新規 | `MaskedAggNormalize` | P2 | `SUM(CASE WHEN p THEN x ELSE 0 END)` / `COUNT(CASE WHEN p THEN 1 END)` / `COUNTIF(p)` / `agg(x) FILTER (WHERE p)` を遷移の `active_mask = m & is_true(p)` へ統一する。 | 全行 `p = false` でも `SUM(CASE ... ELSE 0 END)` は `0`（非 NULL）、`FILTER` は `NULL` となる差を `zero_on_false` フラグで厳密に区別する。空群、`x` の NULL、`ELSE` 側エラーを保存する。 |
| `K10` | 新規 | `MultiDistinctAggFuse` | P3 | 同一キー上の複数 `DISTINCT` 集約（狭値域はビットセット/密配列）を単一走査の共有区画・タグ付き重複排除へ統合する。 | NULL 除外、非 `DISTINCT` 集約との多重度分離、OOC 退避時の区画互換を保存する。 |
| `K11` | 新規 | `PhysicalGroupJoinFuse` | P1 | Cascades が決めた `Join → Reduce` で結合キー＝集約キーかつビルド側が常駐・一意（または統合可能）なとき、ビルド HT と集約状態スロットを 1 回の探索で更新する（Wave F.2 `f2b7548e`, `9b16a2bd`: `plan/` 無変更・`K8` バッチ ID 副経路再利用で実装済み。外部結合の複数 `NULL` ビルドキーと `DOUBLE` キーは fail-closed）。 | 結合順は変えない。`LEFT` の未一致行、`INNER` の未一致ビルド行除外、並列ワーカー間の状態所有（局所または区画所有）を保存する。ビルド保存型外部結合では `FilterOp` を禁止する。 |

### 4.4 軸 4 — Control, Mask & Speculation（順序・分岐/マスク・エラー確定・7 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `E3` | 維持 | `DataflowErrorAlgebra` | P3 | `(val, null, err)` をデータフロー伝播し、`SAFE_*`/`IFERROR`/`ISERROR`/`NULLIFERROR` をマスク演算化する。`PermissiveConj` では他項が正常に `FALSE`/`NULL` のレーンの `err` を消去する。 | `fatal` チャネル（OOM・過大・破損・取消）を捕捉しない。`Strict` では元の行・式順の最初のエラーを保存し、状態更新より先に確定する。 |
| `S1` | 維持 | `ColumnAwarePredOrder` | P3 | `C3`・`E11` 後の `(評価費 + 未復号列の追加復号費)` を、AND は `P(停止=FALSE)`、OR は `P(停止=TRUE)` で割った昇順に並べる。 | G4 で相互交換可能な区間のみ。NULL と相関を考慮し、停止確率ゼロは末尾に置く。 |
| `S2` | 維持 | `PredicateClustering` | P3 | 安価な純粋述語を SIMD クラスタにまとめ、太い列の読出し・`decode`・`ht.probe`・`call_builtin` の直前に空マスク検査（`Word64`/`Tile`）を置く。 | G4 の投機可能性と G5 の読出し安全範囲を確認する。 |
| `S3` | 維持 | `SelectionReprSelect` | P3 | 各境界で `Empty` / `All` / `Range` / `Bitmask(u64[])` / `RowList(u16/u32[])` / `RunWeighted` を選択率と後段特性から選ぶ。 | タイル内 `u16` 添字は `tile ≤ 65536` のみ。行順・重複度・末尾ビットを保存し、NULL と行選択を混同しない。 |
| `S4` | 維持 | `HybridIfConversion` | P3 | 軽い純粋腕は `select`、重い腕はマスク検査分岐、疎なら `RowList` 抽出、相関副問合せ・揮発呼出しは `active_mask` 領域呼出しに分割する。 | `select` の両腕は罠無害化済み（`sdiv`/`srem` 除数、シフト幅、`fptosi` 範囲）かつ無副作用であること。相関・揮発呼出しの回数と順序を保存する。 |
| `S5` | 維持 | `SpeculativeLoadSelect` | P3 | 密度とキャッシュライン当たり要素数から「一括連続ロード＋マスク」と「`gather`/選択ロード」を選ぶ。 | 非選択位置も初期化済み・範囲内の `Flat` に限る。末尾の越境を後続 `select` で隠さない。 |
| `S6` | 新規 | `ErrorBarrierSink` | P3 | 毎行の `CBr(failed)` を廃止し、純粋・再実行可能な区間で `active & lane_err` を `err_acc` へ OR 集約して `ErrorBarrier` をループ外（タイル末／不可逆更新直前）へ移し、単一出口ループにする。 | 失敗時は未公開出力を破棄し、当該タイルを厳密順で再生して最初のエラーを確定する。不可逆更新・外部副作用・`fatal` エラーを越えない。 |

### 4.5 軸 5 — Loop Structure & Schedule（融合・分割・反復階層・MLP・13 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `R5` | 維持 | `PhysicalPropsExploit` | P1 | 順序・一意性・区画を伝播し、隣接 `DISTINCT`・増分ソート・`StreamAgg`・再区画省略を選ぶ。 | キー接頭辞、方向、NULL 順、照合、同順位、単射性、区画数・`HashSpec`・所有範囲を照合する。局所順序を全体順序へ昇格しない。 |
| `L1` | 維持 | `VerticalFusion` | P4 | `DomainKind` に従い、同一パイプライン内の `Source → RF → Filter → Map → Probe(Subset) → Sink.Consume` を極大融合する。 | 状態公開・待機・ドメイン変更・再開位置・`ErrorBarrier` を消さない。 |
| `L2` | 維持 | `HorizontalFanoutFusion` | P4 | 同一ドメインの複数出力・複数集約引数・複数消費者を `L1` と共通の融合 DAG に統合する。 | 読者ごとのマスク、順序、背圧、効果の独立性を確認する。 |
| `L3` | 維持 | `RofFissionAndTwoPhase` | P4 | 極大融合 DAG を下記の 6 定量カット条件で **1-shot** に `KernelRegion` へ分割し、失敗し得る前段と不可逆更新を `ErrorBarrier` で 2 相分離する。 | 融合と分割を往復させない。更新自身が失敗し得る場合は未公開状態または順次処理を使う。 |
| `L4` | 維持 | `BudgetedLoopVersioning` | P4 | `dense_sel`/`all_nonnull`/`unit_weight`/`unchecked`/`aligned` をループ外へ unswitch し、直積 `2^k` を避けた「2+1 版」（最頻ホット／準ホット／一般版）に抑える。 | 全ガードをループ外で実測検査する。版数・生成時間・コード容量に予算を設け、ガード失敗側の一般版を必ず保持する。 |
| `L5a` | 分割 | `CacheAwareTileSizing` | P4 | 同時生存列・マスク・状態・スクラッチとコア当たり L1/L2・共有 LLC・並列度・grant から `Tile` 長を解析式で決定する。 | 64 の倍数（`Word64` 整列）。`K5b` の上限（1,024 行）等の累積器制約を含める。 |
| `L5b` | 分割 | `BoundaryPeelAndStripMine` | P4 | `BitUnpack`・非整列配列・SIMD 端数を先頭・整列安全本体・末尾に 3 分割し、`BitUnpack` をワード単位で展開する。 | 本体で範囲内ロードを保証し、語境界をまたぐ場合も末尾の実バイト長を厳守する。 |
| `L6` | 維持 | `AccInterleaveAndReplicate` | P4 | 依存鎖（`SUM`/`MIN`/`MAX`/ハッシュ/低 NDV `DenseArray`）を `K` 本の独立累積器・小状態複製に展開し、ループ外で 1 回併合する。 | 結合・交換律（G6）が必須。`DOUBLE` は `K5b` の整数 limb のみに適用し、生 `fadd` の再結合は禁止する。同一群衝突・空群・重み・メモリ増課金を扱う。 |
| `L7` | 維持 | `GroupPrefetchAndAmac` | P4 | 状態サイズに応じ、`≤ L2` は先読みなし、`L2..LLC` は Group Prefetch、`> LLC` かつ多段追跡・高衝突は AMAC（リング状態機械）を選ぶ。 | NULL と `rf.apply` 棄却後の生存行のみ対象にする。有効参照・寿命・出現順・重複・未完スロットの継続保存を保証する。 |
| `L9` | 新規 | `RegisterStatePromote` | P4 | `K2(Single, ng=0)`・`StreamAgg` の現在群・極小定数群の状態をループ内 SSA `phi` レジスタへ昇格する（入口 1 ロード・出口 1 ストア）。 | エラー・中断時は出口ストアを抑止し、未公開のまま安全に再生可能とする。 |
| `L10` | 新規 | `Word64MaskSkip` | P4 | 64 行単位で `active_word = vis & sel & ~null` を `u64` で保持し、全 0 スキップ／全 1 密パス／疎 `cttz`+`blsr` 列挙を切り替える。 | 末尾語は `(1ULL << rem) - 1` でマスクする。`cttz` の 0 入力をガードする。 |
| `L11` | 新規 | `HitMissSplit` | P4 | `agg.upsert`・`ht.insert`・`ExactF64Sum` 昇格で既存キーヒット（＋窓内更新）のみ融合ループ内で完結させ、新規・満杯・昇格・長大衝突は `miss_buf` へ退避し C++ Proxy で一括処理する。 | グループ初出順・エラー順が観測される場合は `miss` 位置までの確定接頭辞を管理し、二重更新しない。 |
| `L12` | 新規 | `PartitionWiseStageChain` | P1 | 同一 `HashSpec` で区画化された連続ブロッキング段を区画 `p` ごとに L2/LLC 常駐のまま連続実行し、`p` を解放してから `p+1` へ進む（Wave F `15a41ba5`, `f3e5b528`: IR・実行器・`R10` 解放・偏りフォールバックを実装済み。`PipelinePartitionChain` の lowering 接続フックは未完）。 | 全入力の区画封印（`kReady`）、偏り区画の分割・退避、全体出力順の非要求を確認する。 |

**`L3` の 6 定量カット条件**:

| # | カット境界 | 判定条件（`Estimate` / G5 / G6） | 境界表現（`S3`） |
|:---:|---|---|---|
| 1 | SIMD 連続域 ↔ ランダム参照域 | 下流が `ht.probe`/`agg.upsert`/`gather` かつ状態サイズ `> L2_per_core`、前段が SIMD 可 | `RowList`（`u16[]`）＋事前計算 `hash[]` |
| 2 | 急激な選択率低下 | 選択率 `σ < τ_compact`（初期値 `0.25`、実測校正）かつ後段が重い（極疎で `Word64` がほぼ全 0 なら `L10` で融合維持） | `Bitmask` → `RowList` 圧縮 |
| 3 | ドメイン拡大 `Expand(1:N)` | 非一意ビルド `Join`・`UNNEST`（継続カーソルが必要） | `(probe_idx, build_ref)` ペアの `Tile` バッファ |
| 4 | 外部呼出し・確定点 | タイル ABI `call_builtin`、相関副問合せ、不可逆更新直前の `ErrorBarrier` | `Bitmask` / `RowList` ＋引数スクラッチ |
| 5 | レジスタ圧・I-cache 超過 | 同時生存 `GPR > 12`（x86-64）/ `24`（AArch64）、`VEC > 12`（AVX2）/ `24`（AVX-512・NEON）、または推定命令数 `> I_budget` | 最小カット（`L14` で安価な式は再計算） |
| 6 | Hit/Miss 分離（`L11`） | `agg.upsert` の新規キー・リサイズ・`ExactF64Sum` 昇格 | `miss_buf`（`u16[]`、満杯・タイル末で C++ Proxy） |

### 4.6 軸 6 — Memory, Lifetime & Placement（配置・遅延・再利用・書込・8 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `R9` | 維持 | `RelationalLateMaterialize` | P1 | 太い非キー列の代わりに `RowRef` を選択・結合・Sort/TopN に通し、生存行だけ後段で `gather` する。 | スナップショット・`LayoutGeneration`・行対応・ピンを保持でき、再読費込みで有利な場合のみ。NULL 補完行には無効参照を使う。 |
| `R10` | 維持 | `StateLifetimeRelease` | P1 | 状態 DAG の最終読者完了直後に `release` を置き、`QueryMemoryGrant` を即時返却する。 | `kReady` は読者完了を意味しない。継続・共有・再読・非同期 I/O・取消を数え、最後の参照消滅後に一度だけ解放する。 |
| `C6` | 維持 | `SinkGcmLateAndPin` | P3 | GCM Schedule-Late。`decode`・`gather`・`Rle` 展開・所有コピーを全利用先を支配する最遅・最疎マスクへ移し、連続 `gather` を合成する。 | 借用スライスの `BufferPin` を最終利用まで保持する。退避・解放前に所有コピーを完了し、生ポインタを永続化しない。高価なランダム復号の複数利用は共有する。 |
| `L8a` | 分割 | `WorkerScratchColoring` | P4 | ROF 分割境界のスクラッチ・記述子・アリーナをワーカー常駐（ステージ寿命）で確保し、生存区間彩色で再利用する。 | 単独所有の最終利用時のみ in-place 上書きし、その際は G5 の `AliasSetId` を必ず統合する。常駐分を `QueryMemoryGrant` に課金する。 |
| `L8b` | 分割 | `SwcAndStorePolicy` | P4 | 基数区画へのランダム書込に宛先別 64 B Software Write Combining を挿入し、直後に再読しない巨大出力のみ NT-store を評価する。 | 宛先別局所バッファを課金し、`Yield`・退避・エラー・公開前に必ず排出する。NT-store は対象 CPU の完了順序（`sfence` 等）を保証して公開する。 |
| `L13` | 新規 | `DestPassingStyle` | P4 | カーネルから最終 `ColumnVector`（または `StringArena`）と `uint64_t` NULL ビットマップへ直接書き込み、中間コピーと `uint8_t` NULL 再パックを廃止する。パススルー列は `SelectionVector` ビュー参照を使う。 | 未公開バッファのみ直書きし、失敗時は論理長・アリーナ水位を公開せず巻き戻す。 |
| `L14` | 新規 | `RematVsMaterialize` | P4 | `L3` の分割境界でスクラッチ書込・読出費と再計算費を比較し、安価な純粋式は再計算する。 | G4 `can_duplicate` かつ無例外（または前段で成功証明済み）のみ。 |
| `R12` | 新規 | `AdaptivePreAggBypass` | P1 | 2 段 Radix `GroupAgg` で局所前段 HT のヒット率が低い（高 NDV）とき、局所 HT 挿入を迂回して直接 `swc.scatter` へ流す（L0 適応）。 | 既に局所 HT に入った部分状態を欠落なく同一区画へ排出する。偏り（ホットキー）発生時は局所小キャッシュを再有効化できること。 |

### 4.7 軸 7 — LLVM-IR Lowering Contract & Compile Policy（生成保証・コンパイル制御・9 規則）

| ID | 区分 | 規則名 | 主 Phase | 変換 | 前提・採用条件・反例 |
|---|:---:|---|:---:|---|---|
| `M1` | 維持 | `ExplicitSimdAndSafeOvf` | P5 | 密・マスク付き `KernelRegion` で明示固定長ベクトル（`<W x T>`）を生成し、`llvm.loop.vectorize.enable = false` を付与する。 | 幅・末尾・無効レーンを確認し、未証明の整数演算は溢れ検出を残す。ゼロ除算・`INT64_MIN / -1`・過大シフト・`fptosi` の危険オペランドを実行前に無害化する。AVX2 と NEON で同値を保つ。 |
| `M2` | 維持 | `AliasProvenanceAndAbi` | P5 | 記述子ロードをエントリで展開し、`internal`（`alwaysinline`、`noinline` なし）内側関数（多数時は `!alias.scope`/`!noalias`）へ直接ポインタを渡す。出力に `noalias`、入力に `readonly` を付け、インライン化で `!alias.scope`/`!noalias` メタデータへ降格して 7 引数以上のスタック渡しリロードを避ける（Tier A は先頭に `always-inline`、Tier D は非インラインのまま属性除去）。外部ヘルパは ORC `absoluteSymbols` の関数宣言＋`nounwind`/`memory(...)` で呼ぶ（`inttoptr` ゼロ）。 | 入力同士は重なり得るため `readonly` に留める（`noalias` は互いに素な出力のみ）。借用ポインタを保存する引数に `nocapture` を付けない。LLVM 版差（`nocapture` / `captures(none)`）は `expression/jit_runtime.hpp` に隔離する。ゼロ行・再利用・オフセットを確認する。 |
| `M3` | 維持 | `FactMetadataPoisonSafe` | P5 | G2・G5 の `Proven`/`Guard` 根拠付きで `nsw`/`nuw`/`inbounds`/`!range`/`align`/`nonnull`/`dereferenceable` を付与し、`i1` 述語を `i1` のまま保持する。 | ガードの支配と全対象レーンの成立が必要。再束縛・次バッチ更新されるバッファに `!invariant.load` を付けない。`ExactF64Sum`/`TwoSum`/一般 FP に `fast`/`reassoc`/`contract` を付けない。無効レーン由来の poison を分岐・ストア・`select` 条件へ漏らさない。 |
| `M4` | 維持 | `WidePrimitivesAndTileAbi` | P5 | `StringSlice` 先頭 8 B＋12 B 以下第 2 語比較、短文字列の広幅比較、`mask → RowList` 圧縮、`u64` NULL ビットマップ直出力、汎用タイル ABI `call_builtin`（`active_mask`＋列ビュー）を使う。 | 長さゼロを先に扱い、先頭・末尾ロードを範囲内に収める。`StringSlice` パディング比較は `U3` の全構築点監査後のみ。ビット走査のゼロ入力、出力余白、選択番号範囲、所有権を検査する。 |
| `M5` | 維持 | `TieredLeanLlvmPipeline` | P5 | 下表の Tier C0 / A / B / D で LLVM パス列と診断生成を使い分ける。無条件 `O3` を廃止する。 | 全版で最適化前後の `verifyModule` 成功を公開条件にする。CPU 機能・ABI・版を鍵に含め、継続参照消滅とコード解放後に予算を返す。 |
| `M6` | 新規 | `RegReturnHelperAbi` | P5 | 単一行 C ABI ヘルパの共有 `alloca` out-param を廃止し、16 B 構造体 `{i64, i64}` / `{ptr, i64}` をレジスタ返却する。アリーナ `cursor` は確保時のみインラインで巻き戻す。 | `ptrtoint`/`inttoptr` を避け、ポインタ返却ヘルパは `{ptr, i64}` を返す。 |
| `M7` | 新規 | `BranchWeightAndColdSplit` | P5 | `ErrorBarrier` 出口・`ExactF64Sum` 昇格・`miss_buf` 溢れ・ハッシュ衝突・`Guard` 失敗に `MD_prof`（`branch_weights`）と `cold` 配置を付与する。 | `Estimate` 由来の重みはコードキーを汚染しないよう粗いバケットのみ。LLVM 23 は `.ll` に `!prof` を合成するため発行検査は `.pre.ll` で行う。 |
| `M8` | 新規 | `CacheKeyAndBudget` | P5 | JIT キャッシュの容量配分を是正・統合し、キーに `ABI + CPU + Tier + 構造 + eq_group + 特化値 + ガード` を含め、`L4`/`E5` の版数上限と `ScopedReclaimHook` を一元管理する。 | 実行時ポインタをキー・IR に埋め込まない。構造ハッシュ衝突時も完全等価検証を行う。 |
| `R4b` | 分割 | `OltpAndJitCostGate` | P0 | 全ステージの入力 `upper_bound` が小さい（OLTP/点検索）とき重い OLAP パスと JIT を `O(1)` 短絡する。JIT 昇格は `残処理量 × 推定短縮 > 生成費` とし、キャッシュヒット時は即時利用する。 | 出力 `LIMIT` 単独で判定しない（`LIMIT 1` でも大量走査し得る）。 |

**`M5` のコンパイル Tier 構成**:

| Tier | 対象 | パス構成 |
|:---:|---|---|
| **C0** | 薄い制御ラッパ（旧 `JitBatchKernel` 等） | JIT せず C++ ループで直接実行する |
| **A** | `M1` で明示 SIMD 化した融合ステージ、および自動ベクトル化不要の単一行カーネル（例: 単一行 `EmitProbe`、旧 `JitProbe` は廃止） | 軽量パス列（`AlwaysInline → SROA → EarlyCSE → InstCombine → SimplifyCFG → LICM → GVN → DSE → ADCE → InstCombine → SimplifyCFG` を候補とし、`LoopVectorize`/`SLPVectorize` を除外。実パス列を記録する） |
| **B** | スカラー中心・自動ベクトル化委譲 | `OptimizationLevel::O2` |
| **D** | 診断・差分試験 | `M2`/`M3`/`M7` の任意属性・メタデータを全除去し、同じ領域から単一レーンで生成＋入口で入出力ポインタ非重複を実測検査する |

LLVM が後から推論した属性と発行者の主張を区別する。検証器の成功だけでは SQL 同値性や属性の真偽は決まらない。実生成した最適化前後の IR、ターゲット、機能、コマンド、機械語を保存し、AST、Tier D、本番版の値・NULL・最初のエラーを照合する。

## 5. 適用順、失効、停止性

[79](79-lambir-roadmap.md) の `W0–W5` および `Step 0–4`（統合 `Wave A–E`）は開発順である。実行時は次の 6 フェーズの順に処理する（主所属の合計 = 86）。

| Phase | 名称 | 主所属数 | 実行順・反復種別 |
|:---:|---|---:|---|
| **P0** | Import & Verify | 1 | `U1–U3` の前提確認、入出力・状態の検証、G6 を参照した初期 `G1–G5` 構築、`R4b`（OLTP/JIT `O(1)` 短絡） |
| **P1** | Tier R（関係 DAG） | 22 | 縮小不動点（`R1, R2, R3, R4a, R5, R6a, R6b`）→ 1-shot（`R11, R7a–d, R8a–d, R9, K8, K11, L12, R12`）→ 末尾 `R10`（依存変化時は `release` を再配置） |
| **P2** | Stage Formation & Canonicalize | 16 | `C1, E8, E1, K9, E10–E13, E7a–b, E9, C3–C5, C7, C8`（`C3`・`E11` を必ず `S1` より前に確定） |
| **P3** | Key/State, GVN & Control | 24 | `K1a–b, K2, K4, K5a–b, K6, K7, K10` → `E6` → `K3` → `E2a–b, E3, E4, E5` → `S1–S6` → **冪等クリーンアップ `E6 → C2 (GCM-Early) → C6 (GCM-Late)`** |
| **P4** | Tier L（Schedule & Memory） | 15 | `L1 + L2`（極大融合）→ `L3`（**1-shot** ROF 分割）→ `L14` → `L9, L11, L4, L5a–b, L6, L7, L10` → `L13, L8a–b` → **`G5` 再検証** |
| **P5** | Tier M（Codegen） | 8 | `M1–M4, M6–M8` → `verifyModule(pre)` → `M5`（Tier A/B/C0/D）→ `verifyModule(post)` → ORC |

フェーズ順の 4 つの不変条件:
1. **`C3`/`E11` を `S1` の前に固定**: 圧縮述語化・パターン分解後の実コスト（未復号列の追加復号費込み）で述語順を決める。
2. **GVN（`E6`）と配置（`C2`/`C6`）の分離**: `S1` による述語順変更で支配関係を壊さないよう、`S1–S6` の後に `E6 → C2 → C6` を走らせる。
3. **派生式の回収**: `K1b`/`K7`/`C3`/`E9` が生む新しい式・不変式を P3 末尾の `E6 → C2` で共有・外出しする。
4. **融合と分割の非振動と `G5` 再検証**: `L1`/`L2` → `L3` は 1-shot とし、`L8a` の in-place 再利用で統合された `AliasSetId` を `G5` 再検証後に `M2` が参照する。

**実行時の再入（L0 / L1a）**: JIT はタイル・公開境界で実行件数、選択率、使用量、退避を集約して返す。推定誤差と残作業の削減見込みが再生成費を上回る場合、実行器が完了・公開済みの入力を固定し、未実行の下流だけを新しい版として再計画する（[74 §4.12](74-lambir.md)）。部分観測は `Estimate` に留め、セッション内の有界 `CeFeedbackCache` も `kComplete` 観測のみを次回計画の費用推定に使う。再入回数と費用を制限し、旧継続と新しい状態配置を混用しない。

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

- 正規化は各版の対象ごとに一度だけ行う。縮小反復（P1 前半・`E1`/`E6`）は辞書式尺度 `(命令数, 生存出力列数, 検査付き命令数, 3VL ノード数)` が厳密に減る変換に限定する（上限 `kMaxIter = 8`）。単純な左右交換や定数特化はこの反復に入れない。
- ノードを増やす展開・選択規則は開始時に候補集合を固定した **1-shot** とし、処理済み印と追加量の上限を設ける。新設ノードから同じ展開を再帰生成しない。`G1–G5` は有限高さ格子（区間は widen で `⊤`）とする。上限で打ち切った場合は固定点到達と区別し、直前の検証済み版を維持してトレースに記録する。
- 変更ごとに規則 ID、適用・棄却理由、証明またはガード、失効と再解析、打切り、生成費を追跡する。[78](78-verification.md) の意味検証・並行性検証と [79](79-lambir-roadmap.md) の温間純実行・資源・正答ゲートを通して採用する。既存の個別コード量上限を維持し、全体の LOC 判定は移行完了時に行う。
