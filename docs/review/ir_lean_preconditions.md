# High IR から LLVM までの Lean 命題と実装の照合

[実行契約](../ir/73-execution-contract.md) に関係する 15 モジュールの 48 命題を対象とする。
以下の見出しは [TinylambOpt](../../lean/TinylambOpt) 以下のモジュール名で、各項目に前提を保証する処理、または適用範囲を記す。
Lean が検査したのはモデル上の定理である。C++ との対応はコードと回帰テストで確認した。
特に、反例の存在を示す命題は実装で避けるべき変換を示す。末尾の LLVM 断片の 2 命題は実機の IR に直接適用できない。

## Optimizer

### [GuaranteedPredicates](../../lean/TinylambOpt/Optimizer/GuaranteedPredicates.lean)

[HighProgram::EliminateRedundantFilters](../../executor/detail/high_program.cpp) と
[ScalarExpressionCacheKey](../../expression/scalar_utils.cpp) を照合した。

- `RemoveGoal` は入力で既に TRUE と判明した連言だけを取り除く。NULL や単にエラーが出なかった式は根拠にしない。
- `DuplicateGoal` は同じ行で同じ値かエラーを返すことが条件。連言を分解し、最初の出現と他の項の評価順を保ち、揮発性の式を除外する。
- `KeySoundGoal` では列を入力スロットに正規化し、型、文字列ドメイン、照合順序を含む構造を比較する。再束縛するパラメータや符号化できない式は事実にしない。回帰は `FilterFactsRequireStableTypedIdentity`。
- `PropagationGoal` では内部結合で両入力と ON の事実を使える。右入力の参照は `ShiftSlotExpr` で左の論理列数だけずらす。片側を出力する semi、anti、mark などでは左の事実だけを引き継ぐ。
- `NullExtensionCounterexampleGoal` が示す反例を避けるため、左右外部結合では保存側だけ、完全外部結合ではどちらの事実も引き継がない。

### [HighIrLiveness](../../lean/TinylambOpt/Optimizer/HighIrLiveness.lean)

[AnalyzeLiveness と Propagate](../../executor/detail/high_program.cpp) では入力の命令番号が利用者より小さいことを検査し、逆順に要求を集める。

- `SharedProducerGoal` は全利用辺の要求の和集合を生成側に渡す。個々の辺の要求は独立に保持する。
- `LastUseGoal` は後続の読み手が残っていない列だけを再利用できる。最後の利用位置と捕捉された入力を考慮する。
- `CheckedProjectionGoal` は除外対象が失敗しないことを要求する。単純な解決済み列参照だけを間引き、計算を含む場合は未使用の式も残す。

[回帰](../../executor/high_ir_test.cpp) は `SharedProducerUnionsDemandsWithoutWideningEitherEdge`、`LastUseDonatesOnlyAfterAllReadersFinish`、`UnusedCheckedExpressionStillRaisesError`。

### [SlotRebinding](../../lean/TinylambOpt/Optimizer/SlotRebinding.lean)

[BindOperands](../../executor/detail/high_program.cpp) から [PipelineLowering](../../executor/pipeline_lowering.cpp) まで、論理列番号と物理配置を区別する。

- `LookupGoal` は要求した列が配置に含まれることが条件。元のスキーマで列を解決し、`TargetSlot` で物理位置を求める。
- `ExpressionGoal` では全オペランドを要求に含め、解決できなければ入力を狭めない。並べ替えや同じ列の複数回の参照を保持する。
- `JoinGoal` は元の左入力幅で左右を分け、各側で独立に列を詰める。結合キーや非表示の順序キーも残す。回帰は `NestedJoinsRebindKeysAndPreserveHiddenOrdering`、`ComputedProjectionUsesNarrowJoinAcrossNullExtension`。

## Execution

### [JoinMultiplicityPropagation](../../lean/TinylambOpt/Execution/JoinMultiplicityPropagation.lean)

[HighRepeat](../../executor/detail/high_program.hpp) は値を使う側を記録する。
[PrepareMultiplicity](../../executor/detail/pipeline/ooc_hash_join_sink.cpp) では片側だけが必要な常駐内部結合に限定し、残余述語、NULL 安全比較、スピルがある場合は通常の列挙を使う。

- `CompositeGoal` は通常の等値比較が対象。NULL を除き、[TupleRowLayout](../../executor/detail/ooc/tuple_row_layout.cpp) とプローブの比較で同じ幅の全キーを照合する。ハッシュだけで一致としない。
- `FanoutGoal` は一致数だけ同じ可視行を繰り返す。隠れる構築側の一致列を確認し、重みを uint32 に収め、領域を確保できない場合は行を列挙する。外部結合の保存行も通常の列挙で残す。
- `HiddenUnmatchedGoal` の対象となる隠れた側の不一致行は、外部結合の通常処理で各行を NULL 拡張する。内部結合用の重み圧縮は適用しない。

回帰は `CompositeMultiplicityChecksEveryKeyComponent`、`WeightedReductionOwnsTransitionsAndPreservesJoinDuplicates`。

### [RepresentativeRows](../../lean/TinylambOpt/Execution/RepresentativeRows.lean)

[PipelineStateBatch](../../executor/detail/pipeline/pipeline_ir.hpp)、[CodegenBuilder::EmitGroupAgg](../../expression/jit.cpp) と [集約側](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) で位置の単位を合わせる。

- `AdvanceGoal` は正の重みを持つ代表行で 1、展開済みの入力で重み分だけ進む。展開済みの途中位置のゼロは新しい行の先頭にできない。
- `SuffixGoal` は完了した連続区間の直後から再開する。失敗した区間はその先頭からスカラ処理に渡す。
- `GatherGoal` は論理オフセットを適用してから選択ベクトルで物理行を取得する。値と NULL ビットには同じ添字を使う。元の列は物理行、計算済みの密な列は論理行、グループ ID と多重度はオフセット加算前のバッチ内位置で参照する。選択先の有効性はバッチの所有者が保証する。

回帰は `GroupStateGathersWithOffsetAndCommitsOnlySuccessfulRows`、`RepresentativeRowsAdvanceOnePositionAndCommitAtomically`。

### [WeightedAggregateTransition](../../lean/TinylambOpt/Execution/WeightedAggregateTransition.lean)

[集約の状態更新](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) と [CodegenBuilder::EmitGroupAgg](../../expression/jit.cpp) が対象。

- `CountGoal` では COUNT(*) は常に、COUNT(expr) は NULL 以外で重みを加える。加算前に上限を検査する。
- `ExtremeGoal` は正の重みを要求する。MIN/MAX は厳密に改善した場合だけ変更し、同値の符号付きゼロは元を保つ。JIT で扱えない NaN はスカラ処理へ戻す。
- `RunGoal` は同じ状態遷移を持つ隣接行だけをまとめる。グループ、評価済み入力の NULL と値を照合し、浮動小数点 SUM や AVG の入力を重みで乗算しない。回帰は `WeightedRowsComposeSelectionAndCommitWholeRuns`。

## JitSimd

### [LowStateWeightedArithmetic](../../lean/TinylambOpt/JitSimd/LowStateWeightedArithmetic.lean)

[CodegenBuilder::EmitGroupAgg](../../expression/jit.cpp) の生成コードと [スカラ処理](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) に同じ算術条件を課す。

- `PrefixGoal` は加数が一定の区間に限る。符号が混在する別の入力をまたいで終点だけを検査しない。
- `WidenGoal` は符号付き 64 ビットの和と入力を符号拡張し、32 ビットの重みをゼロ拡張して 128 ビットで積和を計算する。
- `CheckedRunGoal` では空の和を 0 とし、NULL なら元を保つ。積和を 64 ビットに切り詰めて符号拡張した値が元と一致するか検査する。
- `CountGuardGoal` は 0 から開始して非負の重みだけを加えるカウンタが対象。JIT は符号付き加算のオーバーフローを調べ、スカラ処理も上限からの残りを調べる。

### [LowStateCommit](../../lean/TinylambOpt/JitSimd/LowStateCommit.lean)

[CodegenBuilder::EmitGroupAgg](../../expression/jit.cpp) が全スロットの検査後に発行する書き込み と [AggregateRunGuard](../../executor/detail/pipeline/ooc_common.hpp) が境界になる。

- `SuccessGoal` は全スロットの計算と検査に成功したら更新を反映する。
- `FailureAtomicGoal` は再試行可能な失敗に適用する。全スロットの検査が終わるまでストアを発行しない。確定後のメモリ確保失敗は SIZE_MAX を返し、クエリを中止する。
- `ResumeGoal` は重み付き更新が展開時と一致する区間に限り、完了位置を返す。失敗区間を除いた接頭部は再実行しない。
- `ErrorOrderCounterexampleGoal` は区間末の COUNT の失敗が途中の SUM の失敗を隠し得ることを示す。スカラ側で最初に失敗する行、次にスロット順、同じスロットでは COUNT、SUM の順に判定する。

回帰は `CounterOverflowLeavesAllStateUntouched`、`WeightedGuardsRespectFirstRowAndSlotOrder`。

### [LazyExactSum](../../lean/TinylambOpt/JitSimd/LazyExactSum.lean)

[ExactF64Sum](../../expression/exact_sum.cpp)、[グループ集約](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) と [JIT](../../expression/jit.cpp) が対象。定理の入力は binary64 への変換後で、数学上のゼロは正負を区別しない。

- `InlineGoal` は最近接偶数丸め、非正規数の保持、個別の加減算を仮定する。`CanUseTwoSum` は実行スレッドの設定を調べる。JIT は条件を満たさなければ最初の更新前に戻る。スカラ側も同じ条件で有限な候補と誤差ゼロを検査する。
- `PromotionGoal` は拒否した和を使わず元の値と入力を 1 回ずつ累積する。部分状態の結合でも同じ規則を使う。最終丸めで非正規数と無限大になる場合は実行環境による再丸めを避ける。
- `ExceptionalGoal` は空状態の最初の値も含めて NaN と無限大をインライン状態に入れない。`TryAddBits` が特殊値の種別を記録する。

回帰は `InlineUpdatesRequireExactArithmeticAndLeaveStateOnRejection`、`LazySumChecksWorkerEnvironmentBeforeCommit`、`ScalarFallbackRoundsAtBothBinary64Boundaries`。

### [LowProgramSsa](../../lean/TinylambOpt/JitSimd/LowProgramSsa.lean)

モジュール名には旧実装の名前が残る。本番の [ValidateBytecode と CodegenBuilder::EmitScalar](../../expression/jit.cpp) でも、Lean のスタック単位の合流を各スロットの選択として実装する。以下は抽象モデルと C++ 側の前提の対応であり、LLVM の最適化や将来のステージ SSA 全体を証明するものではない。

- `MergeGoal` は各合流先でスタック深度の一致を検査する。分岐元のマスクを taken と fallthrough に分割するため、行ごとに有効な到着辺は高々 1 本になる。
- `DominanceGoal` は空スタックから前方にだけ進み、既に生成した値を参照する。モデルの命令番号に対応する本番の参照は LLVM の値である。定数スロットの添字には引き続き 32 ビットの上限がある。
- `LoweringGoal` はオペランド、分岐先、スタック操作を検査し、活性マスクの下でエラーを観測する。出口は値 1 個だけとし、NULL 以外は宣言した結果型と一致させる。
- `MixedSelectGoal` は整数と DOUBLE の合流で整数を変換し、選んだ辺の NULL フラグを保持する。回帰は `ScalarMergesNullabilityAndMasksInactiveOverflow`、`RejectsMismatchedResultLaneAfterMerge`。

### [EffectAwareDce](../../lean/TinylambOpt/JitSimd/EffectAwareDce.lean)

- `ClosureGoal` は旧 `LowProgram` の逆向き依存解析を対象とする。命令番号を維持したまま結果と副作用から依存をたどるモデルの証明として保存する。現行の本番経路にはこの解析はない。
- `PreservationGoal` は失敗し得る演算と厳密な真偽判定を残す。値を pop した後も有効行のエラーは残り、無効行では発生しない。本番の `EmitScalar` は演算ごとに有効なエラーを行のエラー出力に接続する。回帰は `PoppedOverflowRemainsLive`、`ScalarThreeWayMergeKeepsOnlyActivePoppedErrors`。

### [ZoneMapOverflow](../../lean/TinylambOpt/JitSimd/ZoneMapOverflow.lean)

[ProveOverflowFree](../../expression/jit.cpp) は呼び出しごとの列境界と定数を使う。
[Selection](../../executor/selection.cpp) と [Projection](../../executor/projection.cpp) が与える min/max が全有効値を覆うこと、NULL 情報と列の長さが正しいことが前提である。
生ポインタを受け取る JIT API は各値を再走査しない。

- `MergeGoal` は両辺の値域を包含する区間を取り、NULL の可能性を合併する。
- `PackedGoal` はビット幅が 63 未満で、基準値と最大コードの和を広い型で検査できる場合だけ圧縮形式から範囲を得る。読み出すコードは幅に制限される。
- `ModGoal` は除数 0 と INT64_MIN % -1 を除外し、除数の絶対値の上限と被除数の符号から `ModInterval` で剰余を囲う。定数除算と剰余では、絶対値と逆数の両方が除数から再計算した値に一致することを検査する。回帰は `RejectsInconsistentConstantDivisorBounds`。
- `UncheckedGoal` は全入力が区間内にあり、全演算を証明できた場合だけ `PrepareBranchlessExec` が検査なしの版を選ぶ。未対応の演算や不十分な境界では検査を残す。

回帰は `JitFrontiersRelationalDeadEdgePrefixEnvelopeAndPackedKeys`、`BranchlessCompressedForBitPackAllWidthsAndConstant`。

### [LowProbeRefinement](../../lean/TinylambOpt/JitSimd/LowProbeRefinement.lean)

[CodegenBuilder::EmitProbe](../../expression/jit.cpp) は [LowProbe](../../expression/state_ir.hpp) で指定されたレイアウトに合わせて探索ループを生成する。`JitProbe` は呼び出しごとに有効な配列を所有者から受け取る。

- `PackedGoal` は同じキー幅と NULL マスクを要求する、廃止済みパック済みグループ探索レイアウト向けの証明であり、現在の `EmitProbe` には適用していない。通常の集約で使う `kGroupId` は NULL のワードを 0 にそろえて比較する。
- `BytesGoal` はアリーナの範囲内のスライスが条件。所有者がオフセットと長さを管理し、JIT は長さの一致後に全バイトを比較する。長さ 0 なら参照しない。
- `MaskGoal` は 2 のべき乗のバケット数に対し、個数から 1 を引いたマスクを使う。任意のマスクを渡す呼び出しは対象外。
- `LookupGoal` は同じキーに同じハッシュを使い、衝突時はキー本体を照合する。空き、完全一致、または一周で止まる。グループ ID とキー領域の有効性は所有者の責務。

回帰は `Step0ProbeBatchPrefetchAndWideByteCompareBoundaries`、`ByteProbeUsesLengthAndEmbeddedZeros`、`HashProbeWrapsAndResolvesNullAndKeyCollisions`、`FullProbeStopsAfterOneCycleWithoutWriting`。

### [LowControlRefinement](../../lean/TinylambOpt/JitSimd/LowControlRefinement.lean)

- `TraceGoal` は廃止した LowControl の分岐と有限ステップの観測を扱う。現在の [JitBatchKernel](../../expression/jit_batch.hpp) の C++ 直接実行（Tier C0）にはこの証明を適用していない。フレームの再束縛、選択分岐、空出力、エラー停止は [JitTest](../../expression/jit_test.cpp) の `BatchSelectionBranchesAndRebindsFrames` と `BatchLoopYieldsAfterEmptyPublicationAndAbortsOnError` で検査する。

### [EmittedIrValidation](../../lean/TinylambOpt/JitSimd/EmittedIrValidation.lean)

- `DecodeGoal` のデコーダは Lean の `Fragment.rangeLoad` を受理し、範囲外の命令を拒否する。符号付き 64 ビットの入力、長さと基底アドレスが一致するマスク付き読み出しを仮定する。実際の [InRangeU](../../expression/jit_runtime.hpp) はラップ減算と符号なし比較を生成し、列の読み出しは別に生成する。従ってこの断片の読み出しアドレスに関する証明は実際の生成物に適用しない。
- `CoverageGoal` が示す受理可能性は同じ Lean 断片の全有効パラメータに限る。実装には生成した LLVM モジュールをこの断片に復号する処理がない。`llvm::verifyModule` は LLVM の構造を検査する。外部最適化を含む意味保存の保証はここには含まれない。

[生成コードの回帰](../../expression/jit_test.cpp) は `BranchlessWrapsInt64MinWithoutPoisonAndRejectsDoubleInRange`、`BranchlessParameterizesInRangeDivAndModConstants`。
