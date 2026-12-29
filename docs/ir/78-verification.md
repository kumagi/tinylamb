# 78. LambIR の検証契約

[73 の実行契約](73-execution-contract.md)と [74 の設計](74-lambir.md)に従い、
[77 の各規則](77-optimization-rules.md)を [79 のロードマップ](79-lambir-roadmap.md)
で採用する条件を定める。[76 の提案](76-lambir-proposal.md)に由来する候補にも同じ条件を適用する。
以下の ID は検証義務を表す。既存の検査で確認できた範囲は §2 と §4 に明記する。

## 1. 変更ごとに残す証拠

- 規則 ID、適用箇所、成立条件、条件を供給する解析と失効条件、変換前後の観測結果、拒否時の動作を記録する。
  カーディナリティの推定値から意味上の保証を導かない。不明なら正規経路で変換を見送る。
- SQL の意味に関わる変換には Lean の定理、並行プロトコルの変更には TLA+ のモデルと TLC の検査を必須とする。
  両方に関わる場合は両方を要求する。下表にない規則も同様に義務を追加する。
  既存定理を使う場合は C++ の分岐ごとに仮定を満たす根拠を示す。
- 適用例と、仮定を一つ外して差が出る反例を同じ変更に含める。C++ では実際に規則が発火・棄却されたことを確認する。
  証明の対象外に残る ABI、メモリ所有権、実装との対応は構造検査と実行テストで補う。
- W0 で既存契約と検査基盤を修復する。W1 の解析と関係変換、W2 の SSA 化と VM 撤去、
  W3 の演算子、W4 の LLVM・符号化・メモリ、W5 の並列化・再最適化は、
  それぞれ最初に使う時点までに依存する義務を満たす。後続段階の番号を理由に検証を繰り越さない。

### W2.3 の式移行を検査する範囲

[CheckScalarStage](../../expression/differential_test.cpp) は、整数の算術・シフト・XOR、DOUBLE の四則演算、整数・DOUBLE・日付・文字列の比較とその否定、三値論理と短絡エラーの AND・OR、LIKE・NOT LIKE、BOOL 変換、日付演算、CASE・IN の既存の試験入力で LambIR の束縛を必須とする。述語なら選択と射影の命令とリテラルを照合する。正常な行は逆順にして先頭を再訪し、NULL を含めて AST と照合する。失敗する各行は正常な行の後に置き、別の失敗が続く場合も先頭のエラーとメッセージを照合する。LLVM 有効時にはコンパイル成功と呼出しを確認する。エラー時の通常評価への戻りは許容する。この入力集合での一致は未移行式や全入力の証明にはならない。

[BatchExpression](../../executor/detail/batch_expression.cpp) が有効な構成では、元の束縛とワーカー複製の両方で `UsesStage()` を要求する。射影は通常評価と初回からの JIT 昇格を別のワーカーで検査し、呼出し回数を照合する。述語は [CheckPredicateConsumers](../../expression/differential_test.cpp) が単一行、左右の行ペア、独立した選択ベクトルを持つ左右のチャンクで判定する。判定不能による AST への委譲は失敗とし、NULL はフィルタで不通過、エラーは最初の種別とメッセージまで照合する。バッチ束縛を無効にした構成では直接ステージの検査を維持する。

## 2. W0 で修復する Lean の検査

`434b43404` の監査では Lean 4.36.0 で 224 モジュールをビルドし、
`CheckProofs` の検査対象は 16,018 宣言、`native_decide` 依存は 0、
`bv_decide` 依存は 20/20 だった。命題を定義しただけの宣言も含むため、この総数から証明済みの割合は算出できない。

| ID | 完了条件 |
|---|---|
| LG-1 | 定理と命題定義を分けて集計し、定理のない 4 ファイルの 100 件の Goal に証明、利用元、または未解決の理由を紐付ける。未解決の Goal で規則を有効化しない。 |
| LG-2 | 依存宣言単位の上限 20 を維持し、新規の `bv_decide` 依存を増やさない。呼出箇所と import 数は別に集計する。 |
| LG-3 | 未 import ファイル、カテゴリ間の依存違反、`sorry`、`admit`、許可外の公理、`unsafe`、再帰制限解除の混入を負例で検出する。共通定義は依存元双方が参照可能な層に置く。 |
| LG-4 | 監査時に切れていた C++ 38 ファイルの Lean 参照 73 件を再照合する。現行パスと宣言名、前提一覧、実装の検査箇所を対応させ、移動・削除による参照切れを検出する。 |
| LG-5 | LN-14 を先行させる。旧 64 bit 逐次検査と現行仕様を区別し、旧仕様固有の結論は現行の根拠から外す。任意幅の範囲補題、部分和が収まる場合の十分条件、拡幅恒等式は仮定を明示して再利用する。 |

`lean/` で `lake build CheckProofs && lake env lean CheckProofs.lean` を実行し、
リポジトリ直下で `python3 lean/scripts/check_unimported_proofs.py` も通す。モデルの仮定に結論と同値な命題を置かず、前提を満たす具体例も示す。

### W0 の修復記録（2026-12-21）

- `9fd73730` と `44320b78` で検査対象は 226 モジュール、定理 14,801、命題定義 1,273。追加証明 `400c8866` 後は定理 14,856、命題定義 1,274。未解決の 100 件を理由付きで追跡する。未解決名を一覧から一つ消した場合と `bv_decide` の上限を 19 にした場合に検査の失敗を確認した。
- LN-14 の `permute_partials` と `share_transition` は、マスク適用後の部分状態が多重度込みで同じなら、結合順と状態を所有する出力によらず SUM と AVG の確定結果を保つことを示す。件数制限と型検査は別途必要。[IntegerSumAndAverageShareOnlyTheTransition](../../executor/detail/pipeline/pipeline_p3a_test.cpp) で出力順、部分和の相殺、最終オーバーフロー、全 NULL、2 ワーカーと強制退避を検査する。
- [WideIntegerAggregate](../../lean/TinylambOpt/Execution/WideIntegerAggregate.lean) で重み付き整数の範囲、部分状態の併合、最終 SUM と AVG の分離、正規化した商の最近接偶数丸めを検証した。`400c8866` で非ゼロの有効な状態について、ビット幅からの初期スケール選択、シフト後の幅、調整前後の比、半 ULP 以内と同距離時の偶数選択、結果の正常な binary64 表現可能性まで証明した。全呼出元での前提の成立、C++ との自動対応、`bit_width`・`ldexp` 自体の実装は証明の範囲外。別途、符号付き分子・正の件数 20 万組を Python の Fraction からの変換と照合した。
- `962250e0` の `python3 scripts/check_lean_refs.py` は C++ からのファイル参照 73 件（`3faed917` 後は 74 件）と併記した宣言名を検査する。削除された証明は未カバーと記した。各 C++ 分岐が定理の仮定をすべて満たすかは個別にレビューする。

### LN-14 の前提と実装上の確認箇所

`Valid` は非 NULL 件数 n が 0 以上 2^63 未満で、分子が −2^63 × n 以上 (2^63 − 1) × n 以下であることを要求する。以下は符号付き INT64 のみを入力とする場合に限る。DOUBLE、NUMERIC との混在や明示 CAST には適用しない。

| 定理 | 実装と照合する条件 |
|---|---|
| `run_valid`、`merge_valid`、`fits`、`merge_bits` | 入力の重みが非負で、併合後の件数も上限内にあること。部分和は拡幅して加算する。[通常集約](../../executor/detail/aggregate_accumulator.cpp) の AVG は件数 0 で NULL を返す。[compact 集約](../../executor/detail/pipeline/ooc_group_agg_sink.cpp) の `SlotAverage` は呼出側で空の群を分離する。JIT、退避からの復元を含む全更新箇所の件数上限は別に監査する。 |
| `exclude_multiplicity` | [通常窓](../../executor/detail/window_eval.cpp) と [退避窓の極値](../../executor/detail/pipeline/ooc_window_sink.cpp) が共用する `WindowFramePieces` の EXCLUDE で現在位置を含む除外区間を仮定し、左右の区間と TIES で残す現在行の寄与回数が各位置で 0 または 1 になり、行単位の除外条件と一致することを示す。同順位境界の算出と各区間の集約値は前提。[窓の試験](../../executor/window_coeval_test.cpp) では部分的な同順位と除外前の SUM の範囲超過を検査する。 |
| `evict_bits` | [TryComputeSlidingFrame](../../executor/detail/window_eval.cpp) は区画長を INT64_MAX 以下に制限し、符号付き整数を確認する。重なる ROWS・RANGE・GROUPS フレームで境界が後退しないとき、古い行を一度だけ除き、NULL は無視する。残りが有効な部分集合なら Int128 の減算は INT64_MIN でも正確。非連続なら作り直す。[退避窓](../../executor/detail/pipeline/ooc_window_sink.cpp) の SUM・AVG でも符号付き整数の区画を確認してから除去する。 |
| `prefix_valid`、`evict_prefix_bits` | [WideIntegerAggregate](../../lean/TinylambOpt/Execution/WideIntegerAggregate.lean) は残る部分の状態が有効で、除去する非 NULL 行と合わせた件数が 2^63 未満なら、各中間状態が有効であり、64 ビットの各値を符号拡張して順に引くと残りの総和と件数に戻ることを示す。窓の境界、NULL の選別、読み取り位置の一致は前提。[退避の試験](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) で同順位、INT64_MIN、空の窓と除去後の SUM のオーバーフローを検査する。 |
| `initial_scale`、`ratio`、`finalize` | [FinalizeInt128Avg](../../executor/detail/expression_eval.cpp) には正の件数を渡す。分子 0 は直接 0.0 を返す。非ゼロでは絶対値に対して商と余りから丸め、最後に符号を戻す。 |

`3faed917` 後の Lean 検査は定理 14,862、命題定義 1,274。`evict_bits` は除いた行の所属を前提とするため、フレーム端の計算は C++ の回帰試験でも検査する。

### W3.3 の退避した区間木

[SpilledExtrema.query_extrema](../../lean/TinylambOpt/Execution/SlidingWindowRetraction.lean) は、不変な NULL 許容整数列の半開区間を両端と 64 要素単位の内部に分け、親の要約を使った再帰的な照会が直接走査と一致することを示す。[mergeExt_assoc・mergeExt_comm・mergeExt_empty](../../lean/TinylambOpt/Execution/DictionarySlicesAndExtrema.lean) で、右端を先に読む順序と未使用スロットを NULL で埋める処理を正当化する。DATE は整数の日数として扱う。区間が列内に収まり、オフセットを表現でき、読み取りが成功することが前提。フレームの決定、バイト配置、I/O 障害は証明の対象外。

[SpilledWindowExtremaAcrossWideFrames](../../executor/detail/pipeline/pipeline_p3b_test.cpp) は 96 KiB の予算で 4,099 行を扱う。ROWS と RANGE の版は変更前にフレーム幅で `kMemoryLimitExceeded` となった。変更後は ROWS・RANGE・GROUPS と除外なし・CURRENT ROW・GROUP・TIES の 12 通りで、同順位、空・全 NULL、重複する極値、INT64 の両端と DATE、64 ブロックの境界、出力順を各行の直接走査と照合する。

## 3. Lean の証明義務

各行の対象はモデル内で示す性質と、実装で照合すべき境界条件を併記したもの。
演算の等価性には NULL、エラー、評価の要否、観測可能な順序を含める。

| ID | 証明する性質 | 境界条件・反例 |
|---|---|---|
| LN-01 | 三値論理から真のみ・偽のみの判定への簡約は、NOT で要求を反転し、AND/OR で必要な値を保つ。 | UNKNOWN を NOT の内側で FALSE に潰す例、IS NULL と射影で三値が必要な例。 |
| LN-02 | ExactF64Sum の格子上の値、桁上がり、拡張、結合、最終丸め、特殊値フラグを実表現に対応させる。 | ±0、非正規数、相殺、NaN、無限大、有限値からの溢れ、空入力。 |
| LN-03 | 行ドメインの filter、expand、repeat、perm の合成が lane の参照先と重複度を保つ。snapshot と layout の世代を照合する。 | 既存の LambDomain は layout を比較する。物理バイト列の復号との対応、失効後の参照拒否を追加検証する。 |
| LN-04 | 区間、stride、既知ビット、NULL、浮動小数、等価類、評価頻度の各事実が実値を包摂し、合流・再束縛後も成立する。 | 外部結合での NULL 追加、異なる辞書・世代の合流、統計だけからの範囲断定。 |
| LN-05 | 列・集約の除去、述語移動、結合の縮約は行の多重集合と必要な評価を保つ。 | HAVING と最終射影の失敗、DISTINCT の両側に出力列が残る結合の安易な半結合化。 |
| LN-06 | 単調関数の逆像で境界の開閉、負倍率、丸め、日時の区間、溢れ時の評価を保つ。 | 負数の切捨てとゼロ方向丸め、時刻境界、乗算自体が失敗する行。 |
| LN-07 | 規則群ごとに正規形と整礎な減少量を定め、再投入を含めて停止を示す。 | オペランド交換では項数が減らず、式展開では幅が増え得る。向きの固定、段階の単方向化、有限予算の消費を検査する。 |
| LN-08 | SSA 化と複数出力の共有で論理上の評価要求集合、先頭エラー、捕捉範囲、状態確定点を保つ。 | CASE、短絡、SAFE、非選択 lane、複数出力で要求が異なる式。実行基盤の致命的失敗を捕捉しない。 |
| LN-09 | 符号付き・符号なし乗算の上位ビット検査で狭幅化と積の一致を示し、有効 lane のみ失敗を集約する。 | −2³¹ とその直下、符号拡張、無効 lane のみの溢れ。 |
| LN-10 | 浮動小数の高速判定と再確認の合成を参照実装に一致させる。LLVM の範囲・非重複フラグごとに poison が観測されないことを示す。 | 入力が既に無限大の場合、シフト幅、末尾 lane の範囲外演算。 |
| LN-11 | TwoSum と厳密累積への昇格が LN-02 の値とフラグを保つ条件を示す。 | 再結合、積和融合、符号付きゼロの消失、途中溢れ。 |
| LN-12 | 選択表現の変換、ビット走査、圧縮書込が選択順、件数、出力境界を保つ。 | 空・全選択・端数ワード、余分なベクトル幅の書込先を確保できない場合。 |
| LN-13 | 縦・横のループ融合、分割、段階間の一時保存で依存、別名、評価順と確定済みの出力を保つ。 | 入出力の重なり、途中で失敗する二つの式、再開による二重書込。 |
| LN-14 | INT64 の SUM は Int128 に拡幅してから加算・結合し、件数と積から中間幅の安全性を示し、最終変換で検査する。AVG は分子の保持と除算を別に示す。 | 下記の W0 回帰例に加え、全 NULL、空、部分集約、並列結合順、spill 後の再結合。 |
| LN-15 | ALP の実際の binary64 復号順で単調性と閾値探索の同値性を示し、例外値を復元する。 | 丸めで同値になる隣接コード、例外パッチ、境界の直前・直後。 |
| LN-16 | 辞書変換、LUT 合成と再符号化で照合順序と NULL を保ち、参照されたコードに限り評価エラーを報告する。 | 未使用の不正値、異なる辞書 ID、`und:ci` で等しい異表記。 |
| LN-17 | 固定幅復号は開始ビットの剰余から必要な読取長を導き、両ビット順で値と境界を保つ。 | バイト境界から詰めた幅 57・58・60 は最大 8 バイト、59・61・62・63 は位置により 9 バイト。最終要素も検査する。 |
| LN-18 | prefix sum の予約区間が重複・欠落・溢れなく出力を覆い、SWC 排出と AMAC の残件処理が多重度と要求順を保つ。 | 空バケット、偏り、端数、yield と再開、宛先変更。並行時の所有権は TL-02・05 で補う。 |

### W1.1 の先行検証　前方解析の失効

[incremental_rows](../../lean/TinylambOpt/Execution/LambDomain.lean) は、依存先がすべて先行し、失効が全利用先へ伝わり、未変更の命令が同じ規則と入力情報を使うなら、再利用と再計算を混ぜた結果が全件再計算と一致することを示す。依存情報には入力から参照する統計も含める。この証明は C++ の失効範囲の実装を前提とする。[HighProgramTest](../../executor/high_ir_test.cpp) の `IncrementalRowsJoinPendingChangesAtSharedUsers` と `ForwardAndBackwardShrinksCommitOneRevision` で、複数回の付け替え、共有辺、変更拒否、R3 と R7b（旧 R7）の同時適用について全件再計算との一致と再計算数を比較する。

### R4a（旧 R4）の最大 1 行の入力

[sort_at_most_one と keep_first_at_most_one](../../lean/TinylambOpt/Execution/DistinctOnTop1.lean) は長さ 0 または 1 のリストで、並べ替えと正規化キーごとの初出の選択が入力と一致することを証明する。比較には反射性を含む正しい等値判定が必要である。キー評価の成功、上限、先行する観測可能な評価の維持、OFFSET と LIMIT の条件は [C++ の適用判定](73-execution-contract.md) に残る。Lean の全体検証は 16,281 宣言を監査し、226 モジュールの静的検査と 4 件の試験を通過した。

### R5 の順序付き DISTINCT

[ordered_distinct_run_head](../../lean/TinylambOpt/Execution/DistinctOnTop1.lean) は、正規化後の接頭辞キーで入力の各行対が順序を満たし、比較関係が反対称で、出力が入力の部分列であると仮定する。出力が同じ順序を保つことと、その出力で先頭または直前と異なるキーの行だけを選べばキーごとの初出を得ることを示した。

退避時の入力位置の復元は [OocDistinctSink](../../executor/detail/pipeline/ooc_sort_distinct_sink.cpp)、キーの照合と共有境界の判定は [AnalyzeOrder](../../executor/detail/high_program.cpp) の責務である。SQL の NULL・照合・比較の正規化と C++ の実装自体は定理の前提に残る。[OrderedDistinctKeepsItsPrefixAcrossSpill](../../executor/high_ir_test.cpp) は通常と強制退避の実行を検査する。Lean 全体検証は 16,277 宣言の監査、226 モジュールの静的検査とスクリプト試験 4 件を通過した。PaxChunk の未参照 Goal 100 件は別途残る。

### R3 と R7b（旧 R7）の合成

[prior_gt_implies_weaker と prior_gt_disjoint_lt](../../lean/TinylambOpt/Optimizer/AvgMinMaxHavingDistinct.lean) は、先行する `x > lo` を通った NULL 許容整数に対し、弱い下限の成立と `hi ≤ lo + 1` のときの `x < hi` の不成立を示す。後者は先行エラーも保存する。数学的整数と純粋な比較を仮定する。全比較方向、機械整数への変換、型と効果の検査は証明の範囲外。[OnlyAcceptedIntegerBoundsCanEliminateLaterFilters](../../executor/high_ir_test.cpp) で端点、異なる型・列、NULL、入力変更を検査する。

[total_map_demand](../../lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean) は決定的で全入力に値を返す射影について、ソート出力に OFFSET と LIMIT の合計を適用してから射影しても結果が変わらないことを示す。`partial_map_counterexample` は末尾の失敗を消す反例。[SortDemandRequiresDiscardableBoundMapExpressions](../../executor/high_ir_test.cpp) は比較・NULL 判定の許可と、除算・乱数・パラメータ依存の拒否を照合する。

[discharged_filter_demand](../../lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean) は、ソート済みの各行で全条件が成立するなら、フィルタ後の OFFSET と LIMIT が、先頭の OFFSET + LIMIT 行から OFFSET 行を除いた結果に等しいことを示す。`residual_demand_counterexample` は先頭行が残余条件で除外される反例。条件の評価を省略してよいことは R3 側で検査する。[HighProgramTest](../../executor/high_ir_test.cpp) の `SortDemandPreservesBothOffsetsAcrossSpill` と `SortDemandStopsAtResidualAfterDuplicateRemoval` で、ソート両側の重複述語、二つのオフセット、強制退避と残余条件を検査する。さらに同じテスト群の `RewiringSortInputInvalidatesPredicateAndPrefixProofs` は、ソート入力が先行フィルタを迂回するように辺を張り替える。全削除・一部削除の両方で元の述語が復元され、古い上限が消えること、明示的な述語の置換が失われないことを検査する。

[shared_prefix_demand と shared_slice_demand](../../lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean) は、全読者が同じ順序の列を読み、各読者の OFFSET + LIMIT が要求一覧に含まれるとき、最大の要求まで残せば全読者の結果が変わらないことを示す。`smaller_shared_demand_counterexample` は小さい側で切ると行が失われる例を一般化した。[SharedSortNeedsEveryReadersPrefixAndRestoresOnEdit](../../executor/high_ir_test.cpp) は利用者の順序の入れ替えと、編集後に全件を要求する辺が増えたときの再解析を検査する。

[union_all_prefix_demand と union_all_slice_demand](../../lean/TinylambOpt/Execution/BoundedHeapTopNMerge.lean) は、任意個の入力を順に連結するとき、各入力を同じ必要件数まで切っても全体の接頭辞が変わらないことを示す。`union_distinct_demand_counterexample` は重複排除への拡張を否定する。[ConcatSortDemandKeepsOffsetsAndRejectsOtherSets](../../executor/high_ir_test.cpp) は枝と連結後の OFFSET、後続入力からの実出力、重複排除・整列マージ・異なる列型での停止を検査する。

### G2 の先行検証　集合演算と結合の行数

[drain_existence_slices](../../lean/TinylambOpt/Optimizer/SetJoinAndScalarRewrites.lean) は、左ビルドの SEMI・ANTI について、一つの区画内で構築行を任意の順に分割し、各分割で探索バッチの一致を OR してから出力すると、通常の存在判定と多重集合が一致することを示す。比較は純粋で必ず値を返し、SQL の TRUE だけが一致する。各分割でその区画の探索入力をすべて読み終えることが前提。ハッシュによる区画の振り分け、並列時の可視性、入出力失敗の扱いは証明に含めない。[左ビルドの実行試験](../../executor/high_ir_test.cpp) では通常時と強制退避時に、重複キーを持つ異なる左行と NULL を照合する。

[RowBounds](../../lean/TinylambOpt/Optimizer/SetJoinAndScalarRewrites.lean) では、入力列の連結の長さ、出現数の最小値と減算、重複除去、各同値類または左行の上限を合計するときの単調性を証明する。SQL の同値類の構成と各結合の出力契約は前提に置く。[HighProgramTest](../../executor/high_ir_test.cpp) の `SetBoundsCountEdgesAndKeepEstimatesSeparate` と `OnlyNonExpandingJoinsInheritLeftRowBound` で、共有辺、推定値、未知の入力、空集合、合計の桁あふれ、入力を複製し得る結合を区別する。

[LambDomain](../../lean/TinylambOpt/Execution/LambDomain.lean) の `join_upper_bounds` と `join_empty_input` は、一致した行同士の各組を最大一度だけ出力し、不一致行を保存側で一度ずつ補うという仮定から、自然数上で二入力結合の上限と空入力時の件数を導く。`JoinBoundsPreserveEmptySidesAndUnmatchedRows` で空・NULL による不一致と実出力、`JoinBoundsRejectUnknownAndOverflowingCounts` で未知・積と和の桁あふれを検査する。固定幅の検査と実行器が仮定を満たすことは Lean の証明範囲外。

### LN-08 の先行検証　数値射影のエラー順

[ProjectionReplay](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) の `ordered` と `from_first_failure` は、出力ごとに初めて必要になった定義を順に連結する場合を扱う。再利用だけの出力は空の定義群となる。同じ論理行・命令で同じエラーを観測することを前提に、先に失敗を見つけた行より前を省き、各出力の末尾まで命令を再実行しても、列順で最初に発生するエラーを返すことを示した。`crossed_failures` は行順で即時報告すると別の列のエラーになる反例である。

[InterpretStageRows](../../executor/detail/pipeline/pipeline_ops.cpp) の対象は、`LambProjectionStage::Merge` が初出順に構築した数値演算の DAG に限る。`HighProgramTest.SharedNumericCastsPreserveRecoveryAndUnaryIdentity` は通常変換と SAFE_CAST、符号反転とビット反転の識別を AST と照合する。`HighProgramTest.SharedNumericRootsReplayInProjectionOrder` は先の出力の乗算オーバーフローと後の出力のゼロ除算を異なる行で起こし、入力選択の重複、NULL、同一結果の再利用も検査する。

[SharedPredicatesKeepNullsAndEagerBooleanDomains](../../executor/high_ir_test.cpp) は乗算、比較、NULL、XOR、DISTINCT 判定、剰余とシフトが入力を共有する DAG を検査する。重複した選択で各出力を AST と照合し、異なる列・行での失敗順と AND・OR への置換拒否を確認する。[PassingRowsShareComparisonsButKeepOperandOrder](../../expression/jit_test.cpp) はフィルタと順序の一致する比較だけを再利用して、逆向きの比較とともに出力する。

[SharedDecimalIntermediatesStayInsideOneLane](../../executor/high_ir_test.cpp) では NUMERIC の加算を共有し、同じ出力を複数回要求する。選択行の重複と NULL、先の列の CAST 失敗が後の列のゼロ除算より優先することを検査する。同ファイルの `DecimalDagRebasesTextAndDecimalBodiesIndependently` は長さの異なる定数を同じ LLVM カーネルに再束縛し、通常評価とも照合する。壊れた相対位置、不正な小数桁、末尾の欠落、アリーナの欠落とメモリ不足も検査する。定数フレームの妥当性とアリーナの寿命は C++ 側の検査範囲に含める。

[SharedSubstringUsesTheThirdOperandAcrossRebindings](../../executor/high_ir_test.cpp) は SUBSTR の入力と開始位置を共通にし、先に計算した二つの長さを交換する。出力 ID と命令列が同一のカーネルを同時に保持し、STRING と BYTES で長さの NULL、重複選択、非 ASCII、埋め込み NUL、長い値を AST・通常評価・LLVM で比較する。TernaryDagValidatesAndTracksTheLengthDependency は第 3 引数だけが行に依存する場合と、表の欠落、不正な型、自己参照、未使用の命令を検査する。

[SharedSliceRootsSurviveLaterLanesAndFixedOutputs](../../executor/high_ir_test.cpp) は UPPER、REVERSE、重複した REVERSE と LENGTH の 4 出力を入力込みで 4 定義に束縛する。NULL、空、非 ASCII、埋め込み NUL、長い値と重複選択について AST、通常評価と LLVM を照合し、結果列がアリーナ解放後も読めることを検査する。SliceNullIfPreservesSharedLiteralAndComputedLeft は同じリテラルを NULLIF の左辺、出力と後続の演算に使い、計算済みの左辺も再利用する。

[EarlierDecimalRootsSurviveLaterLanesAndFixedOutputs](../../executor/high_ir_test.cpp) は最後の定義が INT64 の DAG から NUMERIC と NUMERIC の NULLIF を取り出す。通常評価・LLVM の双方で全行の計算後に出力を複製し、アリーナ解放後の値と小数桁を AST と比較する。通常評価ではアリーナを指定しない呼出しと 1 バイトの許可枠も検査する。[集約の試験](../../executor/detail/pipeline/pipeline_p3b_test_part2.cpp) は選択されなかった桁あふれと選択された桁あふれ、全 NULL、出力間の共有、消費後のメモリ返却を検査する。

`fresh_row` と `share_columns` は同一行内と出力間で重複する定義 ID を初出だけ残しても、最初の SQL エラーが変わらないことを示す。`shared_replay` で共有後の命令列で最初に失敗した行からの列順再実行と、共有前の全行評価が同じエラーを返すことを示した。同じ ID の計算は各論理行で同じ成功・失敗を返すと仮定する。C++ のキーから ID を割り当てる処理、値の同一性、マスク、SAFE の意味、揮発性、外部状態、致命的失敗はこの定理では検証していない。

### LN-08 の先行検証　通過行での定義共有

[ComputedSlicesSurvivePassingRowsAndDistinctThirdOperands と PassingDecimalSumFeedsRetainedAndNullableRoots](../../executor/high_ir_test.cpp) は、フィルタで成功した計算結果を複数の出力で読む。文字列の第 3 引数、NUMERIC の小数桁、重複選択、後続行による上書き、NULL を通常評価と LLVM で照合する。バッファ寿命と予算管理は命令の到達性の証明には含まれない。

[PassingRows](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) の `linked` は、物理列を葉に持つ同じ演算木で、参照する全列の値が一致すれば、決定的な単項・二項演算の値とエラーが一致することを示す。`reuse` は通過時にその計算が成功していると仮定し、通過行での置換が射影の結果を保つことを示す。`caught_failure` は ISERROR が通過させた失敗の仮値を使う反例。C++ の対応表生成、各演算の実装とポインタの寿命は定理の対象外。

`JitTest.PassingRowsLinkPhysicalDefinitionsAndRecheckBindings` で同一列の二乗と独立した列の二乗を比較した。選択あり・なしの両ループを含む生成 IR で `llvm.smul.with.overflow` の呼出箇所は、最適化前・後とも独立列で 4、共有時に 2。`RecoveredFilterErrorsCannotSupplyProjectionValues` は回復した演算を再利用しないことを検査する。

[HighIrLiveness.mixedProjection](../../lean/TinylambOpt/Optimizer/HighIrLiveness.lean) は、純粋で必ず成功する式だけを省くときに要求列の値と最初のエラーが保存されることを示す。`demandOnlyChangesFirstError` は要求の有無だけで削除した場合の反例。C++ の純粋性判定と物理列の再束縛は証明の対象外であり、[HighProgramTest](../../executor/high_ir_test.cpp) で列の並べ替え、NULL 要求、未使用列のオーバーフローを検査する。

[SharedNullIf.share](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) は、同じ束縛・同じ行で決定的に評価する左右の式と型間の等価比較を仮定する。比較結果で NULL を選ぶ SSA と、間に失敗し得る処理を挟んで NULLIF を再評価する式の結果・エラーが一致する。左辺の元の値は後続からも参照できる。`missing_left_error` は NULL の左辺でも右辺の失敗を伝えることを示す。比較関数の実装、浮動小数点表現、LLVM への変換は証明の範囲外で、[HighProgramTest](../../executor/high_ir_test.cpp) で確認する。

[PassingRows.Demand](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) は真、偽、NULL、エラーを区別する。`and_pass` と `or_reject` は両辺に伝えられる真偽を、`not_demand` は反転を示す。`skipped_right` は真の OR が右辺の失敗を隠す反例である。[PassingRowsReuseOnlyDemandedShortCircuitOperands](../../executor/high_ir_test.cpp) は定義の対応、NULL、選択順、未評価の乗算と回復で飛ばされる入力を検査する。Lean の命題は個々の論理演算を対象とし、C++ のメタデータ生成全体の証明は含まない。

`eager_xor` では子の評価失敗と評価後の型検査失敗を区別し、再実行の失敗順、両辺の失敗ビットの論理和、成功時の三値の一致を示した。入力ワードの分類は前提であり、[XorValidatesRawWordsAfterBothChildrenRun](../../executor/high_ir_test.cpp) で NULL・0・1・−1・2 の全組合せと、右辺のゼロ除算、回復と短絡を検査する。

同じモジュールの `strict_word` は、64 ビット語の符号なし値が 1 以下かを検査して下位 1 ビットを渡すと、NULL・0・1・不正値の判定が保たれ、親での再検査に失敗しないことを示す。`strict_failure_mask` は AND・OR の最初の SQL エラーが左辺の失敗と要求された右辺の失敗から決まることを示す。診断内容と資源エラーは証明の対象外。[JIT](../../expression/jit_test.cpp) で有効行の失敗と短絡を、[バッチ評価](../../executor/executor_extra_test.cpp) で AST のエラー文と回復結果を照合する。

[PassingRows.Batch](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) の `published` と `commit_or_replay` は、決定的な行単位の選択・射影を仮実行し、成功したバッチだけを公開して SQL エラー時に元の演算子順で再実行すると、先に全行を選択してから射影する評価と一致することを示す。射影を行内の単一関数として扱う。複数列の先頭エラーは ProjectionReplay の検証範囲で、資源不足・キャンセルはこのモデルから除く。`HighProgramTest.FilterProductFeedsSharedProjectionRootsOnPassingRows` は起動行数の前後、重複行、行位置、予約拒否、失敗時の出力・観測行数の保持を検査する。`PassingRowReplayReportsLaterFilterFailureFirst` は先頭行の射影のゼロ除算より後続行のフィルタの乗算オーバーフローを優先することをパイプラインで確認する。

### LN-08 の先行検証　グループキーと集約引数

[KeyOperand.share_key](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) は、キー評価が成功した行で引数も同じ生値を返すという前提から、再評価を省いても状態遷移とエラーが一致することを示す。`folded_key_counterexample` は正規化後のキーの一致だけでは不十分な例を与える。C++ の束縛が前提を満たすことは別途 [ComputedGroupKeyFeedsOnlyIdenticalBoundTransitions](../../executor/high_ir_test.cpp) で検査する。候補番号の破損、定数の再束縛、NULL、重複、強制退避、未使用列を含む物理プランを対象にする。

### LN-08 の先行検証　行に依存しない計算とエラー

[Batch.invariant_prefix](../../lean/TinylambOpt/JitSimd/FirstErrorBallot.lean) は、純粋な式の値またはエラーが全行で同一なら、要求行がある場合だけその結果を観測して残りの式を評価する方法が行ごとの評価と一致することを示す。`rejected_prefix_counterexample` は要求前にエラーを返す場合の反例である。任意の式の移動可能性を証明するものではない。

同ファイルの `ProjectionReplay.sparse_invariants` は、対象の定義で全行の失敗情報がキャッシュと一致するなら、非連続な定義集合でも元の列順の再実行と同じ先頭エラーを返すことを示す。依存の閉包を正しく選ぶことは C++ 側の前提とする。`sparse_failure_order` は失敗の判定まで前に移したときの反例。[SparseCheckedDefinitionsRetainAllFailureBits](../../expression/jit_test.cpp) では列読み込み後に現れる符号反転、剰余、シフトで別々に失敗を起こし、同じカーネルを再束縛して成功することを確認する。

[CheckedInvariantOverflowRequiresAPassingRow](../../expression/jit_test.cpp) では入力列の読み込みを二つの定数の間に挟み、加算がオーバーフローした後に 0 を掛ける。全行拒否時は成功し、通過時は出力を書かず失敗する。再束縛後の通常入力と重複選択の結果も照合した。LLVM の最適化前後とも入口に検査付き加算と乗算が各 1 か所、行依存の減算は両ループに各 1 か所だった。[ArithmeticPrefixRebindsAndReplaysInLogicalOrder](../../executor/high_ir_test.cpp) は通常評価と JIT で空入力、失敗、再束縛、NULL、重複行を検査する。

[FixedWidthInvariantsRebindDatesAndFloatingPoint と QueryOnlyDivisionRespectsEmptyAndRepeatedRows](../../executor/high_ir_test.cpp) で DATE 比較、DOUBLE と INT64 の混合演算、整数同士の除算についてマスクを検査する。日付と浮動小数点数の再束縛、NULL、重複選択、空入力でのゼロ除算抑止を通常評価と LLVM で照合する。

### W0 で固定する数値回帰

- `M = INT64_MAX` とする。`[M, 1, -1]` の SUM は M になる。64 bit で失った値を後から拡幅する実装を拒否する。
  `[M, 1]` の `SUM(x - 1)` は M−1 になるが、`SUM(x) - COUNT(x)` は内側の最終変換で失敗する。
- 整数 `[2^53 + 1, -2^53]` の AVG は 0.5。通常集約と窓集約の差を再現し、整数分子を保持して一致させる。
  明示的に DOUBLE へ変換した入力は別の期待値を置く。
- TPC-H Q20 の監査対象の数量列は DOUBLE。グループを事前に落とすには浮動小数の溢れ、最終射影その他の評価が省略可能なことを個別に示す。
  ハッシュ結合では残余述語を評価し、DISTINCT では NaN、±0、NULL の件数を照合する。

## 4. 並行プロトコルと TLC

`434b43404` では静的検査の対象は 16 モジュール、88 構成。TLC で監査したのは
hashbuild の 9 構成で、すべて既存の期待どおりだった。2 worker・2 世代の通常構成は 1,878 状態。
追加の診断モデルで次の成功条件を課すと、Cancel と Fail を除いても 948 状態の探索で反例が出た。

```tla
FinalRead == <>(gen = MaxGeneration /\ ctx.read = gen /\ Ready(gen))
```

`Return(w)` が error を選び、未公開のまま Finished に到達できる。
この選択も除いた診断では 590 状態で成功した。以上は有限モデルの結果であり、
実装の競合の有無や任意の並列度での進行は別途検証する。

### W0 の検査基盤

- **TG-1**　実行器で安全性違反、時間性質違反、デッドロック、構文・設定エラー、時間切れを区別する。
  負例は指定した性質の違反と反例トレースを要求する。時間性質名を特定できない場合は対象を一つに絞る。
- **TG-2**　静的検査で EXTENDS を推移的に解決し、構成の参照名と期待違反名を検証する。
  継承した定義と未定義名の両方をテストする。
- **TG-3**　モデル一覧、CI、ローカルの選択構成を照合し、TLC の版、定数、探索状態数、検査した性質を記録する。
  構成数は一覧から集計する。静的検査と TLC 実行は別々に報告する。

### TG の修復記録（2026-12-21）

`9a476d39` と `edf829e7` で 16 モジュール、92 構成。全モジュールの構文・意味検査、ハッシュ構築 13 構成、全モデルの負例 66 構成を確認した。全構成の再実行では `current` の 42,659,198 状態を含む 90 構成が期待と一致した。TxSpill の `fixed` と `fixed_2pages` は各 3 CPU、ヒープ 3 GiB、45 分で時間切れ（終了コード 124）。最後に報告された異なる状態数は順に 64,890,982 と 75,541,165。両構成ともその時点では反例の報告はなかった。

`JAVA_TOOL_OPTIONS='-XX:ActiveProcessorCount=6 -Xmx6g' TLC_TIMEOUT=4h bash tlaplus/run.sh fixed` で同じモデルと不変条件を再検査した。6 worker、32 分 42 秒で 309,035,011 状態を生成し、異なる 66,382,276 状態を深さ 54 まで探索した。未探索 0、反例なし、終了コード 0。この時点では 91 構成が期待と一致した。

同条件で `fixed_2pages` は 4 時間で時間切れ（TLC の終了コード 124）。最後の報告は深さ 43、異なる状態 642,921,037、未探索 33,537,845。ここまでに反例の報告はない。同一構成・6 worker・`-fp 63 -seed -4218003466570761470` で保存したチェックポイントから再開し、597,933,556 状態と未探索 38,281,423 状態を復元した。復元分と前の探索の件数は加算しない。再開後 1 時間 19 分で探索を完了した。TLC の最終報告は生成 1,575,615,678、異なる状態 798,753,908、深さ 63、未探索 0、反例なし、終了コード 0。これで 92/92 構成が期待と一致した。フィンガープリントの衝突による見落とし確率の TLC 推定は計算上 0.034、実測した指紋に基づく値 0.02。この結果は指定した有限モデルと探索条件に限る。

TLC の評価エラーを負例の成功から除外した結果、FlockExchange の初回試行と次状態の不具合が判明し、修正後の通常構成は 55,480 状態を探索した。

[ハッシュ構築モデル](../../tlaplus/LambHashBuild.tla) では `SuccessSpec` による無故障系の 590 状態と、worker の失敗を許す系で `FinalRead` に違反する 948 状態を回帰検査にした。失敗時に最終出力を要求する仕様にはしていない。

### モデル別の合格条件

各モデルで通常系と故障系の安全性を検査し、下表の負例は実際に違反まで到達させる。
活性検査では対称性削減を外し、継続的に実行可能な各処理に必要な公平性を指定する。
Next 全体の弱公平性だけでは特定 worker の飢餓を排除できない。
無故障・資源十分の成功と、失敗を許す場合の停止・回収を分け、正常終了が到達可能であることも検査する。

| ID・モデル | 保証する性質 | 反例を作る変更 |
|---|---|---|
| TL-00 LambHashBuild | 当該世代の全 worker の返却、結合、確定を経て公開する。無故障時は Return の error も禁止し FinalRead を要求する。 | 空入力で早期公開して FinalizedBeforeReady を破る。失敗後公開は phase と失敗条件、構築中 probe は phase と Ready の両方を緩め、到達を確認する。 |
| TL-01 LambLifecycle | 全 writer と再分割子タスクを待ち、最終読者と実行中コードが手放した後で状態を解放する。取消時も回収する。 | 子タスク未完で公開、読者残存中の解放、旧世代の参照。 |
| TL-02 LambSwcYield | 未排出分、予約、確定済み区間の所有者を一意に保つ。yield、spill、再開後も一度だけ確定する。 | バッファを排出前に再利用、再開時に同じ区間へ二重書込。 |
| TL-03 LambWorkStealGrant | steal 時の作業と grant の移譲が整合し、十分な資源下では全作業が成功する。OOM と NoSpace は失敗として回収する。 | 二重取得、grant 漏れ、資源待ちの循環。 |
| TL-04 LambL1aReplan | Ready 境界でのみ残りの計画を交換し、snapshot と公開済み状態を維持する。再計画回数を制限する。 | 旧コード実行中の解放、既出力範囲の再実行、失敗後の部分的な切替。 |
| TL-05 LambAmacDeopt | 実行中の probe を排出または引き渡し、確定済みの lane を再実行しない。 | 未処理スロットの上書き、エラー時の二重確定。 |
| TL-06 LambDistSealed | 分散実行に適用する際は全送信元の世代と完了を照合してから欠落を確定し、再送を重複計上しない。 | 一部送信元の完了だけで棄却、旧世代の seal を受理。 |
| TL-07 LambBufferPinSpill | pin 中の領域を退避・再利用せず、資源十分かつ無故障なら要求が完了する。割当失敗時も全 pin を返す。 | pin 中の再利用、解放通知の喪失、待機と退避の相互依存。 |

モデルの原子的な遷移に対応する実装の所有権移転点、同期、世代検査を記録する。
複数 worker、強制 spill、失敗注入、取消、タイムアウトを実装でも試し、公開前の読取と二重解放を検出する。

## 5. CodegenBuilder から出力する LLVM IR

同じ入力について最適化前後のモジュールを捕捉し、両方で `verifyModule` を通す。
構造検査は対象の関数、ループ、命令、由来に限定し、LLVM の版とターゲットを残す。
最適化前は生成側の契約、最適化後はその効果と意味の保存を調べる。

1. ヘルパの呼出先をシンボル化した箇所ではアドレス直埋めの `inttoptr` を検出する。
   `nounwind`、メモリ効果、捕捉の有無は関数別に照合する。長いリテラルの参照を保存する引数に一律の `nocapture` を付けない。
2. 範囲を証明できた演算だけで溢れ検査の除去を確認する。未証明の乗算はガードと失敗経路を検査する。
3. 入力記述子が安定するループではポインタの再ロードを確認する。`noalias`、`dereferenceable`、整列は実引数とオフセットから導く。
   8 バイト整列の集約スロットに 16 バイトを仮定しない。`invariant.load` は参照可能な全期間の不変性を要求する。
4. 明示 SIMD の対象でベクトル幅、マスク、末尾、再ベクトル化の制御を検査し、AVX2 と NEON の結果を照合する。
   BitUnpack の `nuw` に添字上限の根拠を要求し、LN-17 の読取長を境界配置でも検査する。
5. TwoSum の `fast`、`reassoc`、`contract` を禁止する。TryAddBits のメモリ効果を過小申告せず、
   低頻度分岐の重みと、特殊値・正規化上限での厳密経路への復帰を確認する。
6. prefetch の採否、読取・書込の区別、対象アドレスの有効性を選択した方針と照合する。
   キャッシュ容量の閾値と距離は性能実験で決める。
7. LLVM の診断用設定（Tier D）では生成側が追加する未証明の別名・範囲・非溢れの仮定を最適化前に禁止する。
   LLVM 自身が推論して最適化後に追加したフラグは区別する。通常の生成設定（Tier A・B）と診断用設定の実行結果を参照評価と照合する。
8. 2026-12-22 改訂（Phase 0 `0-G`）以降、上記 1–7 の構造検査と「死にコンパイル禁止」は [scripts/check_jit_ir_gate.py](../../scripts/check_jit_ir_gate.py) で自動ゲート化する（`TINYLAMB_JIT_DUMP_DIR` の `.pre.ll` / `.ll` / `.o` + `jit_stats-<pid>.json` + `llvm-objdump-23`、補助 `llvm-mca-23`）。`verifyModule` は最適化前後で常時実行し、Phase 1（`L18` 版分離＋プール化）後も `Tier A` の `compile_ms` の **20% 超かつ `> 0.3 ms`** を占める場合のみ `Debug` / `Tier D` / CI / 環境変数限定への緩和を検討する（Q13b）。

### 5.1 Phase 別 LLVM-IR / 機械語ゲート閾値（`check_jit_ir_gate.py`）

各 Phase 末ゲート `G0–G5`（[79](79-lambir-roadmap.md)）では、`jit_test` と代表 SQL スイート（[scripts/representative_sql_suite.sql](../../scripts/representative_sql_suite.sql)、`const_div`、`tpcds`）に対して下表の閾値を機械的に強制する。1 項目でも違反したら FAIL とし、閾値緩和・allowlist 追加・default-OFF 退避は禁止する。`G1` 以降は `.o` ファイルが 0 件の場合も fail-closed で FAIL とする。

| 指標 | 基準（`cc70ee27` / `wave-f-base`） | `G0` | `G1` | `G2` | `G3–G5` |
|---|---:|---:|---:|---:|---:|
| `jit_test` `scalar_stage` `vec_files` | 1.7% | `≥ 30%` | `≥ 50%` | 単調非減少 | 単調非減少 |
| `compiled > 0 && executed == 0` | あり | **0** | **0** | **0** | **0** |
| `fast/reassoc/contract/nsz` | 0 | **0** | **0** | **0** | **0** |
| `inttoptr`（`.pre.ll` / `.ll`） | 0 / 6+ | 0 / 単調減 | **0 / 0** | **0 / 0** | **0 / 0** |
| `bm.scan` / `null_rmw`（`hot`、非 `group_agg`） | 4,389 / 多数 | **0 / 0** | **0 / 0** | **0 / 0** | **0 / 0** |
| `dereferenceable` インライン後消失 | 100% | 記録 | **0** | **0** | **0** |
| `.ltext` / `movabs` 再配置（`R_X86_64_64`） | 全件 | 試験記録 | **0** | **0** | **0** |
| ホット関数 `(%rsp)` 比率 | 20–32%（`jit_test` 15.5%） | 単調減 | **`< 5%`** | **`< 5%`** | **`< 5%`** |
| 定数除算/`Pow2` 剰余の `idiv` | 22（Q3） | 単調減 | **0** | **0** | **0** |
| `vpcompress`（AVX-512 フィルタ） | 0 | — | **発行必須** | **発行必須** | **発行必須** |
| `tpcds` `group_agg` SIMD 保有 | 0 / 24 | 記録 | 記録 | **主要問で > 0** | 単調非減少 |
| `MemoryEffects::unknown`（本番 C++ 走査） | 17 箇所（`jit.cpp` 16, `jit_runtime.hpp` 1） | 単調減 | **0**（正当な外部除く） | **0** | **0** |

注記:
- `null_rmw` は `tinylamb_group_agg*` の集約状態 `state_buf` `non_empty_bit` 更新（出力 NULL ビットマップ RMW ではない）を除外する。`bm.scan` は `.pre.ll` と `.ll` の双方で 0 を要求する。
- `compiled > 0 && executed == 0` は実 SQL コーパスで厳格に 0 を要求する（`jit_test` のコンパイル専用単体テストは `--check-dead-in-jit-test` 指定時のみ強制、`jit_stats*.json[l]` 欠落時は fail-closed）。
- `G1+` のホット関数 `(%rsp)` 比率 `< 5%` は診断用 `Tier D`（`O0`）モジュールを `jit_stats-<pid>.json` の `tier` で分離し、`Tier D` は参考値として別掲する。
- `movabs` は 64-bit 即値ロードとシンボル再配置（`R_X86_64_64`）を区別し、後者を `G1+` で 0 とする。

### 5.2 拡張 G5 IR ゲートと `L25` 自動 AMAC 検証契約（Scale-Up Phase 0–4）

[77](77-optimization-rules.md) の Scale-Up Phase 0 改訂（基準 `opt/unified-v3` `1c44a2a1b`）および [74 §6.9](74-lambir.md) に対応し、`check_jit_ir_gate.py` の診断・ゲートを拡張する。**Scale-Up Phase 0 ではレポート専用（exit code 非破壊）でベースラインを記録し、Scale-Up Phase 4 でハードエラー化する**（既存の `--gate G0..G5` 閾値は不変）。

| 拡張検査項目 | 検査内容 | Scale-Up Phase 0 | Scale-Up Phase 4（`--strict-scale-up` 契約 / 実測） |
|---|---|---:|---:|
| `hot_loop_load_volatile` | ホットループ内の `load volatile` 命令数（`jit_agg.cpp`/`jit_probe.cpp` の `is_volatile=true` 由来を含む） | レポートのみ | 契約 **0**（実測: `e21_fub`/`c10_rle`/`swc_clean`/`groupagg_g5` は `0`、`sql_g5` は既存 `pin_defer` 由来の `2`） |
| `unhoisted_descriptor_loads` | ループ内に残留する未巻上げ descriptor / ランタイム構造体ロード数（`dominates_latch`/`conditional_in_loop`/`in_cold_bb`/`non_tier_d_clobbered_*` を内訳出力） | レポートのみ | 契約 **0**（実測: `sql_g5` は `120`［`dom_latch=3, cond=117, cold_bb=3, clobbered=35(call=27,store=32)`］） |
| `l25_auto_amac_mbuf` | `L25` 自動 AMAC / N 段 Micro-Buffer 発火有無（`jit_stats` カウンタおよび `ir_l25_marker_modules` 非空検証） | レポートのみ | 契約 **代表コーパス合算で `> 0` かつマーカー非空**（実測: `L25=3`, `ir_l25_marker_modules=2`［`pairs-1`, `pairs-3`］） |
| `dead_pass_counters` | 追跡対象 Scale-Up 規則（`L25`, `E21`, `E22`, `K16`, `K17`, `L12`）のクロスコーパス発火カウンタ集計 | レポートのみ（`0` を `dead_passes` 列挙） | 契約 **合算で各 `> 0`（`dead_passes=[]`, `unavailable_rules=[]`）**（実測: **6/6 稼働**） |

#### Phase 4 強化 G5 ゲート（`43c24edc9`）と実測エビデンス

`scripts/check_jit_ir_gate.py`（`43c24edc9`）で以下の `P2-3` / `P2-4` 強化を実装し、既定のレポート専用動作を維持しつつ `--aggregate-scale-up` + `--strict-scale-up` を fail-closed 化した。

- **`P2-3`（クロスコーパス集計と厳密性）**:
  - 複数コーパスを `--aggregate-scale-up` で合算（個別コーパス単位の `dead_passes`/`unavailable_rules` は保持し、狭いコーパスの偽陽性を排除）。
  - `E21` は `double_range_proven` のみを採用し、`stage_opt` の `unchecked_guarded` へは絶対に別名化しない。
  - `L12` は `--explain-log`（または `--stats-log` の `partition_chains=<w>/<p>`）から取得し、明示 `L12` との二重計上を避ける。
  - `--strict-scale-up` では `ir_l25_marker_modules` の非空・非空白を要求し、負のカウンタ（コーパス内 `negative_source_rules` 含む）、重複レポートパス、および欠落 `--explain-log` を拒否する。
  - 未巻上げ descriptor load を `dominates_latch` / `conditional_in_loop` / `in_cold_bb` / `non_tier_d_clobbered_*` に分解して報告する。
- **`P2-4`（呼び出し・エイリアス解析の厳密化）**:
  - モジュールレベルの `attributes #N` および `declare`/`define` 関数属性を解析する。
  - `written_obj_roots` を同一オブジェクトのポインタ派生に限定し、`written_indirect_slots` を別集合で追跡する。
  - `noalias_readonly_roots` を別管理し、コールドな破壊的呼出しによって直接 0-hop ロードの検出が抑止されないようにする。
  - `_is_clobbering_call` で operand bundle およびクォート文字列を除去し、属性/callee 名スプーフィングを修正した。

- **Phase 4 `aggregate_strict_fu` 実測結果（`07317c5d1`、`sql` + `e21_fub` + `c10_rle` + `swc_clean`、`L12` は `sql_g5` の `l4_l12_explain.log`）**:
  - **追跡規則 6/6 稼働**: `L25=3`, `E21=6`, `E22=13`, `K16=2`, `K17=2`, `L12=1`、`dead_passes=[]`、`unavailable_rules=[]`、`ir_l25_marker_modules=2`（`pairs-1`, `pairs-3`）、合算 `clobbered=47[call=39,store=44]`。
  - 個別クリーンコーパス:
    - `e21_fub`（`SELECT COUNT(*) FROM e21t WHERE (CAST(a AS DOUBLE) / b) > 0.5;`、4,096 行 `a:INT64, b:DOUBLE`、Tier B sync）: **PASS（`rc=0`）**、`mods=3 obj=3 rsp=0.0% alloca=0 vol=0 fmf=0 dead=0/3`、`E21=6`。
    - `c10_rle_g5`（Tier B sync）: **PASS（`rc=0`）**、`mods=12 obj=12 rsp=3.4% rsp_tier_d=42.1%(obj=4) alloca=0 vol=0 fmf=0 dead_loops=0`、`es.rle` 12/12 `*.pre.ll`。
    - `swc_clean`（`SELECT SUM(l_extendedprice) AS s FROM lineitem JOIN orders ON l_orderkey = o_orderkey WHERE l_returnflag = 'R';`、`ALWAYS_SPILL=1`）: **PASS（`rc=0`）**、`mods=3 obj=3 rsp=0.0% alloca=0 vol=0 fmf=0 dead=0/3 dead_loops=0`、`tinylamb_swc_scatter_id$tl0=0/120 (0.00%)`、`reduce$tl2=0/287 (0.00%)`、`enc_dict_filter_u8$tl1=0/180 (0.00%)`。
  - **終了コード**: `rc=1`（**下記の既存 `sql_g5` 2 障壁のみ**が原因；allowlist 隠蔽なし）。

- **残存する実測 GPR 圧障壁（allowlist による隠蔽なし）**:
  1. `expression/jit_scalar.cpp:pin_defer` — `sql_g5` の `hot_loop_load_volatile=2`（`fused_hash_nn`）。無効化すると `%rsp` が `20.05%` に悪化するため実測残置（`jit_scalar.cpp` の広ループ分割が別途必要）。
  2. `tinylamb_ht_build_flat16`（`expression/jit_probe.cpp`、`deref_bytes=0`）— 撤去すると LLVM LICM により `%rsp` が `3.77% -> 8.54%` へ悪化し G5 上限 `8.00%` を超過するため実測残置。
  3. `sql_g5` `unhoisted_descriptor_loads=120` — 内訳 `dom_latch=3, cond=117, cold_bb=3, clobbered=35[call=27,store=32]`。
  4. `JitTest.*GroupAgg*`（`groupagg_g5`, `rc=1`, 既存 P2-1）— `dom_latch=0`（`43c24edc9` 強化後の `8714a3410` 時点で既に `0`、`clob=276[call=276,store=1]`）および `alloca=0`・`vol=0`・`fmf=0`・`dead_loops=0` を維持したまま、Phase 4 `07317c5d1` の `ga.chk.fp` ループ畳み込みで IR サイズ/スピル（`-20/-21` で `-36`）と `compile_max=41.19ms`（旧 `49.23ms`）を削減した一方、`mods=53 obj=53 rsp=6.60%`、worst `tinylamb_group_agg_exec$tl33=13.16%`、`cond=30, cold=0, clob=276[call=276,store=1]` が残存する。

#### `L25` 自動 AMAC / Micro-Buffer の 4-way パリティと異常系検証

- **4-way 意味論パリティ**: `AST`（`TINYLAMB_DISABLE_STAGE_JIT=1 TINYLAMB_JIT_TIER=ast`） / `Tier C0`（LLVM-OFF ビルド含む） / `Tier D`（`L25` 無効・`O0` 診断） / `Tier A-B`（`L25` 有効）の 4 者で出力値・型・多重度・要求順序・`NULL`・最初のエラー（種別とメッセージ）の **0 差分**を要求する。
- **必須エッジケース**:
  1. **衝突チェーン**: `kLoopWhile` による可変長ハッシュ衝突チェーン（リング内の先頭・中間・末尾で終端長が異なる混在バッチ）。
  2. **途中エラー（mid-ring errors）**: リングの先行スロットと後続スロットが同時または逆順に失敗したとき、行番号最小のエラーで決定的にリタイアすること（`S6`/`S8` 不変条件）。
  3. **同一グループ RMW 衝突**: 同一 `gid` が同一リング窓に複数回投入されても、ロード段とコミット段の分離により更新ロストが起きないこと。
  4. **空タイル / 1 行タイル**: `rows == 0`（先行エラー非発火・ドレイン 0 回）および `rows == 1`（リング深度 `R` 未満での即時ドレイン）と、`R` の端数境界（`R-1`, `R`, `R+1`, `2R+1`）。
  5. **`ExactF64Sum` ビット完全一致**: `±0.0`・`NaN`・`±Inf`・非正規数・桁落ち相殺を含む入力で `ExactF64Sum` のビット表現が 4 者完全一致し、最適化前後 IR で **`fast`/`reassoc`/`contract`/`nsz` が 0 件**であること。
- **検証スイート**: `differential_test`, `lamb_ssa_test`, `stage_opt_test`, `jit_test`, `sql_ooc_fuzzer` を全合格させる。

## 6. 実装と性能の合格条件

### 6.1 4 者差分パリティと縦割り E2E 完了定義（DoD）

- **4 者差分（意味保存）**: `AST`（意味論の正本）vs `Tier C0`（ベクトル化 C++ 実行器；`BytecodeProgram` VM は Phase 3 `W2.3` `bfeb7a68` で撤去済み）vs `Tier D`（診断 `O0`・属性除去・ポインタ非重複検査）vs `Tier A/B`（本番 JIT）の 4 者で、値・型・重複度・要求順序・`NULL`・`±0.0`・`NaN`・照合順序（`und:ci`）・`INT64_MIN / -1`・`DATE -719,163`・`ISERROR`/`IFERROR`・最初のエラー（種別とメッセージ）・確定済み範囲を比較する。行数一致だけでは合格にしない。
- **縦割り E2E スライスの DoD**: 1 つの規則・機能は「実 SQL → Plan/IR 直接書換え（`U4a`）→ `EXPLAIN` 発火カウンタ `> 0` → `.ll`/`.o` 期待命令確認（JIT 対象時）→ 4 者差分一致 → 置換対象の旧コード削除」を同一スライスで満たして完了とする。人工 Memo や合成 `kImm` の単体テストのみでは完了としない。
- **常設 10 チェック（既存 7 ＋ 新設 3）**: [scripts/verify_all.sh](../../scripts/verify_all.sh) に組み込まれた以下の検査を毎回通す。
  - **既存 7**: `check_layering.py`、`check_ooc_invariants.py --strict-stale`、`check_perf_antipatterns.py --strict-stale`、`check_code_budget.py --strict-stale`、`check_docs_links.py`、`check_lean_refs.py`、`check_tlaplus.py`（allowlist 増加・上限引上げ禁止）。
  - **新設 1 — [scripts/check_wiring.py](../../scripts/check_wiring.py)**: 21 管理ヘッダ（Phase 0 の 17 ヘッダ→Phase 1 の 23 ヘッダ→Phase 3 で 0-symbol の `exact_sum.hpp`・`expression_eval.hpp` を整理し 21 ヘッダ / 1,048 シンボル→G4 1,060 シンボル→G5 1,065 シンボル→G6 1,078 シンボル）の非テスト参照を走査し、0-caller / write-only / unused-field / never-written を FAIL とする。一時 allowlist は**期限 Phase 付き（`due_phase ∈ 0..4`）・単調減少**（`--strict-stale --phase <N> --baseline <json>`、`G4` で 0 件；G1 時点 153 件・`due G1=0` → G2 時点 105 件・`due G2=0` → G3 時点 5 件・`due G3=0` → **G4–G6 時点 `0` 件［allowlist 完全空］**）。`--forbid-pipeline-datachunk`（`--phase >= 1` で自動有効）により、`executor/detail/pipeline/` 内の `DataChunk` 参照を境界 2 アダプタ以下に制限する（G1–G6 で 0 違反確認済み）。
  - **新設 2 — [scripts/check_jit_ir_gate.py](../../scripts/check_jit_ir_gate.py)**: §5.1 の Phase 別 LLVM-IR / 機械語 / `jit_stats` / `MemoryEffects::unknown` ゲートおよび 6 段 `compile_ms` 内訳（`tm` / `ir_build` / `verify` / `middle_end` / `backend` / `jitlink`）と Q13b 判定指標を出力・検査する。
  - **新設 3 — [scripts/check_rule_reachability.py](../../scripts/check_rule_reachability.py)**: 既定 `RuleSet` の実 SQL スイート（[scripts/representative_sql_suite.sql](../../scripts/representative_sql_suite.sql)、人工 Memo 除外）を `EXPLAIN (ANALYZE, IR)`（または `EXPLAIN ANALYZE`）で実行し、Cascades CBO / Stage 1b RBO / 物理 / 式 / LambIR 134 規則の発火カウンタと `ImportHigh` の想定外 `downgrade=<op>:<reason>` を集計する。`--check-doc` で [77](77-optimization-rules.md) の `実態` 列（`実SQL発火済` / `部分` / `未接続` / `未着手`）との乖離および永久予約親 ID の誤出力を FAIL とする。`--baseline <json>` では既発火規則の `>0 → 0` 退行を検出し、既定スタックで意図的に影になる規則のみ理由・定義元・期限 Phase 付きの `EXPECTED_SHADOWED_RULES`（`fcba82a3`、現状 `cbo:join_associativity_{left,right}` のみ、`due G3`、包括免除禁止）で許容する。`--strict-stale --phase <N>` により、再発火・定義元ソースからの削除・期限切れ（`N >= due_phase`）を FAIL とする。
- **オフライン強化レーン（Q21a=A）**: 既存の [scripts/roadmap_bench.py](../../scripts/roadmap_bench.py) + [scripts/bench_gate.py](../../scripts/bench_gate.py) に加え、① [scripts/optimizer_probes.py](../../scripts/optimizer_probes.py)（49+4 プローブ、`ANALYZE` 後の別プロセス再オープン、正答・q-error・spill・`granted`・ステージ数・`EXPLAIN ANALYZE` ノード観測率）、② [scripts/ce_bench.py](../../scripts/ce_bench.py)（`4k` / `40k` / `200k` / `reopen` / `oor_append` / opt-in `block_sample` `>32,768` ページ）、③ [benchmark/tpcds_benchmark.cpp](../../benchmark/tpcds_benchmark.cpp)（`--scale 10/30`、opt-in `--numeric` `NUMERIC(18, 2)`、`--reopen`、`--audit` の `pipelines`/`stages`/`granted_bytes`/`spill_bytes`/`materialized_bytes`）、④ [benchmark/cardinality_oracle_benchmark.cpp](../../benchmark/cardinality_oracle_benchmark.cpp)（`OptimizerOptions::cardinality_oracle` による CE / 探索空間 / コストモデル 3 分解）を運用する。Phase 5 ではダイヤモンド・非巡回・巡回・スキュー・MV・`VECTOR_SEARCH` の専用合成スイートを追加する。
- **ゲート運用と自己修復（Q2=C）**: 各 Phase 末ゲート `G0–G5` は静穏時（他ビルド・テスト 0）に `wave-f-base`・直前 Phase・`539194fc0` とペア A/B する。FAIL 時は免除せず原因を修正して再検証し（同一失敗につき最大 3 サイクル）、未解消時はエスカレーションする。

### 6.2 既存の式差分・テスト・性能基準

- AST を基準に式の差分テストを行う。Phase 3（W2.3、`bfeb7a68`）で `BytecodeProgram`（VM）を撤去済みであり、現在は AST / `Tier C0` / `Tier D` / `Tier A-B` の 4 者比較を維持する。
  SQL では型、値、重複度、順序の指定、NULL、照合順序、エラーと確定済み範囲を比較する。
- 動的 IN は [DynamicInStopsOnlyOnTrueAndChecksEmptyProbe と DynamicInComparesMixedNumbersAndNullableDates](../../executor/high_ir_test.cpp) で AST と照合する。先行一致・NULL 左辺・空リストでのエラーの扱い、混合数値、DATE、再束縛、重複選択を検査する。左辺の参照を同じ型の候補に差し替えた不正なプログラムは検証で拒否する。
- 文字列では [DynamicStringInKeepsProbeAcrossNullableCandidates と DynamicStringInRebindsProbeAndDefersCollationConflict](../../executor/high_ir_test.cpp) で、入力列・埋め込み NUL を含む長い定数・計算済みの左辺を照合する。旧フレーム破棄後の再束縛、実行時の照合衝突による LLVM 適用の見送り、先行一致による衝突の抑止を検査する。
- BYTES は [BytesComparisonAndNullIfObserveEveryByte と DynamicBytesInReusesRawLiteralAfterUnknown](../../executor/high_ir_test.cpp) で比較・NULLIF・動的 IN を AST と照合する。空、長さだけの違い、埋め込み NUL、上位ビット、日付形式、NULL の後の一致、先行一致で回避できるエラーを含める。

- 同じ層の単体テスト、並列 CTest（LLVM ON/OFF、`-LE scale`、`TIMEOUT 60` 据え置き）、§6.1 の常設 10 検査を通す。最適化・実行系の変更は `rule_fuzzer`・`expr_oracle`・`sql_oracle`・`sql_ooc_fuzz`（強制スピル、`miss_buf`/`overflow_buf` 境界、Phase 4 以降は非同期昇格タイミング切替を含む）を実施する。
  OOC 関連変更では別プロセスで 30 分以上実行し、再現入力を回帰テストに残す。
- 固定の全体 LOC 上限は設けない（Q5=A）。代わりに重複・死コードを即時削減し、新旧置換は同一 Phase で旧経路を削除して本番 C++ の総行数と純増減を各 Phase 前後に記録する（`check_code_budget.py` の個別上限・禁止パターン・既存 7 lint の設定は維持する）。
- 性能変更は EXPLAIN ANALYZE とプロファイルで原因を確認し、同一条件の変更前後で
  `scripts/roadmap_bench.py` の run と compare、`scripts/bench_gate.py` を実行する。
  SF=1 の 12 スイートで DuckDB と比較し、ウォーム時の純粋な `exec_ms` を主指標とする。
  計画・コンパイル時間、幾何平均、中央値、p90、勝率、最大改善 1 件を除いた結果、単一・複数スレッドの伸び、
  ピーク RSS、未追跡分、spill 量、失敗・未完走も残す。行数差・結果差はゼロを要求する。
  主要な測定を [BenchmarkHistory](../../BenchmarkHistory.md) に記録する。SF=300 は SF=100 の全クエリで勝った後に進める。

## 7. W2.2 組込み関数の棚卸し

[関数レジストリ](../../expression/function_registry.hpp) の `kUnknown` を除く 286 ID を一度ずつ分類する。固定名は先頭の登録名、動的な EXTRACT は列挙名を使う。別名は二重に数えない。

[EveryDeclaredBuiltinSignatureFormsAStage](../../expression/jit_test.cpp) は INT64、DOUBLE、VARCHAR、BYTES、DATE、NUMERIC の 1〜3 引数を順序付きで列挙する。[BuiltinResult](../../expression/lamb_scalar.hpp) が受け付けた 127 ID、325 シグネチャで入力命令と呼出命令を検証し、LLVM 有効時にコンパイルした。下表の括弧は引数型の組合せ数を表す。専用命令の 7 ID は [Match](../../executor/detail/high_program.cpp) の分岐を別に集計した。

残り 152 ID はこの二経路の対象外だが、Wave E.2 では `TileBuiltinRegistry`（非制御 279/279 ID）および `LambProjectionStage::tile_calls`（`cd3c1eb9`）経由で `ProjectOp` の `TinylambCallBuiltinTileWithSpec`（`974ff207`）へ接続済み（`__row_struct`・`__between`・入れ子引数・動的間隔引数・`ParameterSlot` はフェイルクローズ）。個別のインライン化および全型・全照合の AST 差分確認は継続対象とする。移行時には各関数で AST 差分、未選択行、エラー、再束縛、可変長結果の寿命を検査する。

[CalendarUnitsPreserveNullDefaultsAndErrors と CalendarThirdArgumentRebindsWithoutRecompilation](../../executor/high_ir_test.cpp) は DATE と可変長引数を混ぜた呼出しで、単位の NULL、無効な指定、非選択行、曜日の列読み、同一カーネルでの再束縛を確認する。

[PaddingUsesInputUnitsAndPreservesErrorOrder](../../executor/high_ir_test.cpp) は LPAD と RPAD の全 12 シグネチャで AST とステージの結果を照合する。文字とバイトの違い、混在パターン、負数、長さ 0、NULL、不正な継続バイト、出力長の制限、NULLIFERROR での回復を含む。

[ReplaceSharesDynamicArgumentsAndBindsLiteralReplacement](../../executor/high_ir_test.cpp) は STRING と BYTES の全 8 通りについて列とリテラルの第 3 引数、同一の呼出しの共有、NULL、空の検索語、長い値、埋め込み NUL と選択行を AST・通常評価・LLVM で比較する。[FunctionCallTest](../../expression/function_call_test.cpp) では返り値の型と 4 GiB に展開する置換の確保前の拒否を検査する。

[ReverseStagesPreserveBytesAndUtf8Boundaries](../../executor/high_ir_test.cpp) は NULL、空、埋め込み NUL、孤立した継続バイト、長い文字列を重複・並べ替えた選択で比較する。[ReverseAndTrimKeepByteResults](../../expression/function_call_test.cpp) は単一・二入力スキーマで静的な戻り型と評価結果を確認する。

### 専用の分岐・エラー処理命令（7 ID）

`coalesce`, `if`, `iferror`, `ifnull`, `iserror`, `nullif`,
`nulliferror`

[EncodingStagesChangeResultTypeAndReplayDecodeFailures](../../executor/high_ir_test.cpp) は HEX、Base32、Base64 の入出力型、再変換、IFERROR、無効な入力を含む選択を検査する。[DecodersKeepPaddingAndOddHexSemantics](../../expression/function_call_test.cpp) は奇数桁の HEX、Base32 の小文字と最初の `=` 以降、Base64 の空白とパディングを固定する。

[Utf8RepairRequiresBytesAndPreservesEmbeddedZeros](../../executor/high_ir_test.cpp) で BYTES 限定の型検査、UTF-8 の途切れ、埋め込み NUL、NULL、選択行の重複と変換後の LENGTH を検査する。

[ExplicitNumericCastLeavesPredicateDomain](../../executor/high_ir_test.cpp) は比較結果と BOOL 列を INT64・FLOAT64・NUMERIC に変換し、算術への接続、非選択行、NULL、子のオーバーフローを通常評価と LLVM で検査する。[BooleanCastsPreserveUnknownAndFirstFailure](../../expression/differential_test.cpp) は文字列からの BOOL 変換と数値変換を重ね、内側と外側で SAFE_CAST の位置を交換する。

[正規表現の置換試験](../../common/regex_guard_test.cpp) は確保前のサイズ上限、取消し、借用、空一致と後方参照を検証する。[ステージ試験](../../executor/high_ir_test.cpp) は入力順、パターンと置換の再束縛、予算不足を検査し、[差分試験](../../expression/differential_test.cpp) は不正なパターンと置換を短絡・回復の内側で評価する。

[RegexBuiltinsRespectMasksNullsAndRecovery](../../executor/high_ir_test.cpp) は動的なパターンと開始位置で、非選択行、無効な式、UTF-8、埋め込み NUL、空の一致と不参加、長い借用結果を確認する。[RegexStagesRespectNullsGuardsAndRecovery](../../expression/differential_test.cpp) では選択・射影、ワーカー、短絡、エラー回復を比較する。

[TextBoolCastsKeepPredicateAndMaskInvalidRows と NumericBoolCastsKeepUnknownAndOperandFailures](../../executor/high_ir_test.cpp) は同一入力からの BOOL と INT64 の変換、埋め込み NUL、NaN、負のゼロ、NUMERIC、静的 NULL、変換前の失敗を検査する。[BooleanCastsPreserveUnknownAndFirstFailure](../../expression/differential_test.cpp) は AND・OR、IFERROR、COALESCE で評価順と最初のエラー文を照合する。

[DateOffsetsCheckRangeBeforePublishingDays](../../executor/high_ir_test.cpp) は日付の格納上限・下限を 1 日越える加減算、整数の両端、NULL、IFERROR と ISERROR を検査する。[DateArithmeticComposesWithCastsAndCheckedReplay](../../expression/differential_test.cpp) では日付の差、比較、CAST と組み合わせ、再実行時に最初の失敗の種別とメッセージが AST に一致することを要求する。

[DateTextCastsRespectMasksAndChildErrors と DateWordCastsDistinguishCivilAndStorageBounds](../../executor/high_ir_test.cpp) は日付文字列、時刻付きの定数、不正な閏日、埋め込み NUL、整数日数の両端、紀元前の DATE を AST と照合する。通常評価と LLVM で短絡、変換失敗の回復、変換前の加算オーバーフローの伝播を検査する。

[NumericBuiltinsPreserveScaleAndCheckedArguments と NumericSafeMathWithDoubleInEitherPosition](../../executor/high_ir_test.cpp) は小数桁、引数の左右、重複選択、ゼロ除算と子の失敗を検査する。[NumericArithmeticComparisonCastAndBoundaries](../../expression/differential_test.cpp) は組込みをステージに束縛し、AST、書換え、VM と照合する。

`NumericCastPrecisionAndScaleSurviveKernelReuse` と `NumericTextCastsRespectMasksAndRecoverConversionErrors` は精度・小数桁を変更して再実行し、丸めによる桁上がり、子の失敗、文字列の指数表記、非選択行、SAFE_CAST を検査する。`NumericCastValidatesTargetImmediate` は命令の不正な型指定を拒否する。

NUMERIC の追加分は既存 5 ID の単項シグネチャである。[HighProgramTest](../../executor/high_ir_test.cpp) は AST と通常評価・LLVM の係数の上位、下位、小数桁、NULL とエラーを比較する。選択行の順序、リテラル再束縛、分岐、変換、オーバーフローも対象とする。`NumericOperandsKeepEveryDigitAndScale` では NUMERIC 同士と INT64 との両方向の `NULLIF`、右辺のゼロ除算も検査する。[NumericArenaFailureCannotBeCaughtByIsError](../../expression/jit_test.cpp) は NULL 行の読み飛ばしとメモリ不足の伝播を検査する。

### kCallBuiltin（127 ID）

`__bit_and` (1), `__bit_or` (1), `__bit_xor` (1), `__shift_left` (1), `__shift_right` (1), `abs` (3),
`acos` (2), `add_months` (1), `ascii` (2), `asin` (2), `atan2` (4), `atan` (2),
`bit_count` (1), `byte_left` (1), `byte_length` (2), `byte_reverse` (1), `byte_right` (1), `byte_strpos` (2),
`byte_regexp_extract` (2), `byte_regexp_instr` (2), `byte_regexp_match` (1), `byte_regexp_replace` (1),
`byte_substr` (2), `cbrt` (2), `ceil` (3), `ceiling` (3), `char_length` (2), `character_length` (2),
`concat` (2), `contains_substr` (1), `cos` (2), `cosh` (2), `cot` (2), `coth` (2),
`csc` (2), `csch` (2), `date_diff` (1), `date_from_unix_date` (1), `date_trunc` (1), `degrees` (2), `div` (4), `ends_with` (2),
`exp` (2), `extract_day` (1), `extract_dayofweek` (1), `extract_dayofyear` (1), `extract_hour` (1), `extract_isoweek` (1),
`extract_isoyear` (1), `extract_microsecond` (1), `extract_millisecond` (1), `extract_minute` (1), `extract_month` (1), `extract_nanosecond` (1),
`extract_quarter` (1), `extract_second` (1), `extract_week` (1), `extract_weekday` (1), `extract_year` (1), `floor` (3),
`from_base32` (2), `from_base64` (2), `from_hex` (2), `greatest` (10), `ieee_divide` (4), `instr` (1),
`is_inf` (3), `is_nan` (3), `last_day` (2), `least` (10), `left` (2), `length` (2),
`ln` (2), `log10` (2), `log` (6), `lower` (2), `lpad` (6), `ltrim` (4), `mod` (4), `months_between` (1), `next_day` (1),
`octet_length` (2), `pow` (4), `power` (4), `radians` (2), `regexp_contains` (1), `regexp_extract` (4),
`regexp_instr` (4), `regexp_match` (2), `regexp_replace` (2), `regexp_substr` (4), `repeat` (2), `replace` (8), `reverse` (2),
`right` (2), `round` (6), `rpad` (6), `rtrim` (4), `safe_add` (9), `safe_convert_bytes_to_string` (1), `safe_divide` (9),
`safe_multiply` (9), `safe_negate` (3), `safe_subtract` (9), `sec` (2), `sech` (2), `sign` (3),
`sin` (2), `sinh` (2), `sqrt` (2), `starts_with` (2), `strpos` (4), `substr` (4),
`substring` (4), `tan` (2), `tanh` (2), `to_base32` (2), `to_base64` (2), `to_hex` (2),
`trim` (4), `trunc` (6), `truncate` (6), `unicode` (1), `unix_date` (1), `upper` (2), `utf8_left` (1),
`utf8_right` (1)

### 内部演算・プロトコルバッファ（19 ID）

`$proto_enum_guard`, `$proto_field_guard`, `$proto_repeated_guard`, `__between`, `__bool_tag__`, `__cast_vector`,
`__get_extension`, `__get_field_safe`, `__pipe_concat`, `__proto_new`, `__proto_set`, `__quantified__`,
`__row_struct`, `__safe_cast_vector`, `__struct_json__`, `__struct_set`, `__value_table_proto`, `__value_table_proto_existing`,
`__value_table_value`

### 配列・位置・ベクトル（20 ID）

`array_concat`, `array_element_offset`, `array_element_ordinal`, `array_element_safe_offset`, `array_element_safe_ordinal`, `array_first`,
`array_includes`, `array_includes_all`, `array_includes_any`, `array_is_distinct`, `array_last`, `array_length`,
`array_reverse`, `array_slice`, `array_to_string`, `cosine_distance`, `element`, `euclidean_distance`,
`offset`, `ordinal`

### JSON と緩い型変換（25 ID）

`json_array`, `json_array_length`, `json_exists`, `json_extract`, `json_extract_array`, `json_extract_scalar`,
`json_extract_string_array`, `json_insert`, `json_keys`, `json_object`, `json_query`, `json_query_array`,
`json_remove`, `json_replace`, `json_set`, `json_type`, `json_value`, `json_value_array`,
`lax_bool`, `lax_float64`, `lax_int64`, `lax_string`, `parse_json`, `to_json`,
`to_json_string`

### 時刻・日付・期間（48 ID）

`current_date`, `current_datetime`, `current_time`, `current_timestamp`, `date`, `date_add`,
`date_bucket`, `date_sub`, `datetime`, `datetime_add`,
`datetime_bucket`, `datetime_diff`, `datetime_sub`, `datetime_trunc`, `extract_date`, `extract_datetime`,
`extract_time`, `kExtractWeekWithParam`, `kExtractOther`, `format_date`, `format_datetime`, `format_time`,
`format_timestamp`, `generate_date_array`, `generate_timestamp_array`, `justify_days`, `justify_hours`, `justify_interval`,
`make_interval`, `parse_date`, `parse_datetime`, `parse_time`, `parse_timestamp`,
`time`, `time_add`, `time_diff`, `time_sub`, `time_trunc`, `timestamp`,
`timestamp_add`, `timestamp_bucket`, `timestamp_diff`, `timestamp_sub`, `timestamp_trunc`, `unix_micros`,
`unix_millis`, `unix_seconds`, `week`

### 正規表現（3 ID）

`byte_regexp_extract_all`, `regexp_extract_all`, `regexp_extract_groups`

### 文脈・乱数・明示的エラー（5 ID）

`current_user`, `error`, `rand`, `session_user`, `user`

### 残る文字列・変換・その他（32 ID）

`bit_cast_to_int64`, `bit_cast_to_uint64`, `bool`, `chr`, `code_points_to_bytes`, `code_points_to_string`,
`collate`, `edit_distance`, `farm_fingerprint`, `float64`, `format`, `generate_array`,
`generate_series`, `generate_uuid`, `get_field`, `hll_count.extract`, `initcap`, `int64`,
`md5`, `normalize`, `normalize_and_casefold`, `pi`,
`search_substring`, `sha1`, `sha256`,
`sha512`, `soundex`, `split`, `split_substr`, `string`, `to_code_points`,
`translate`
