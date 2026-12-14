# `TinylambOpt` — Lean 4 による `tinylamb` 形式検証スイート

`tinylamb` のスカラー式・Cascades 論理書き換え、ベクトル化実行・OOC スピル、分岐なし LLVM JIT / SIMD、LIKE・正規表現、TLCS / PAX 圧縮ストレージ、MVCC・WAL リカバリ・S3 耐久性、および分散 MPP（`flock`）の**非自明な正しさ・最適化不変条件**を機械証明する Lean 4 プロジェクトです。

- **完全カーネル監査**: `CheckProofs.lean` が `TinylambOpt.*` と `flock.*` の **全モジュール 100%** を走査し、`sorryAx`・独自 `axiom`・`native_decide` が **0 件** であること、および `bv_decide` 依存宣言数が明示上限内であることを検証します。
- **エラボレータ健全性**: `scripts/check_unimported_proofs.py` が未 import モジュール 0 件、`sorry`/`admit`/`native_decide`/`set_option maxHeartbeats 0` 0 件、重複ファイル 0 件を保証します。

## セットアップ & 検証コマンド

ツールチェイン（`elan` + `lean/lean-toolchain` 指定の Lean `v4.36.0`）が `~/.elan/bin`（または `PATH`）にあれば、1 コマンドで全ビルド・デモ・公理監査・衛生検査を実行できます：

```bash
cd lean
bash scripts/verify_lean_goals.sh
```

個別に実行する場合：

```bash
cd lean
lake build                       # TinylambOpt, demo, CheckProofs, flock をビルド
lake exe demo                    # 具体データでの反例・書き換え比較デモを実行
lake env lean CheckProofs.lean   # 全宣言のカーネル公理監査を実行
python3 scripts/check_unimported_proofs.py
```

## ディレクトリ構成（7 カテゴリ + `flock/`）

依存方向（下位基盤 → 上位利用）は `Algebra → Optimizer → {Execution, JitSimd} → Storage` および `Algebra → Transactions` の非巡回 DAG で、`TextMatch` と `flock` は他カテゴリに依存しない独立レイヤです。

| ディレクトリ | 主な検証対象 | 代表モジュール |
| --- | --- | --- |
| [`TinylambOpt/Algebra/`](TinylambOpt/Algebra/) | Kleene 三値論理、IEEE-754 浮動小数点恒等式、Bag 関係代数、可換モノイド集約・有限 Fubini、キーグルーピング・NULL 許容 `SUM` | `ThreeValued`, `FloatIdentities`, `BagRel`, `AggBase`, `KeyGrouping`, `NullableSum` |
| [`TinylambOpt/Optimizer/`](TinylambOpt/Optimizer/) | Cascades 論理書き換え、外部結合→反結合/内部結合、M:N・LEFT JOIN 事前集約、`AVG`/`MIN`/`MAX`/`HAVING`/`DISTINCT`、Window/TopN/相関除去、`ROLLUP`/フィルタ移送、`QUALIFY`、プランキャッシュ無効化、ネスト `UNION`/`GROUP BY` 書き換え | `OuterJoinToAntiJoin`, `JoinPreaggregation`, `AvgMinMaxHavingDistinct`, `NullRejectionAndGroupRewrites`, `SetJoinAndScalarRewrites`, `WindowTopNDecorrelate`, `ScalarOverflowAndCoreAlgebra`, `UnionAndJoinRewrites`, `GroupKeyAndDictionaryRewrites`, `JoinAndAggregatePushdown`, `PredicateAndRelationalLowering`, `RollupAndJoinFilterRewrites`, `PlanCacheToggleInvalidation`, `QualifyPushdown`, `NestedUnionSumFolding`, `GroupBeforeExprRewrite` |
| [`TinylambOpt/Execution/`](TinylambOpt/Execution/) | ベクトル化結合・枝刈り、商バケット Top-K、`INT64` 検査付き事前集約、辞書式 Top-N ブロックフェンス、`WITH TIES` / `DISTINCT ON` / `GROUPING SETS` / `FILTER` / `PERCENTILE_DISC`、安定基数ソート・パック順序キー、相関サブクエリ・スライディングウィンドウ、OOC 基数再実行・Bloom エポック・WCO ハイパージョイン、PGWire チャンク変換 | `VectorizedJoinAndPruning`, `CountBoundsAndBlockAggregates`, `CheckedEagerSum`, `TopNBlockFence`, `OuterFetchTies`, `StableRadix`, `PackedOrderKey`, `IntervalCountSweep`, `QuantifiedRangeSummary`, `SkylineAntiJoin`, `WindowDistinctInverse`, `SlidingWindowRetraction`, `AdaptiveRadixReplay`, `AsofSnapshotFrontier`, `NullAwareHyperjoin`, `ColumnarToPgWireChunkedFramingEquiv` |
| [`TinylambOpt/JitSimd/`](TinylambOpt/JitSimd/) | 64 行ビットスライス三値論理・分岐なし `ABS`/除数サニタイズ・Predicated SSA If-Conversion・Filter→Project→SUM 融合、`BitVec 64` 符号付き区間変換・オーバーフローガード・逆数除剰余、プレフィックス和包絡線、SIMD 衝突集約・エラー投票・ガードページ境界、LLVM IR 翻訳検証 | `BranchlessJitCodegen`, `SimdInRange`, `SimdGroupConflicts`, `DeoptResume`, `FirstErrorBallot`, `MaskedLoadTail`, `ReciprocalDivMod`, `RowInMask`, `PrefixSumEnvelope`, `WordOverflowGuards`, `IrTranslationValidation`, `RuntimePredicateDag`, `VectorTailPage`, `GeneratedExprTierSplit` |
| [`TinylambOpt/TextMatch/`](TinylambOpt/TextMatch/) | `LIKE`（任意長セグメント連鎖・複数ワード Shift-And・UTF-8 `_` 高速経路・TLCS 32 レーン連結文字列検索・境界対応部分文字列検索・trigram スキップ）、正規表現（Thompson NFA・ビット集合 NFA・端から端の検索同値・必須リテラル抽出・貪欲キャプチャ優先順位・タグ付き DFA 決定化・キャッシュ版管理・ブロック DFA 要約） | `LikeSegmentChain`, `LikeShiftAnd`, `LikeUnderscore`, `PhysicalJitFusion`, `BoundaryAwareSubstringSearch`, `ThompsonFragment`, `RegexBitsetNfa`, `ThompsonSearch`, `RegexMandatoryLiteral`, `RegexCapturePriority`, `RegexTaggedDeterminize`, `RegexCacheVersion`, `DfaBlockSummary` |
| [`TinylambOpt/Storage/`](TinylambOpt/Storage/) | 4 値 BlockKleene・MVCC Snapshot ZoneMap・Bloom ブロック交差・RLE ランスキップ・遅延辞書キャッシュ、XOR ビット幅区間・エクステント結合最小コスト・グレゴリオ暦範囲・インデックス原像、**TLCS 8 種可逆圧縮コーデック**（[`Compression/`](TinylambOpt/Storage/Compression/)）、**PAX チャンクコーデック＆圧縮列直接 JIT 4 層**（[`PaxChunk/`](TinylambOpt/Storage/PaxChunk/)） | `BlockKleene`, `SnapshotZoneMap`, `BloomBlockIntersection`, `RleRunSkip`, `BitwiseXorInterval`, `ExtentCoalescing`, `GregorianCalendarRanges`, `IndexPreimages`, `Compression/*`, `PaxChunk/*` |
| [`TinylambOpt/Transactions/`](TinylambOpt/Transactions/) | MVCC コンパクション pin・スナップショット二索引交差・GC 起床フェンス、同時待機サイクル検出、WAL 破棄要約・チェックポイント TLCS 境界、**S3 WAL 耐久性 6 モジュール**（[`S3Durability/`](TinylambOpt/Transactions/S3Durability/)）、**RDBMS コア正しさ 16 モジュール**（[`Correctness/`](TinylambOpt/Transactions/Correctness/)：memcomparable VARCHAR、IEEE-754 `DOUBLE IN`、MVCC 公開水位、二相 WAL 復旧、MERGE/FK、ソート再試行反例等） | `MvccCompactionPin`, `SnapshotIndexIntersect`, `MvccGcWakeup`, `DeadlockCycleInstant`, `WalDestroySummary`, `WalCheckpointTlcsBoundary`, `S3Durability/*`, `Correctness/*` |
| [`flock/`](flock/) | 分散読み取り専用 MPP（`cloud/flock/`）のストリーミングワイヤ検証・ホットキー分割切替・Prepare バリア・部分 `COUNT` 集約・PGWire/クライアント採用・リトライ可能 Lambda スキャン | `ReplayWire`, `SkewCutover`, `StreamingReplay`, `BuildPrepare`, `StartFence`, `GatherCount`, `PgwireCount`, `ClientCount`, `DurableCount`, `LambdaScan`, `SnapshotRanges` |

## ルートファイル・スクリプト・仕様記録

- [`TinylambOpt.lean`](TinylambOpt.lean): 全 7 カテゴリを束ねるアンブレラモジュール
- [`CheckProofs.lean`](CheckProofs.lean): `TinylambOpt.*` と `flock.*` 全件のカーネル公理監査（`native_decide = 0`・`bv_decide` 上限管理）
- [`Main.lean`](Main.lean): `lake exe demo` 用の具体例・反例比較エントリポイント
- [`scripts/verify_lean_goals.sh`](scripts/verify_lean_goals.sh) / [`scripts/check_unimported_proofs.py`](scripts/check_unimported_proofs.py): CI（`.github/workflows/lean.yml`）と共通の検証スクリプト
- [`issues/README.md`](issues/README.md) / [`issues/AUDIT.md`](issues/AUDIT.md) / [`issues/RESULTS.md`](issues/RESULTS.md) / [`issues/proposals/README.md`](issues/proposals/README.md): コア課題・SQL 拡張提案・`DatabaseCorrectness` 実測の仕様記録

## C++ コードとの対応規約

Lean で検証済みの各 C++ ルール・カーネルには対応する定理コメントを付与します：

```cpp
// Lean proof: lean/TinylambOpt/<Category>/<File>.lean (<theorem_names>)
```
