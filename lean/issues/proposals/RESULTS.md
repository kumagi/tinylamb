# 提案の検証結果

全 7 件について、`sorry`・`native_decide`・`maxHeartbeats 0` なしの単一モジュールとして仕様と証明を統合し、[`TinylambOpt.lean`](../../TinylambOpt.lean) および [`CheckProofs.lean`](../../CheckProofs.lean) から全件監査しています。

| 提案 | 状態 | 証明モジュール |
| --- | --- | --- |
| [GROUPING SETS を最細粒度の状態から合成する](grouping-sets-state-reuse.md) | 証明済み | [`TinylambOpt/Execution/GroupingSetsReuse.lean`](../../TinylambOpt/Execution/GroupingSetsReuse.lean) |
| [FILTER 付き集約の段階評価と分割結合](filter-aggregate-contract.md) | 証明済み | [`TinylambOpt/Execution/FilterAggregateContract.lean`](../../TinylambOpt/Execution/FilterAggregateContract.lean) |
| [DISTINCT 集約のマージ契約](distinct-agg-merge-contract.md) | 証明済み | [`TinylambOpt/Optimizer/DistinctAggMergeContract.lean`](../../TinylambOpt/Optimizer/DistinctAggMergeContract.lean) |
| [非対応式の Tier 分割と生成コードの翻訳検証](generated-expr-tier-split.md) | 証明済み | [`TinylambOpt/JitSimd/GeneratedExprTierSplit.lean`](../../TinylambOpt/JitSimd/GeneratedExprTierSplit.lean) |
| [QUALIFY と WHERE の交換条件](qualify-pushdown.md) | 証明済み | [`TinylambOpt/Optimizer/QualifyPushdown.lean`](../../TinylambOpt/Optimizer/QualifyPushdown.lean) |
| [DISTINCT ON を group ごと top-1 状態に落とす](distinct-on-top1.md) | 証明済み | [`TinylambOpt/Execution/DistinctOnTop1.lean`](../../TinylambOpt/Execution/DistinctOnTop1.lean) |
| [順序集合集約 PERCENTILE_DISC の二つの定義](ordered-set-percentile.md) | 証明済み | [`TinylambOpt/Execution/OrderedSetPercentile.lean`](../../TinylambOpt/Execution/OrderedSetPercentile.lean) |
