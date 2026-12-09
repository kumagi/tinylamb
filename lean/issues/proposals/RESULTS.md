# 提案の検証結果

各提案の証明・反例・実装検証の結果を記録します。全 8 件について sorry なしの
`theorem sound : Goal` が [`ProposedProofs/`](../../TinylambOpt/ProposedProofs/) に揃っており、
[`TinylambOpt.lean`](../../TinylambOpt.lean)（Lines 958–965）から import されています。

| 提案 | 状態 | 証明モジュール |
| --- | --- | --- |
| [GROUPING SETS を最細粒度の状態から合成する](grouping-sets-state-reuse.md) | 証明済み | [`ProposedProofs/GroupingSetsReuse.lean`](../../TinylambOpt/ProposedProofs/GroupingSetsReuse.lean) |
| [FILTER 付き集約の段階評価と分割結合](filter-aggregate-contract.md) | 証明済み | [`ProposedProofs/FilterAggregateContract.lean`](../../TinylambOpt/ProposedProofs/FilterAggregateContract.lean) |
| [DISTINCT 集約のマージ契約](distinct-agg-merge-contract.md) | 証明済み | [`ProposedProofs/DistinctAggMergeContract.lean`](../../TinylambOpt/ProposedProofs/DistinctAggMergeContract.lean) |
| [照合キー正規化による group/order 書き換え](collation-key-canonicalization.md) | 証明済み | [`ProposedProofs/CollationKeyCanonicalization.lean`](../../TinylambOpt/ProposedProofs/CollationKeyCanonicalization.lean) |
| [非対応式の Tier 分割と生成コードの翻訳検証](generated-expr-tier-split.md) | 証明済み | [`ProposedProofs/GeneratedExprTierSplit.lean`](../../TinylambOpt/ProposedProofs/GeneratedExprTierSplit.lean) |
| [QUALIFY と WHERE の交換条件](qualify-pushdown.md) | 証明済み | [`ProposedProofs/QualifyPushdown.lean`](../../TinylambOpt/ProposedProofs/QualifyPushdown.lean) |
| [DISTINCT ON を group ごと top-1 状態に落とす](distinct-on-top1.md) | 証明済み | [`ProposedProofs/DistinctOnTop1.lean`](../../TinylambOpt/ProposedProofs/DistinctOnTop1.lean) |
| [順序集合集約 PERCENTILE_DISC の二つの定義](ordered-set-percentile.md) | 証明済み | [`ProposedProofs/OrderedSetPercentile.lean`](../../TinylambOpt/ProposedProofs/OrderedSetPercentile.lean) |
