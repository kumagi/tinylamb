# DISTINCT 集約のマージ契約

## 提案する命題

`COUNT(DISTINCT x)` / `SUM(DISTINCT x)` を分割並列で計算するとき、部分状態が「見た値の集合」なら和集合を取って再度冪等化すれば全体結果と一致する。部分状態が件数だけなら不一致になり得る。

[ProposedGoals/DistinctAggMergeContract.Goal](../../TinylambOpt/ProposedGoals/DistinctAggMergeContract.lean) は任意のパーティション列について `mergePartial` の非 NULL distinct 値集合と `parts.flatten` のそれが一致することを要求する。SQL 意味論（および `executor/detail/aggregate_accumulator.cpp`）に従い、`NULL` は distinct 集合へ含めず無視する。

## モデルと適用条件

値は `Option Int` で、`NULL`（`none`）は部分状態への挿入前に除外し、非 NULL 値（`some v`）のみを重複排除した値集合として保持する。Sketch による近似は対象外（偽陽性は I/O だけに効く別命題）。

## 回帰例

`[1,2]` と `[2,3]` の部分件数は 2+2=4 だが全体の distinct 件数は 3。`naiveCountSum` が 4 になることを fixture で固定する。

## 実装との照合先

TODO.md の「DISTINCT / 順序依存 / FILTER 付き集約は merge 契約が無い限り並列拒否を維持」。
