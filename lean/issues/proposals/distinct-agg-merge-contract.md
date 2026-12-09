# DISTINCT 集約のマージ契約

## 提案する命題

`COUNT(DISTINCT x)` / `SUM(DISTINCT x)` を分割並列で計算するとき、部分状態が「見た値の集合」なら和集合を取って再度冪等化すれば全体結果と一致する。部分状態が件数だけなら不一致になり得る。

[ProposedGoals/DistinctAggMergeContract.Goal](../../TinylambOpt/ProposedGoals/DistinctAggMergeContract.lean) は任意のパーティション列について `mergePartial` の `values` / `sumValues` と `parts.flatten` のそれが一致することを要求する。**モデル上の注意**: Goal 側の `dedup` は `none`（`NULL`）を 1 グループとして保持するため、`values [some 1, none, some 1, none, some 2] = 3` となる一方、`sumValues` の `addOpt` は `none` を加算せず無視する。SQL の `COUNT(DISTINCT x)`（および `executor/detail/aggregate_accumulator.cpp`）は `NULL` を集合から除外して数えないため、並列 `COUNT(DISTINCT)` の根拠として引用する場合は事前に `NULL` を除外した入力（または非 NULL 列）に限定する必要がある。

## モデルと適用条件

値は `Option Int` で、Lean モデル上の `dedup` は `none`（`NULL`）も含めた重複排除列として保持し（`NULL` は 1 要素）、`sumValues` のみ `none` を無視する（C++ 側の `executor/detail/aggregate_accumulator.cpp` は `NULL` を早期 return で除外する）。Sketch による近似は対象外（偽陽性は I/O だけに効く別命題）。

## 回帰例

`[1,2]` と `[2,3]` の部分件数は 2+2=4 だが全体の distinct 件数は 3。`naiveCountSum` が 4 になることを fixture で固定する。

## 実装との照合先

TODO.md の「DISTINCT / 順序依存 / FILTER 付き集約は merge 契約が無い限り並列拒否を維持」。
