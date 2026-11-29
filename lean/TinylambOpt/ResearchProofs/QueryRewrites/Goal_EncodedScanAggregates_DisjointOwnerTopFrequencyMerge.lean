import TinylambOpt.ResearchProofs.SharedPairs.Pair_854b4e2880
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates
import TinylambOpt.ResearchProofs.SharedPairs.Sig_325d9f4485

set_option linter.unusedSimpArgs false
set_option linter.deprecated false


/-!
Disjoint owner top-frequency merge: shard-local descending top-ten frequency
lists suffice for the global top ten when each owner belongs to at most one
shard. This justifies replacing a global scan over all owners with a merge of
already-completed per-shard aggregates, preserving the modeled result.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_DisjointOwnerTopFrequencyMerge
open TinylambOpt.ResearchProofs.SharedPairs.Sig_325d9f4485.V1 (bestD_flatMap_bestD counts_flatten_perm frequency_append_disjoint)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_854b4e2880.V1 (bestD bestD_append_bestD bestD_bestD bestD_eq_of_perm geNat geNat_total geNat_trans leNat leNat_total leNat_trans merge_take merge_take_left merge_take_right pairwise_sort_ge pairwise_sort_le removeAll_eq_self_of_disjoint reverse_mergeSort_eq sorted_append_bestD sorted_prefix_ge top_eq_bestD)

open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates


open TinylambOpt.ResearchGoals.QueryRewrites























theorem sound : DisjointOwnerTopFrequencyMerge.Goal := by
  intro shards hpair
  let counts := fun (xs : List Nat) => (frequency xs).map Prod.snd
  change (((shards.flatMap (fun s => ((counts s).mergeSort leNat).reverse.take 10)).mergeSort leNat).reverse.take 10) =
      (((counts shards.flatten).mergeSort leNat).reverse.take 10)
  rw [top_eq_bestD 10 (shards.flatMap (fun s => ((counts s).mergeSort leNat).reverse.take 10))]
  rw [top_eq_bestD 10 (counts shards.flatten)]
  have hfun : (fun s => ((counts s).mergeSort leNat).reverse.take 10) =
      (fun s => bestD 10 (counts s)) := by
    funext s
    exact top_eq_bestD 10 (counts s)
  rw [hfun]
  rw [bestD_flatMap_bestD]
  apply bestD_eq_of_perm 10
  exact (counts_flatten_perm shards hpair).symm

end TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_DisjointOwnerTopFrequencyMerge
