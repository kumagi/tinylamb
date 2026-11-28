import TinylambOpt.ResearchProofs.SharedPairs.Pair_bf162c9906
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option linter.unusedSimpArgs false
set_option linter.deprecated false



/-!
# SegmentedDistinctAcrossRangeSeams

Distinct counts over adjacent sorted user slices add except for one possible
duplicate at the seam. Counting equal-adjacent pairs makes the correction
exact, so the executor can merge per-range distinct counts without rescanning
either range.
-/


namespace TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_SegmentedDistinctAcrossRangeSeams
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bf162c9906.V1 (adjEq adjEq_append adjEq_cons adjEq_le_length eraseDups_cons_length eraseDups_length_sorted head_le_of_mem_sorted nodup_eraseDups nodup_length_eq_of_mem_iff nodup_length_le_of_mem seam seam_cons_cons seam_eq_if)

open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates



set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false















theorem sound : TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates.SegmentedDistinctAcrossRangeSeams.Goal := by
  intro a b h
  have hab := List.pairwise_append.mp h
  rw [eraseDups_length_sorted (a ++ b) h]
  rw [eraseDups_length_sorted a hab.1]
  rw [eraseDups_length_sorted b hab.2.1]
  rw [adjEq_append]
  rw [seam_eq_if]
  simp only [List.length_append]
  have hab_adj := adjEq_le_length (a ++ b)
  have ha_adj := adjEq_le_length a
  have hb_adj := adjEq_le_length b
  have hsum_le : adjEq a + adjEq b + (if a.getLast?.isSome && a.getLast? == b.head? then 1 else 0) ≤
      (a ++ b).length := by
    rw [← seam_eq_if]
    rw [← adjEq_append]
    exact hab_adj
  have hdeq : adjEq (a ++ b) = adjEq a + adjEq b +
      (if a.getLast?.isSome && a.getLast? == b.head? then 1 else 0) := by
    rw [adjEq_append, seam_eq_if]
  have hlenab : (a ++ b).length = a.length + b.length := by simp
  omega
end TinylambOpt.ResearchProofs.QueryRewrites.EncodedScanAggregates.Goal_SegmentedDistinctAcrossRangeSeams
