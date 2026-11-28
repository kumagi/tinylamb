import TinylambOpt.ResearchProofs.SharedPairs.Pair_bbe156f1ba
import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

/-!
Proof contribution for ResourcePolicies_ClusteredPages_SplitPhysicalReadEnvelope. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_SplitPhysicalReadEnvelope
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bbe156f1ba.V1 (align_add align_add_le align_eq_of_dvd align_le_of_le_of_dvd align_le_self align_mono align_split_envelope candidate_merge_left candidate_merge_right max?_le_max?_append_left max?_le_max?_append_right min?_le_min?_append_left min?_le_min?_append_right)

open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

open TinylambOpt.ResearchGoals.Compression.Wire














theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages.SplitPhysicalReadEnvelope.Goal := by
  intro a b h u lo hi hu
  unfold physicalCost physical
  simp only [List.filter, List.map, List.sum_cons, List.sum_nil]
  by_cases hca : candidate lo hi a = true
  · have hcm := candidate_merge_left (a:=a) (b:=b) (lo:=lo) (hi:=hi) hca
    by_cases hcb : candidate lo hi b = true
    · simp [hca, hcb, hcm]
      rw [← Nat.add_assoc h a.bytes b.bytes]
      have he := align_split_envelope h u a.bytes b.bytes hu
      omega
    · simp [hca, hcb, hcm]
      rw [← Nat.add_assoc h a.bytes b.bytes]
      have he := align_mono u (h + a.bytes) (h + a.bytes + b.bytes) (by omega)
      omega
  · by_cases hcb : candidate lo hi b = true
    · have hcm := candidate_merge_right (a:=a) (b:=b) (lo:=lo) (hi:=hi) hcb
      simp [hca, hcb, hcm]
      rw [← Nat.add_assoc h a.bytes b.bytes]
      have he := align_mono u (h + b.bytes) (h + a.bytes + b.bytes) (by omega)
      omega
    · by_cases hcm : candidate lo hi ⟨a.keys ++ b.keys, a.bytes + b.bytes⟩ = true <;>
        simp [hca, hcb, hcm]

end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ClusteredPages.Goal_SplitPhysicalReadEnvelope
