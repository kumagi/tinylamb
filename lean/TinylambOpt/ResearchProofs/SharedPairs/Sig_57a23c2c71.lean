import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_57a23c2c71
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
theorem filter_mem_length_eq (xs ys : List Nat) (p : Nat → Bool)
    (hxs : xs.Nodup) (hys : ys.Nodup) :
    (xs.filter (fun i => decide (i ∈ ys) && p i)).length =
      (ys.filter (fun i => decide (i ∈ xs) && p i)).length := by
  have hm : (xs.filter (fun i => decide (i ∈ ys))).Perm
      (ys.filter (fun i => decide (i ∈ xs))) := by
    apply (List.perm_ext_iff_of_nodup (hxs.filter _) (hys.filter _)).mpr
    intro i
    simp only [List.mem_filter, decide_eq_true_eq]
    exact ⟨fun h => ⟨h.2, h.1⟩, fun h => ⟨h.2, h.1⟩⟩
  have hp := hm.filter p
  have hl : xs.filter (fun i => decide (i ∈ ys) && p i) =
      (xs.filter (fun i => decide (i ∈ ys))).filter p := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro i hi
    by_cases hmem : i ∈ ys <;> by_cases hpi : p i <;> simp [hmem, hpi]
  have hr : ys.filter (fun i => decide (i ∈ xs) && p i) =
      (ys.filter (fun i => decide (i ∈ xs))).filter p := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro i hi
    by_cases hmem : i ∈ xs <;> by_cases hpi : p i <;> simp [hmem, hpi]
  rw [hl, hr]
  exact hp.length_eq

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_57a23c2c71
