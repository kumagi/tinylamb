import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5e805c5e56
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup eraseDups_nodup sum_eq_of_nodup_mem sum_map_filter_eq)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay

namespace V1
abbrev B := bag

theorem mem_keys_of_mem_expand (n d : Nat) (es : List (Nat × Nat)) (k : Nat) :
    k ∈ B.expand (n, d, es) → k ∈ B.keys (n, d, es) := by
  intro h
  change k ∈ (List.range n).map (fun i => (es.lookup i).getD d) at h
  rw [List.mem_map] at h
  rcases h with ⟨i, hi, rfl⟩
  rcases hlk : es.lookup i with _ | v
  · change d ∈ d :: es.map Prod.snd
    simp
  · change v ∈ d :: es.map Prod.snd
    simp only [List.mem_cons]
    right
    rw [List.lookup_eq_some_iff] at hlk
    rcases hlk with ⟨l1, l2, hes, hno⟩
    rw [hes]
    simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5e805c5e56
