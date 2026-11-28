import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

namespace V1
theorem mem_keys_of_mem_expand (d ids : List Nat) (k : Nat) :
    k ∈ bag.expand (d, ids) → k ∈ bag.keys (d, ids) := by
  intro hk
  change k ∈ ids.filterMap (fun i => d[i]?) at hk
  rw [List.mem_filterMap] at hk
  rcases hk with ⟨i, hi, hdi⟩
  change k ∈ d
  rw [List.getElem?_eq_some_iff] at hdi
  rcases hdi with ⟨hn, hget⟩
  rw [← hget]
  exact List.getElem_mem hn

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80
