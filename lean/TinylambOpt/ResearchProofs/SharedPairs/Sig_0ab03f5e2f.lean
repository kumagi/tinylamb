import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup eraseDups_nodup sum_eq_of_nodup_mem sum_map_filter_eq)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

namespace V1
abbrev B := bag

theorem mem_keys_of_mem_expand (d ids : List Nat) (k : Nat) :
    k ∈ B.expand (d, ids) → k ∈ B.keys (d, ids) := by
  intro h
  change k ∈ ids.filterMap (fun i => d[i]?) at h
  rw [List.mem_filterMap] at h
  rcases h with ⟨i, hi, hik⟩
  change k ∈ d
  rw [List.getElem?_eq_some_iff] at hik
  rcases hik with ⟨hlt, heq⟩
  rw [← heq]
  exact List.getElem_mem hlt

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f
