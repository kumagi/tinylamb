import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup eraseDups_nodup sum_eq_of_nodup_mem sum_map_filter_eq)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees

namespace V1
abbrev B := bag

theorem mem_keys_of_mem_expand (es : List (Nat × Nat)) (k : Nat) :
    k ∈ B.expand es → k ∈ B.keys es := by
  intro h
  change k ∈ es.flatMap (fun (a,b) => [a,b]) at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨⟨a,b⟩, hes, hk⟩
  change k ∈ es.map Prod.fst ++ es.map Prod.snd
  simp only [List.mem_append, List.mem_map]
  simp at hk
  rcases hk with hka | hkb
  · exact Or.inl ⟨(a,b), hes, hka.symm⟩
  · exact Or.inr ⟨(a,b), hes, hkb.symm⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4
