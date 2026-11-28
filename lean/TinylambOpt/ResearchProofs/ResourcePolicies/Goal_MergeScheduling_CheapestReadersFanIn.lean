import TinylambOpt.ResearchProofs.SharedPairs.Pair_450c013503
import TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option linter.deprecated false
set_option linter.unusedVariables false
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling.CheapestReadersFanIn.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_MergeScheduling_CheapestReadersFanIn
open TinylambOpt.ResearchProofs.SharedPairs.Pair_450c013503.V1 (mem_split pairwise_head_le sum_take_le_sum_take_of_pairwise_perm)

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling


set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling




theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.MergeScheduling.CheapestReadersFanIn.Goal := by
  intro p q k mem fd out hp hq
  constructor
  · have hq1 : (q.take k).length + 1 ≤ fd := hq.1
    simp only [List.length_take] at hq1 ⊢
    have h2 : (p.mergeSort (fun a b => decide (a ≤ b))).length = p.length :=
      (List.mergeSort_perm p (fun a b => decide (a ≤ b))).length_eq
    have h3 : p.length = q.length := hp.length_eq
    omega
  · have hq2 : (q.take k).sum + out ≤ mem := hq.2
    have hperm : (p.mergeSort (fun a b => decide (a ≤ b))).Perm q :=
      (List.mergeSort_perm p (fun a b => decide (a ≤ b))).trans hp
    have hpairwise : List.Pairwise (fun a b => decide (a ≤ b) = true)
        (p.mergeSort (fun a b => decide (a ≤ b))) :=
      List.pairwise_mergeSort
        (fun a b c hab hbc => by
          have hab' : a ≤ b := by simpa using hab
          have hbc' : b ≤ c := by simpa using hbc
          simp [hab', hbc', Nat.le_trans hab' hbc'])
        (fun a b => by
          by_cases h : a ≤ b
          · simp [h]
          · have hba : b ≤ a := Nat.le_of_not_ge h
            simp [h, hba]) p
    have hsum : ((p.mergeSort (fun a b => decide (a ≤ b))).take k).sum ≤ (q.take k).sum :=
      sum_take_le_sum_take_of_pairwise_perm k
        (p.mergeSort (fun a b => decide (a ≤ b))) q hpairwise hperm
    omega
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_MergeScheduling_CheapestReadersFanIn
