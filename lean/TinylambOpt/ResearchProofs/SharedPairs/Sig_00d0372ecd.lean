import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_00d0372ecd
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem filter_range_eq (n s t : Nat) (hst : s ≤ t) :
    (List.range n).filter (fun i => decide (i < s ∨ t ≤ i)) =
      (List.range (min n s)) ++ (List.range n).drop (min n t) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, ih]
      simp only [List.filter_cons, List.filter_nil]
      by_cases hns : n < s
      · have hmins : min n s = n := by omega
        have hmins' : min (n + 1) s = n + 1 := by omega
        have hmint : min n t = n := by omega
        have hmint' : min (n + 1) t = n + 1 := by omega
        have hkeep : decide (n < s ∨ t ≤ n) = true := by simp [hns]
        simp [hkeep, hmins, hmins', hmint, hmint', List.range_succ]
        rw [show List.drop n (List.range n) = [] by simp]
        rw [show List.drop (n + 1) (List.range n ++ [n]) = [] by
          have hlen : (List.range n ++ [n]).length = n + 1 := by simp
          simp [hlen]]
        simp
      · have hsn : s ≤ n := by omega
        have hmins : min n s = s := by omega
        have hmins' : min (n + 1) s = s := by omega
        by_cases htn : t ≤ n
        · have hmint : min n t = t := by omega
          have hmint' : min (n + 1) t = t := by omega
          have hkeep : decide (n < s ∨ t ≤ n) = true := by simp [htn]
          rw [hkeep]
          rw [hmins, hmins', hmint, hmint']
          simp only [ite_true, List.append_assoc]
          congr 1
          rw [List.drop_append]
          simp only [List.length_range]
          have hsub : t - n = 0 := by omega
          rw [hsub]
          simp
        · have hnt : n < t := by omega
          have hmint : min n t = n := by omega
          have hmint' : min (n + 1) t = n + 1 := by omega
          have hkeep : decide (n < s ∨ t ≤ n) = false := by simp [hns, htn]
          simp [hkeep, hmins, hmins', hmint, hmint']
          rw [show List.drop n (List.range n) = [] by simp]
          rw [show List.drop (n + 1) (List.range n ++ [n]) = [] by
            have hlen : (List.range n ++ [n]).length = n + 1 := by simp
            simp [hlen]]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_00d0372ecd
