import TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476
import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q25_LateSearchPhraseDecodeAfterTimeTopKGoal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476.V1 (le_antisym_bool le_total_bool le_trans_bool mergeSort_append_of_dominates mergeSort_of_perm partition_perm perm_cons_append)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench








private theorem take_topn_of_dominates (A B : List Nat)
    (hdom : ∀ a ∈ A, ∀ b ∈ B, a ≤ b)
    n (hn : n ≤ A.length) : ((A ++ B).mergeSort).take n = (A.mergeSort).take n := by
  rw [mergeSort_append_of_dominates A B hdom]
  exact List.take_append_of_le_length (by simpa using hn)

theorem sound : Q25_LateSearchPhraseDecodeAfterTimeTopKGoal := by
  intro rows k tau
  dsimp only
  intro hk
  let matchingTimes := (rows.filter Prod.snd).map Prod.fst
  let low := matchingTimes.filter (fun t => decide (t ≤ tau))
  let high := matchingTimes.filter (fun t => !(decide (t ≤ tau)) = true)
  have hperm : matchingTimes.Perm (low ++ high) := by
    simpa [low, high] using partition_perm (fun t => decide (t ≤ tau)) matchingTimes
  have hlenNat : k ≤ low.length := by simpa [low, countWhere] using hk
  have hdom : ∀ a ∈ low, ∀ b ∈ high, a ≤ b := by
    intro a ha b hb
    have ha' := List.mem_filter.mp ha
    have hb' := List.mem_filter.mp hb
    have hbnot : ¬ decide (b ≤ tau) = true := by simpa using hb'.2
    have haLe : a ≤ tau := by simpa using ha'.2
    have hbGt : tau < b := by
      apply Nat.lt_of_not_ge
      intro hbLe
      exact hbnot (by simp [hbLe])
    omega
  have hsort := mergeSort_of_perm hperm
  change (low.mergeSort).take k = (matchingTimes.mergeSort).take k
  rw [hsort]
  exact (take_topn_of_dominates low high hdom k hlenNat).symm

end TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q25_LateSearchPhraseDecodeAfterTimeTopKGoal
