import TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476
import TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q39_OffsetWindowFromSortedFrequencyPrefixGoal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a1020cf476.V1 (le_antisym_bool le_total_bool le_trans_bool mergeSort_append_of_dominates mergeSort_of_perm partition_perm perm_cons_append)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ProposedGoals.BenchmarkRematch.ClickBench








theorem sound : Q39_OffsetWindowFromSortedFrequencyPrefixGoal := by
  intro counts cut off len
  dsimp only
  intro hskipped
  let low := counts.filter (fun c => decide (c < cut))
  let high := counts.filter (fun c => !(decide (c < cut)) = true)
  have hlowLen : low.length = countWhere counts (fun c => decide (c < cut)) := rfl
  have hskip : low.length ≤ off := by simpa [hlowLen] using hskipped
  have hpartition : counts.Perm (low ++ high) := by
    exact partition_perm (fun c => decide (c < cut)) counts
  have hhigh : high = counts.filter (fun c => decide (cut ≤ c)) := by
    apply List.filter_congr
    intro c hc
    by_cases hlt : c < cut
    · have hnot : ¬ cut ≤ c := by omega
      simp [hlt, hnot]
    · have hge : cut ≤ c := by omega
      simp [hlt, hge]
  have hsort : counts.mergeSort = (low ++ high).mergeSort :=
    mergeSort_of_perm hpartition
  have hdom : ∀ a ∈ low, ∀ b ∈ high, a ≤ b := by
    intro a ha b hb
    have ha' := List.mem_filter.mp ha
    have hb' := List.mem_filter.mp hb
    have haLt : a < cut := by simpa using ha'.2
    have hbnot : (!decide (b < cut)) = true := hb'.2
    have hbNotLt : ¬ b < cut := by
      intro hbLt
      have hdec : decide (b < cut) = true := by simp [hbLt]
      simp [hdec] at hbnot
    omega
  have hlowSort : (low ++ high).mergeSort = low.mergeSort ++ high.mergeSort :=
    mergeSort_append_of_dominates low high hdom
  have hdropHigh : high.mergeSort.drop (off - low.length) =
      ((low.mergeSort ++ high.mergeSort).drop off) := by
    have hdropLow : (low.mergeSort ++ high.mergeSort).drop low.length = high.mergeSort := by simp
    calc
      high.mergeSort.drop (off - low.length) =
          ((low.mergeSort ++ high.mergeSort).drop low.length).drop (off - low.length) := by
            rw [hdropLow]
      _ = (low.mergeSort ++ high.mergeSort).drop (low.length + (off - low.length)) := List.drop_drop
      _ = (low.mergeSort ++ high.mergeSort).drop off := by
            rw [Nat.add_sub_of_le hskip]
  change ((counts.filter (fun c => decide (cut ≤ c))).mergeSort.drop
      (off - countWhere counts (fun c => decide (c < cut)))).take len =
    (counts.mergeSort.drop off).take len
  rw [← hhigh, ← hlowLen]
  rw [hsort, hlowSort, hdropHigh]

end TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.Goal_Q39_OffsetWindowFromSortedFrequencyPrefixGoal
