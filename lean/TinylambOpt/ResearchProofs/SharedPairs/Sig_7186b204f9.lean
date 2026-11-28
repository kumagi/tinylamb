import TinylambOpt.ResearchGoals.CheckedAggregateTree

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_7186b204f9
open TinylambOpt.ResearchGoals.CheckedAggregateTree

namespace V1
theorem combine_assoc (a b c : Summary) : combine (combine a b) c = combine a (combine b c) := by
  cases a; cases b; cases c
  simp [combine]
  omega

theorem row_low_nonpos (r : Row) : (rowSummary r).low ≤ 0 := by
  rcases r with ⟨_, v⟩
  cases v <;> simp [rowSummary] <;> omega

theorem row_high_nonneg (r : Row) : 0 ≤ (rowSummary r).high := by
  rcases r with ⟨_, v⟩
  cases v <;> simp [rowSummary] <;> omega

theorem row_low_le_total (r : Row) : (rowSummary r).low ≤ (rowSummary r).total := by
  rcases r with ⟨_, v⟩
  cases v <;> simp [rowSummary] <;> omega

theorem row_total_le_high (r : Row) : (rowSummary r).total ≤ (rowSummary r).high := by
  rcases r with ⟨_, v⟩
  cases v <;> simp [rowSummary] <;> omega

theorem row_count (r : Row) : (rowSummary r).count = if r.value.isSome then 1 else 0 := by
  rcases r with ⟨_, v⟩
  cases v <;> rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_7186b204f9
