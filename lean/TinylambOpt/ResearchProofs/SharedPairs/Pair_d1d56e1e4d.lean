import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d1d56e1e4d
open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open SparseMark

namespace V1
theorem le_trans (a b c : Key) (h1 : le a b) (h2 : le b c) : le a c := by
  rcases a with ⟨a1, a2⟩
  rcases b with ⟨b1, b2⟩
  rcases c with ⟨c1, c2⟩
  unfold SparseMark.le at h1 h2 ⊢
  rcases h1 with x | ⟨x1, x2⟩
  · rcases h2 with y | ⟨y1, y2⟩
    · exact .inl (by omega)
    · exact .inl (by omega)
  · rcases h2 with y | ⟨y1, y2⟩
    · exact .inl (by omega)
    · exact .inr ⟨by omega, by omega⟩

theorem least_low (first : Key) (xl yl yh : Nat) (e : first.1 < xl) :
    least first xl yl yh = (xl, yl) := by
  unfold SparseMark.least
  rw [if_pos e]

theorem least_mid (first : Key) (xl yl yh : Nat)
    (e1 : ¬ (first.1 < xl)) (e2 : first.2 ≤ yh) :
    least first xl yl yh = (first.1, max yl first.2) := by
  unfold SparseMark.least
  rw [if_neg e1, if_pos e2]

theorem least_high (first : Key) (xl yl yh : Nat)
    (e1 : ¬ (first.1 < xl)) (e2 : ¬ (first.2 ≤ yh)) :
    least first xl yl yh = (first.1 + 1, yl) := by
  unfold SparseMark.least
  rw [if_neg e1, if_neg e2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d1d56e1e4d
