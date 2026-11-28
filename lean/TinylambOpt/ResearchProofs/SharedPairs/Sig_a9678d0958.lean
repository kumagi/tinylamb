import TinylambOpt.ResearchProofs.SharedPairs.Pair_eb9f5fd34d
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a9678d0958
open TinylambOpt.ResearchProofs.SharedPairs.Pair_eb9f5fd34d.V1 (fold_shift inv step)
open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.ParallelCuts

namespace V1
theorem inv_stay (cap : Nat) (ws : List Nat) (g : Nat × Nat) (a cur : Nat)
    (h : inv g (a, cur)) (hsum : cur + ws.sum ≤ cap) :
    inv (ws.foldl (step cap) g) (a, cur + ws.sum) := by
  dsimp [inv] at h ⊢
  induction ws generalizing g cur with
  | nil => simpa using h
  | cons w ws ih =>
      simp only [List.sum_cons] at hsum
      have hcw : cur + w ≤ cap := by omega
      have hsum' : (cur + w) + ws.sum ≤ cap := by omega
      by_cases hg : g.2 + w ≤ cap
      · have h1 : inv (g.1, g.2 + w) (a, cur + w) := by
          constructor
          · exact h.1
          · intro heq
            have hs := h.2 heq
            omega
        simpa [step, hg, Nat.add_assoc] using ih (g.1, g.2 + w) (cur + w) h1 hsum'
      · have hlt : g.1 < a := by
          by_cases hh : g.1 < a
          · exact hh
          · have heq : g.1 = a := by omega
            have hs := h.2 heq
            omega
        have h1 : inv (g.1 + 1, w) (a, cur + w) := by
          constructor
          · omega
          · intro _
            omega
        simpa [step, hg, Nat.add_assoc] using ih (g.1 + 1, w) (cur + w) h1 hsum'

theorem inv_close (cap : Nat) (g : Nat × Nat) (a cur w : Nat)
    (h : inv g (a, cur)) (_hw : w ≤ cap) :
    inv (step cap g w) (a + 1, w) := by
  dsimp [inv] at h ⊢
  by_cases hg : g.2 + w ≤ cap
  · rw [show step cap g w = (g.1, g.2 + w) by simp [step, hg]]
    constructor
    · omega
    · intro heq
      omega
  · rw [show step cap g w = (g.1 + 1, w) by simp [step, hg]]
    constructor
    · omega
    · intro heq
      omega

theorem pack_eq (cap : Nat) (xs : List Nat) : pack cap xs = xs.foldl (step cap) (0, 0) := by
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a9678d0958
