import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5e34cf8e66
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.TwoHopAntiWitness

namespace V1
theorem put_dst_dst_value (b : Bind) (src dst u v : Nat) :
    put (put b src u) dst v dst = v := by simp [put]

theorem sum_filter_eq {α} (l : List α) (p : α → Bool) (g : α → Int)
    (h : ∀ x ∈ l, p x = false → g x = 0) :
    ((l.filter p).map g).sum = (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      by_cases hx : p x = true
      · simp [hx, ih (fun y hy hp => h y (by simp [hy]) hp)]
      · have hx0 : p x = false := by cases h' : p x <;> simp_all
        have hz : g x = 0 := h x (by simp) hx0
        simp [hx, hz, ih (fun y hy hp => h y (by simp [hy]) hp)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5e34cf8e66
