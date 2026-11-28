import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ec822822d8
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem delta_length (x : Series) : (delta x).length = x.length - 1 := by
  induction x with
  | nil => simp [delta, adj]
  | cons a xs ih =>
      cases xs with
      | nil => simp [delta, adj]
      | cons b bs =>
          simp [delta, adj]

theorem sum_sq_eq_of_all_eq (l : Series) (a : Int)
    (h : ∀ v ∈ l, v = a) :
    (l.map (fun v => v ^ 2)).sum = (l.length : Int) * a ^ 2 := by
  induction l with
  | nil => simp
  | cons v vs ih =>
      have hv : v = a := h v (by simp)
      have ht : ∀ w ∈ vs, w = a := by intro w hw; exact h w (by simp [hw])
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [hv, ih ht]
      have hcast : ((vs.length + 1 : Nat) : Int) = (vs.length : Int) + 1 := by omega
      rw [hcast, Int.add_mul]
      simp
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ec822822d8
