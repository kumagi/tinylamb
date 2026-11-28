import TinylambOpt.ResearchProofs.SharedPairs.Pair_45027e33f0
import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

/-!
A query can use a synopsis to avoid inspecting some input only when the claimed bounds
hold for the underlying data.

Proved

- `PageMoments.TrimError` — `∀ s c r, let inside := trimmed s c r let err :=
  (s.sum-(s.length:Int)*c) - (inside.sum-(inside.length:Int)*c) err^2 ≤
  ((s.length-inside.length:Nat):Int)*(energy s c-energy inside c)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PageMoments_TrimError
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45027e33f0.V1 (centered_partition energy_partition sq_nonneg_int sum_sq_cauchy trimmed_length_add_outside)

open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.PageMoments






theorem sound_PageMoments_TrimError : PageMoments.TrimError.Goal := by
  intro s c r
  let inside := PageMoments.trimmed s c r
  let outside := s.filter fun x => !(x - c).natAbs ≤ r
  have hE := energy_partition s c r
  have hC := centered_partition s c r
  have hcauchy := sum_sq_cauchy (outside.map fun x => x - c)
  have hlen_in : inside.length + outside.length = s.length := by
    exact trimmed_length_add_outside s c r
  have hlen_eq : s.length - inside.length = outside.length := by
    rw [← hlen_in, Nat.add_sub_cancel_left]
  have hC' : s.sum - (s.length : Int) * c =
      (inside.sum - (inside.length : Int) * c) + (outside.map fun x => x - c).sum := by
    simpa [inside, outside] using hC
  have hsum_zs : (outside.map fun x => x - c).sum =
      (s.sum - (s.length : Int) * c) - (inside.sum - (inside.length : Int) * c) := by
    omega
  have heq_energy : PageMoments.energy s c - PageMoments.energy inside c =
      (outside.map fun x => (x - c) ^ 2).sum := by
    unfold inside
    rw [hE]
    unfold PageMoments.energy
    grind
  change ((s.sum - (s.length : Int) * c) - (inside.sum - (inside.length : Int) * c)) ^ 2 ≤
      ((s.length - inside.length : Nat) : Int) *
        (PageMoments.energy s c - PageMoments.energy inside c)
  rw [← hsum_zs, heq_energy, hlen_eq]
  simpa [Function.comp_def] using hcauchy

end TinylambOpt.ResearchProofs.Atlas.Goal_PageMoments_TrimError
