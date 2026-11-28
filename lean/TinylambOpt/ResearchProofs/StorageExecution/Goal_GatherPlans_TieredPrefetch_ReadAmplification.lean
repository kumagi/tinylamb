import TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `TieredPrefetch.ReadAmplification` — `∀ (limit spill : Nat), readAmplification (price
  limit spill)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_ReadAmplification
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7.V1 (choose_mem choose_min cost_decomp covers_nonempty sum_pair_map)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch

-- brute force truth probe on small inputs (includes spans that trigger the spill branch)
def probe : Bool :=
  (List.range 6).all (fun limit =>
  (List.range 6).all (fun spill =>
  (List.range 6).all (fun a =>
  (List.range 6).all (fun b =>
    a < b →
  ([[0], [1], [0,1], [0,4,4,20], [3,1,7,2,9], [0,0,0], [5,2,5,2,5], [9,1,3,7,2,8,4], [0,2], [0,1,2], [0,1,2,3], [2,0,2,0], [0,5], [1,6], [2,7], [1,1,2,2], [0,9], [3,20]] : List (List Nat)).all (fun xs =>
    used (choose (fun l r => b*span l r + price limit spill l r) xs) ≤
      used (choose (fun l r => a*span l r + price limit spill l r) xs))))))

-- `covers` is never empty: every point set admits at least one covering plan.


-- Adding `c * span` to an arbitrary base price makes the plan cost affine in
-- `c` with slope `used ps`. The tiered spill penalty only enters the intercept
-- and cancels out between the two optimality inequalities.

-- `choose` returns a member of `covers (points xs)`.

-- The plan selected by `choose` has minimum cost among all covering plans.

-- A higher per-cell coefficient cannot increase the total number of cells
-- read by the optimizer's plan: both plans minimize an affine cost whose slope
-- is `used`; adding the two optimality inequalities isolates the coefficient
-- difference. The tiered spill surcharge is part of the intercept and cancels.
theorem sound_ReadAmplification : ReadAmplification.Goal := by
  intro limit spill xs a b hab
  let f : Price := price limit spill
  let fa : Price := fun l r => a * span l r + f l r
  let fb : Price := fun l r => b * span l r + f l r
  let Pa := choose fa xs
  let Pb := choose fb xs
  have hPa : Pa ∈ covers (points xs) := by simpa [Pa, fa] using choose_mem fa xs
  have hPb : Pb ∈ covers (points xs) := by simpa [Pb, fb] using choose_mem fb xs
  have h1 : cost fa Pa ≤ cost fa Pb := by
    dsimp [Pa, Pb]
    exact choose_min fa xs Pb hPb
  have h2 : cost fb Pb ≤ cost fb Pa := by
    dsimp [Pa, Pb]
    exact choose_min fb xs Pa hPa
  simp only [fa, fb] at h1 h2
  rw [cost_decomp a f Pa, cost_decomp a f Pb] at h1
  rw [cost_decomp b f Pb, cost_decomp b f Pa] at h2
  have h3 : a * used Pa + b * used Pb ≤ a * used Pb + b * used Pa := by
    omega
  have hb : b = a + (b - a) := by omega
  rw [hb] at h3
  simp only [Nat.add_mul] at h3
  have h4 : (b - a) * used Pb ≤ (b - a) * used Pa := by
    omega
  have hd : 0 < b - a := Nat.sub_pos_of_lt hab
  exact Nat.le_of_mul_le_mul_left h4 hd

#eval probe

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_ReadAmplification
