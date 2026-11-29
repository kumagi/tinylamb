import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8ea0c84f86

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `StripedWorkers.SeekTariff` — `∀ (stripe workers : Nat), seekTariff (price stripe
  workers)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_SeekTariff
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8ea0c84f86.V1 (choose_le choose_mem_covers cost_add_shift covers_nonempty pairwise_head?_le)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.StripedWorkers

-- Brute-force truth probe on small inputs (stripes, workers, tariffs, request lists).
def probe : Bool :=
  (List.range 4).all (fun stripe =>
  (List.range 4).all (fun workers =>
  (List.range 6).all (fun a =>
  (List.range 6).all (fun b =>
    a < b →
  ([[0], [1], [0,1], [0,4,4,20], [3,1,7,2,9], [0,0,0], [5,2,5,2,5], [9,1,3,7,2,8,4], [0,2], [0,1,2], [0,1,2,3], [2,0,2,0]] : List (List Nat)).all (fun xs =>
    (choose (fun l r => b + price stripe workers l r) xs).length ≤
      (choose (fun l r => a + price stripe workers l r) xs).length)))))





-- Adding a constant tariff to every extent shifts cost by tariff * extent count.

-- The striped-worker activation term only affects the base price; the tariff
-- is a uniform per-extent charge, so both optimality inequalities isolate it.
theorem sound_SeekTariff : StripedWorkers.SeekTariff.Goal := by
  intro stripe workers xs a b hab
  let glo : Price := fun l r => a + price stripe workers l r
  let ghi : Price := fun l r => b + price stripe workers l r
  let d := b - a
  have hd : 0 < d := by omega
  have hfun : ghi = fun l r => d + glo l r := by
    funext l r
    simp only [ghi, glo, d]
    omega
  have hcost : ∀ ps, cost ghi ps = ps.length * d + cost glo ps := by
    intro ps
    rw [hfun]
    exact cost_add_shift d glo ps
  have hcov : covers (points xs) ≠ [] := covers_nonempty (points xs)
  have hmem_lo : choose glo xs ∈ covers (points xs) := choose_mem_covers glo xs hcov
  have hmem_hi : choose ghi xs ∈ covers (points xs) := choose_mem_covers ghi xs hcov
  have hle_hi := choose_le ghi xs (choose glo xs) hmem_lo
  have hle_lo := choose_le glo xs (choose ghi xs) hmem_hi
  rw [hcost (choose ghi xs), hcost (choose glo xs)] at hle_hi
  change (choose ghi xs).length ≤ (choose glo xs).length
  have hmul : (choose ghi xs).length * d ≤ (choose glo xs).length * d := by
    omega
  exact Nat.le_of_mul_le_mul_right hmul hd

#eval probe

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_StripedWorkers_SeekTariff
