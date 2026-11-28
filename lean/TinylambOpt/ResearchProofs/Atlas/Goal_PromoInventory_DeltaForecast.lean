import TinylambOpt.ResearchProofs.SharedPairs.Pair_a28f55fe74
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `PromoInventory.DeltaForecast` — `∀ n db delta b table (t : Nat), (∀ r x y, r ≠ table
  → delta r x y = 0) → let eval := fun u => reference pattern n (slope db delta u) b
  eval t = forecast eval (pattern.atoms.countP (fun a => a.rel == table)) t`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_DeltaForecast
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a28f55fe74.V2 (sum_zero_map)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a28f55fe74.V1 (dd deg_le deg_le_add deg_le_affine_mul deg_le_const_mul deg_le_integrate deg_le_prod_atoms deg_le_shift deg_le_succ diff_add diff_const_mul diff_dd diff_list_sum diff_shift diff_zero_fun sum_range_if_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PromoInventory
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples (choose)

/-! Finite-difference (Newton forward) helpers. -/






private theorem choose_zero_right (t : Nat) : choose t 0 = 1 := by
  cases t <;> rfl

private theorem choose_zero_succ (k : Nat) : choose 0 (k + 1) = 0 := by
  cases k <;> rfl

private theorem choose_succ_succ (t k : Nat) :
    choose (t + 1) (k + 1) = choose t k + choose t (k + 1) := by
  rfl












private theorem choose_zero_eq (k : Nat) : choose 0 k = if k = 0 then 1 else 0 := by
  cases k with
  | zero => rfl
  | succ k => simp [choose_zero_succ k]


private theorem forecast_zero (f : Int → Int) (d : Nat) : forecast f d 0 = f 0 := by
  unfold forecast
  rw [show (List.range (d + 1)).map (fun k => (choose 0 k : Int) * diff k f 0) =
      (List.range (d + 1)).map (fun k => if k = 0 then diff 0 f 0 else 0) by
        apply List.map_congr_left
        intro k hk
        rw [choose_zero_eq]
        by_cases h : k = 0 <;> simp [h]]
  rw [sum_range_if_zero]
  rfl

private theorem forecast_zero_degree (f : Int → Int) (t : Nat) : forecast f 0 t = f 0 := by
  unfold forecast
  simp only [List.range_succ, List.range_zero, List.map_append, List.map_cons, List.map_nil,
    List.sum_append, List.sum_cons, List.sum_nil, Int.zero_add, Int.add_zero]
  rw [choose_zero_right t]
  simp [diff]

private theorem forecast_step (f : Int → Int) (d : Nat) (t : Nat) :
    forecast f (d + 1) (t + 1) = forecast f (d + 1) t + forecast (dd f) d t := by
  induction d generalizing f t with
  | zero =>
      unfold forecast
      simp only [Nat.zero_add, List.range_succ, List.map_append, List.map_cons, List.map_nil,
        List.sum_append, List.sum_cons, List.sum_nil, List.range_zero, Int.zero_add, Int.add_zero]
      change (choose (t + 1) 0 : Int) * diff 0 f 0 +
          (choose (t + 1) 1 : Int) * diff 1 f 0 =
        ((choose t 0 : Int) * diff 0 f 0 + (choose t 1 : Int) * diff 1 f 0) +
          (choose t 0 : Int) * diff 0 (dd f) 0
      have hc0 : (choose t 0 : Int) = 1 := by simp [choose_zero_right]
      have hc0' : (choose (t + 1) 0 : Int) = 1 := by simp [choose_zero_right]
      have hc1 : choose (t + 1) 1 = choose t 0 + choose t 1 := rfl
      have hd : diff 0 (dd f) 0 = diff 1 f 0 := by rfl
      rw [hc0, hc0', hc1, hd]
      simp
      grind
  | succ d ih =>
      unfold forecast
      simp only [List.range_succ, List.map_append, List.map_cons, List.map_nil,
        List.sum_append, List.sum_cons, List.sum_nil]
      have h := ih (f := f) (t := t)
      unfold forecast at h
      simp only [List.range_succ, List.map_append, List.map_cons, List.map_nil,
        List.sum_append, List.sum_cons, List.sum_nil] at h
      rw [h]
      rw [show choose (t + 1) (d + 2) = choose t (d + 1) + choose t (d + 2) by rfl]
      rw [show diff (d + 1) (dd f) 0 = diff (d + 2) f 0 by rw [diff_dd]]
      grind

private theorem forecast_eq_of_deg_le (d : Nat) (f : Int → Int) (hf : deg_le d f) :
    ∀ t : Nat, forecast f d t = f (t : Int) := by
  induction d generalizing f with
  | zero =>
      intro t
      have hconst : f (t : Int) = f 0 := by
        induction t with
        | zero => rfl
        | succ t iht =>
            have hu := hf (t : Int)
            simp only [deg_le, diff, Nat.zero_add] at hu
            rw [show ((t + 1 : Nat) : Int) = (t : Int) + 1 by simp]
            grind
      rw [hconst]
      exact forecast_zero_degree f t
  | succ d ih =>
      intro t
      induction t with
      | zero =>
          simpa using forecast_zero f (d + 1)
      | succ t iht =>
          rw [forecast_step f d t]
          have hdd : deg_le d (dd f) := by
            intro u
            rw [diff_dd]
            exact hf u
          rw [ih (dd f) hdd t]
          rw [iht]
          have hcast : ((t + 1 : Nat) : Int) = (t : Int) + 1 := by simp
          rw [hcast]
          dsimp [dd]
          grind

theorem sound_PromoInventory_DeltaForecast : PromoInventory.DeltaForecast.Goal := by
  intro n db delta b table t hdelta
  let eval : Int → Int := fun u => reference pattern n (slope db delta u) b
  let k : Nat := pattern.atoms.countP (fun a => a.rel == table)
  have hdeg : deg_le k eval := by
    dsimp [eval, reference]
    apply deg_le_integrate
    intro x
    simpa [k, value] using
      (deg_le_prod_atoms n db delta b table hdelta pattern.atoms x 0
        (fun _ => (1 : Int)) (by intro t; simp [deg_le, diff]))
  exact (forecast_eq_of_deg_le k eval hdeg t).symm

end TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_DeltaForecast
