import TinylambOpt.ResearchProofs.SharedPairs.Pair_83c547fed8
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Newton forward reconstruction for every function whose `(k+1)`-st forward difference
vanishes identically.

Named results include `sound_SupplierClique_DeltaForecast`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_SupplierClique_DeltaForecast
open TinylambOpt.ResearchProofs.SharedPairs.Pair_83c547fed8.V1 (diff1_mul_lin diff_add diff_atom_prod diff_const_mul diff_eval_vanish diff_integrate diff_k_diff1 diff_list_sum diff_succ_eq diff_succ_mul_lin diff_zero_fun f_telescope lin list_sum_range_succ_int list_sum_range_succ_nat list_sum_zero_natidx range_shift slope_eq_lin_or_const sum_add_int sum_congr)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.SupplierClique
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples (choose)

/-! `JoinPlans.lean` does not define `SupplierClique.DeltaForecast.Goal`; the goal
assigned here is the generic `DeltaForecast` statement (as defined for
`CountryReturn`, `PromoInventory` and `ParallelLineage`) instantiated at the
four-clique `SupplierClique.pattern`. The update changes only edges of `table`,
and every occurrence of that relation in the join is affine in the scalar `t`,
so `eval t` has degree at most the number of occurrences and Newton's forward
formula recovers it from that many differences. -/














private theorem hockey (t k : Nat) :
    ((List.range t).map (fun s => choose s k)).sum = choose t (k + 1) := by
  induction t with
  | zero =>
      cases k <;> simp [choose]
  | succ t ih =>
      rw [List.range_succ (n := t), List.map_append, List.sum_append]
      simp only [List.map_singleton, List.sum_cons, List.sum_nil]
      rw [ih]
      rw [show choose (t + 1) (k + 1) = choose t k + choose t (k + 1) by rfl]
      omega





private theorem forecast_succ (f : Int → Int) (k t : Nat) :
    forecast f (k + 1) t = f 0 +
      ((List.range (k + 1)).map (fun i => (choose t (i + 1) : Int) * diff (i + 1) f 0)).sum := by
  unfold forecast
  rw [range_shift k (fun i => (choose t i : Int) * diff i f 0)]
  simp [diff, choose]

private theorem sum_swap_range (t k : Nat) (A : Nat → Int) :
    ((List.range t).map (fun s => ((List.range (k + 1)).map
      (fun i => (choose s i : Int) * A i)).sum)).sum =
    ((List.range (k + 1)).map (fun i =>
      (((List.range t).map (fun s => choose s i)).sum : Int) * A i)).sum := by
  induction t with
  | zero =>
      simp
      exact (list_sum_zero_natidx (List.range (k + 1))).symm
  | succ t ih =>
      rw [list_sum_range_succ_int t (fun s => ((List.range (k + 1)).map
        (fun i => (choose s i : Int) * A i)).sum)]
      rw [ih]
      have hnat : ∀ i, ((List.range (t + 1)).map (fun s => choose s i)).sum =
          ((List.range t).map (fun s => choose s i)).sum + choose t i := by
        intro i
        exact list_sum_range_succ_nat t (fun s => choose s i)
      have hsum : ((List.range (k + 1)).map (fun i =>
          (((List.range (t + 1)).map (fun s => choose s i)).sum : Int) * A i)).sum =
        ((List.range (k + 1)).map (fun i =>
          ((((List.range t).map (fun s => choose s i)).sum + choose t i : Nat) : Int) *
            A i)).sum := by
        apply sum_congr
        intro i hi
        rw [hnat i]
      rw [hsum]
      rw [← sum_add_int]
      apply sum_congr
      intro i hi
      rw [Int.natCast_add, hockey]
      grind


/-- Newton forward reconstruction for every function whose `(k+1)`-st forward
difference vanishes identically. -/
private theorem newton_reconstruct (k : Nat) (f : Int → Int)
    (h : ∀ t, diff (k + 1) f t = 0) :
    ∀ t : Nat, f (t : Int) = forecast f k t := by
  induction k generalizing f with
  | zero =>
      intro t
      have hfconst : ∀ t : Nat, f (t : Int) = f 0 := by
        intro t
        induction t with
        | zero => rfl
        | succ t iht =>
            have ht := h (t : Int)
            rw [diff_succ_eq] at ht
            simp only [diff] at ht
            have ht' : f ((t : Int) + 1) = f (t : Int) := by omega
            have ht'' : f ((t + 1 : Nat) : Int) = f (t : Int) := by
              rw [Int.natCast_succ]
              exact ht'
            rw [ht'', iht]
      rw [hfconst t]
      simp [forecast, diff, choose]
  | succ k ih =>
      intro t
      let g : Int → Int := fun s => diff 1 f s
      have hg : ∀ s, diff (k + 1) g s = 0 := by
        intro s
        rw [diff_k_diff1]
        exact h s
      have hih : ∀ t : Nat, g (t : Int) = forecast g k t := ih g hg
      rw [f_telescope f t]
      rw [forecast_succ f k t]
      have hg_sum : ((List.range t).map (fun s : Nat => g (s : Int))).sum =
          ((List.range t).map (fun s : Nat => ((List.range (k + 1)).map
            (fun i => (choose s i : Int) * diff (i + 1) f 0)).sum)).sum := by
        apply sum_congr
        intro s hs
        rw [hih s]
        unfold forecast
        apply sum_congr
        intro i hi
        have hgi : diff i g 0 = diff (i + 1) f 0 := by
          rw [diff_k_diff1]
        rw [hgi]
      rw [hg_sum]
      rw [sum_swap_range t k (fun i => diff (i + 1) f 0)]
      congr 1
      apply sum_congr
      intro i hi
      rw [hockey]



theorem sound_SupplierClique_DeltaForecast :
    ∀ n db delta b table (t : Nat), (∀ r x y, r ≠ table → delta r x y = 0) →
      let eval := fun u => reference pattern n (slope db delta u) b
      eval t = forecast eval (pattern.atoms.countP (fun a => a.rel == table)) t := by
  intro n db delta b table t hdelta
  let f : Int → Int := fun u => reference pattern n (slope db delta u) b
  change f (t : Int) = forecast f (pattern.atoms.countP (fun a => a.rel == table)) t
  exact newton_reconstruct (pattern.atoms.countP (fun a => a.rel == table)) f
    (diff_eval_vanish pattern n db delta b table hdelta) t

end TinylambOpt.ResearchProofs.Atlas.Goal_SupplierClique_DeltaForecast
