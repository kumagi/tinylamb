import TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `PromoInventory.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! BoundaryMessages for `PromoInventory`: eliminating the free variables one by
one with boundary-only messages equals the reference join.  Truth was checked
first by exhaustive evaluation on small inputs (all 0/1 databases on the 12
relevant entries for n = 2, over all bindings on the four variables with values
in [0,2], plus 300 pseudo-random signed databases with n = 3 and entries in
[-2,2]).  The argument below is generic: it works for every `Pattern`, hence in
particular for the `PromoInventory` sales/promo/inventory pattern. -/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_BoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Pair_990a5adf47.V1 (Respects integrate_congr integrate_cons_singleton integrate_rotate integrate_snoc integrate_swap mem_partition_fst mem_partition_notp mem_partition_snd partition_filters product_partition_get product_put_eq product_respects_eq put_comm_ne respects_eliminate respects_msg respects_value sum_add sum_map_congr sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PromoInventory

/-! Small finite-sum and integration toolkit. -/












/-! Variable elimination. -/











private theorem product_eliminate (n v : Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (eliminate n v fs) b = integrate n [v] b (product fs) := by
  dsimp only [eliminate]
  let inc := (fs.partition (fun f : Factor => f.scope.contains v)).fst
  let rest := (fs.partition (fun f : Factor => f.scope.contains v)).snd
  have hrest : ∀ f ∈ rest, Respects f := fun f hf => hres f (mem_partition_snd hf)
  have hnot : ∀ f ∈ rest, f.scope.contains v = false := fun f hf =>
    mem_partition_notp _ hf
  change integrate n [v] b (product inc) * product rest b = integrate n [v] b (product fs)
  change ((List.range n).map (fun x => product inc (put b v x))).sum * product rest b =
    ((List.range n).map (fun x => product fs (put b v x))).sum
  rw [← sum_mul_right]
  apply sum_map_congr
  intro x hx
  rw [← product_partition_get (fun f : Factor => f.scope.contains v) fs (put b v x)]
  rw [product_put_eq hrest hnot b x]


private theorem product_fold_eliminate (n : Nat) (vs : List Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (vs.foldl (fun fs v => eliminate n v fs) fs) b = integrate n vs b (product fs) := by
  induction vs generalizing fs with
  | nil => rfl
  | cons v vs ih =>
      change product (vs.foldl (fun fs v => eliminate n v fs) (eliminate n v fs)) b =
        integrate n (v :: vs) b (product fs)
      rw [ih _ (respects_eliminate n v fs hres), integrate_cons_singleton]
      exact integrate_congr n vs b _ _ (fun b' => product_eliminate n v fs b' hres)

private theorem elimination_eq_reference (p : Pattern) (n : Nat) (db : DB) (b : Bind) :
    elimination p n db b = reference p n db b := by
  unfold elimination reference
  rw [product_fold_eliminate]
  · exact integrate_congr n p.freeVars b _ _ (fun x => by
      simp [factors, product, Function.comp_def])
  · intro f hf
    rcases List.mem_map.mp hf with ⟨a, ha, rfl⟩
    exact respects_value db a

theorem sound_PromoInventory_BoundaryMessages : PromoInventory.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference pattern n db b

end TinylambOpt.ResearchProofs.Atlas.Goal_PromoInventory_BoundaryMessages
