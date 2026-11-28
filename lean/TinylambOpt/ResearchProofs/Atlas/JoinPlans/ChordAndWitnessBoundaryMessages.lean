import TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
import TinylambOpt.ResearchProofs.SharedPairs.Sig_57b3ff4719
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505
import TinylambOpt.ResearchProofs.SharedPairs.Sig_30c26b2d4e

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved (13 claims, including the following)

- `HubWithChords.AnchoredRepair` — `∀ n old new b, reference pattern n new b -
  reference pattern n old b = (pattern.atoms.zipIdx.map (fun (a,i) => pivotTerm
  pattern n old new b i a)).sum`
- `HubWithChords.BoundaryMessages` — `∀ n db b, elimination pattern n db b = reference
  pattern n db b`
- `HubWithChords.ChordComponents` — `∀ n db b, let arm := fun (x a d e : Nat) => total
  n (fun i => db a x i * dot n (db e i) (db d x)) reference pattern n db b = total n
  (fun x => arm x 0 1 5 * arm x 2 3 6 * total n (db 4 x))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.ChordAndWitnessBoundaryMessages
open TinylambOpt.ResearchProofs.SharedPairs.Sig_30c26b2d4e.V1 (put_keep_other)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505.V1 (mem_partition_p product_partition_get product_put_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_57b3ff4719.V1 (put_pinned)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771.V1 (erase_erase_filter filter_ne_eq_erase mem_of_partition_fst mem_of_partition_snd product_filter_mul put_comm_ne put_get_other)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6.V1 (rsum_const_zero rsum_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe.V1 (int_mul_pos_of_nonneg rsum rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_nonneg rsum_pos_iff rsum_prod3 rsum_succ rsum_swap34 sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f.V1 (Respects cpExcl cpExcl_succ cpExcl_zero mem_partition_notp partition_filters partition_loop_spec product_respects_eq respects_value)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total dot)

/-! Small list and finite-sum toolkit. -/











private theorem rsum_add (n : Nat) (f g : Nat → Int) :
    rsum n (fun i => f i + g i) = rsum n f + rsum n g := by
  exact sum_add (List.range n) f g





private theorem rsum_product (n m : Nat) (f g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j))
        = rsum n (fun i => f i * rsum m g) := by
            apply rsum_congr
            intro i hi
            exact rsum_const_mul m (f i) g
    _ = rsum n f * rsum m g := rsum_mul_const n f (rsum m g)

private theorem rsum_swap23 (n : Nat) (f : Nat → Nat → Nat → Int) :
    rsum n (fun i => rsum n (fun j => rsum n (fun k => f i j k))) =
      rsum n (fun i => rsum n (fun k => rsum n (fun j => f i j k))) := by
  apply rsum_congr
  intro i hi
  exact rsum_comm n n (fun j k => f i j k)



private theorem rsum_factor_two_pairs (n : Nat) (P Q R S T U V : Nat → Nat → Int) :
    rsum n (fun x => rsum n (fun a => rsum n (fun b => rsum n (fun c => rsum n (fun d =>
      rsum n (fun e => P x a * (Q x b * (R x c * (S x d * (T x e * (U a b * V c d))))))))))) =
    rsum n (fun x => (rsum n (fun a => rsum n (fun b => P x a * (Q x b * U a b)))) *
      (rsum n (fun c => rsum n (fun d => R x c * (S x d * V c d)))) * rsum n (T x)) := by
  apply rsum_congr
  intro x hx
  have h1 : ∀ a b c d,
      rsum n (fun e => P x a * (Q x b * (R x c * (S x d * (T x e * (U a b * V c d)))))) =
        (P x a * (Q x b * (R x c * (S x d * (U a b * V c d))))) * rsum n (T x) := by
    intro a b c d
    rw [show rsum n (fun e => P x a * (Q x b * (R x c * (S x d * (T x e * (U a b * V c d)))))) =
        rsum n (fun e => (P x a * (Q x b * (R x c * (S x d * (U a b * V c d))))) * T x e) by
          apply rsum_congr; intro e he; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h1]
  have h2 : ∀ a b c,
      rsum n (fun d => (P x a * (Q x b * (R x c * (S x d * (U a b * V c d))))) * rsum n (T x)) =
        (P x a * (Q x b * (R x c * U a b)) * rsum n (T x)) *
          rsum n (fun d => S x d * V c d) := by
    intro a b c
    rw [show rsum n (fun d => (P x a * (Q x b * (R x c * (S x d * (U a b * V c d))))) * rsum n (T x)) =
        rsum n (fun d => (P x a * (Q x b * (R x c * U a b)) * rsum n (T x)) *
          (S x d * V c d)) by
          apply rsum_congr; intro d hd; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h2]
  have h3 : ∀ a b,
      rsum n (fun c => (P x a * (Q x b * (R x c * U a b)) * rsum n (T x)) *
          rsum n (fun d => S x d * V c d)) =
        (P x a * Q x b * rsum n (T x)) *
          (U a b * rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) := by
    intro a b
    rw [show rsum n (fun c => (P x a * (Q x b * (R x c * U a b)) * rsum n (T x)) *
          rsum n (fun d => S x d * V c d)) =
        rsum n (fun c => (P x a * Q x b * rsum n (T x)) *
          (U a b * (R x c * rsum n (fun d => S x d * V c d)))) by
          apply rsum_congr; intro c hc; ac_rfl]
    simpa only [Int.mul_assoc] using rsum_const_mul n
      (P x a * Q x b * rsum n (T x) * U a b)
      (fun c => R x c * rsum n (fun d => S x d * V c d))
  simp only [h3]
  have h4 : ∀ a,
      rsum n (fun b => (P x a * Q x b * rsum n (T x)) *
          (U a b * rsum n (fun c => R x c * rsum n (fun d => S x d * V c d)))) =
        (P x a * rsum n (T x) *
          rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) *
            rsum n (fun b => Q x b * U a b) := by
    intro a
    rw [show rsum n (fun b => (P x a * Q x b * rsum n (T x)) *
          (U a b * rsum n (fun c => R x c * rsum n (fun d => S x d * V c d)))) =
        rsum n (fun b => (P x a * rsum n (T x) *
          rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) * (Q x b * U a b)) by
          apply rsum_congr; intro b hb; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h4]
  rw [show rsum n (fun a => (P x a * rsum n (T x) *
      rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) *
        rsum n (fun b => Q x b * U a b)) =
      (rsum n (T x) * rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) *
        rsum n (fun a => P x a * rsum n (fun b => Q x b * U a b)) by
      rw [show rsum n (fun a => (P x a * rsum n (T x) *
          rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) *
            rsum n (fun b => Q x b * U a b)) =
          rsum n (fun a => (rsum n (T x) *
            rsum n (fun c => R x c * rsum n (fun d => S x d * V c d))) *
              (P x a * rsum n (fun b => Q x b * U a b))) by
            apply rsum_congr; intro a ha; ac_rfl]
      rw [rsum_const_mul]]
  have hR : rsum n (fun c => R x c * rsum n (fun d => S x d * V c d)) =
      rsum n (fun c => rsum n (fun d => R x c * (S x d * V c d))) := by
    apply rsum_congr; intro c hc
    exact (rsum_const_mul n (R x c) (fun d => S x d * V c d)).symm
  rw [hR]
  have hL : rsum n (fun a => P x a * rsum n (fun b => Q x b * U a b)) =
      rsum n (fun a => rsum n (fun b => P x a * (Q x b * U a b))) := by
    apply rsum_congr; intro a ha
    exact (rsum_const_mul n (P x a) (fun b => Q x b * U a b)).symm
  rw [hL]
  ac_rfl

private theorem rsum_factor_paths (n : Nat) (P A B C D E F : Nat → Nat → Int) :
    rsum n (fun y => rsum n (fun z => rsum n (fun u => rsum n (fun w => rsum n (fun v =>
      rsum n (fun q => P y z * (A z w * (B w u * (C u y * (D y v * (E v q * F q z))))))))))) =
    rsum n (fun y => rsum n (fun z => P y z *
      rsum n (fun u => rsum n (fun w => A z w * (B w u * C u y))) *
        rsum n (fun v => rsum n (fun q => D y v * (E v q * F q z))))) := by
  apply rsum_congr
  intro y hy
  apply rsum_congr
  intro z hz
  have h1 : ∀ u w v,
      rsum n (fun q => P y z * (A z w * (B w u * (C u y * (D y v * (E v q * F q z)))))) =
        (P y z * (A z w * (B w u * (C u y * D y v)))) * rsum n (fun q => E v q * F q z) := by
    intro u w v
    rw [show rsum n (fun q => P y z * (A z w * (B w u * (C u y * (D y v * (E v q * F q z)))))) =
        rsum n (fun q => (P y z * (A z w * (B w u * (C u y * D y v)))) * (E v q * F q z)) by
          apply rsum_congr; intro q hq; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h1]
  have h2 : ∀ u w,
      rsum n (fun v => (P y z * (A z w * (B w u * (C u y * D y v)))) *
          rsum n (fun q => E v q * F q z)) =
        (P y z * (A z w * (B w u * C u y))) * rsum n (fun v => D y v * rsum n (fun q => E v q * F q z)) := by
    intro u w
    rw [show rsum n (fun v => (P y z * (A z w * (B w u * (C u y * D y v)))) *
          rsum n (fun q => E v q * F q z)) =
        rsum n (fun v => (P y z * (A z w * (B w u * C u y))) *
          (D y v * rsum n (fun q => E v q * F q z))) by
          apply rsum_congr; intro v hv; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h2]
  have h3 : ∀ u,
      rsum n (fun w => (P y z * (A z w * (B w u * C u y))) *
          rsum n (fun v => D y v * rsum n (fun q => E v q * F q z))) =
        (P y z * rsum n (fun v => D y v * rsum n (fun q => E v q * F q z))) *
          rsum n (fun w => A z w * (B w u * C u y)) := by
    intro u
    rw [show rsum n (fun w => (P y z * (A z w * (B w u * C u y))) *
          rsum n (fun v => D y v * rsum n (fun q => E v q * F q z))) =
        rsum n (fun w => (P y z * rsum n (fun v => D y v * rsum n (fun q => E v q * F q z))) *
          (A z w * (B w u * C u y))) by
          apply rsum_congr; intro w hw; ac_rfl]
    exact rsum_const_mul n _ _
  simp only [h3]
  rw [rsum_const_mul]
  have hR : rsum n (fun v => D y v * rsum n (fun q => E v q * F q z)) =
      rsum n (fun v => rsum n (fun q => D y v * (E v q * F q z))) := by
    apply rsum_congr; intro v hv
    exact (rsum_const_mul n (D y v) (fun q => E v q * F q z)).symm
  rw [hR]
  ac_rfl




/-! Binding updates and integration. -/



private theorem put_src_dst (b : Bind) (src dst u v : Nat) (h : src ≠ dst) :
    put (put b src u) dst v src = u := by
  rw [put_get_other (put b src u) dst src v h]
  simp [put]



private theorem integrate_congr (n : Nat) (vs : List Nat) (b : Bind)
    (f g : Bind → Int) (h : ∀ x, f x = g x) :
    integrate n vs b f = integrate n vs b g := by
  induction vs generalizing b with
  | nil => exact h b
  | cons v vs ih =>
      change ((List.range n).map (fun x => integrate n vs (put b v x) f)).sum =
        ((List.range n).map (fun x => integrate n vs (put b v x) g)).sum
      exact sum_map_congr _ _ _ (fun x _ => ih (put b v x))

private theorem integrate_swap (n v w : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: w :: vs) b f = integrate n (w :: v :: vs) b f := by
  by_cases h : v = w
  · subst w; rfl
  · change ((List.range n).map (fun x =>
        ((List.range n).map (fun y => integrate n vs (put (put b v x) w y) f)).sum)).sum =
      ((List.range n).map (fun x =>
        ((List.range n).map (fun y => integrate n vs (put (put b w x) v y) f)).sum)).sum
    rw [sum_swap]
    apply sum_map_congr
    intro x hx
    apply sum_map_congr
    intro y hy
    rw [put_comm_ne b v w y x h]

private theorem integrate_perm (n : Nat) {vs vs' : List Nat} (h : vs.Perm vs') :
    ∀ (b : Bind) (f : Bind → Int), integrate n vs b f = integrate n vs' b f := by
  induction h with
  | nil => intro b f; rfl
  | cons x h ih =>
      intro b f
      change ((List.range n).map (fun t => integrate n _ (put b x t) f)).sum =
        ((List.range n).map (fun t => integrate n _ (put b x t) f)).sum
      apply sum_map_congr
      intro t ht
      exact ih (put b x t) f
  | swap x y l =>
      intro b f
      exact integrate_swap n y x l b f
  | trans h1 h2 ih1 ih2 =>
      intro b f
      rw [ih1 b f, ih2 b f]

private theorem integrate_rotate (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n (v :: vs) b f = integrate n (vs ++ [v]) b f := by
  induction vs generalizing b with
  | nil => rfl
  | cons w ws ih =>
      rw [integrate_swap]
      change ((List.range n).map (fun x => integrate n (v :: ws) (put b w x) f)).sum =
        ((List.range n).map (fun x => integrate n (ws ++ [v]) (put b w x) f)).sum
      exact sum_map_congr _ _ _ (fun x _ => ih (put b w x))

private theorem integrate_snoc (n : Nat) (vs : List Nat) (v : Nat) (b : Bind)
    (f : Bind → Int) :
    integrate n (vs ++ [v]) b f = integrate n vs b (fun b' => integrate n [v] b' f) := by
  induction vs generalizing b with
  | nil => rfl
  | cons w ws ih =>
      change ((List.range n).map (fun x => integrate n (ws ++ [v]) (put b w x) f)).sum =
        ((List.range n).map (fun x => integrate n ws (put b w x)
          (fun b' => integrate n [v] b' f))).sum
      exact sum_map_congr _ _ _ (fun x _ => ih (put b w x))

private theorem integrate_cons_singleton (n v : Nat) (vs : List Nat) (b : Bind)
    (f : Bind → Int) :
    integrate n (v :: vs) b f = integrate n vs b (fun b' => integrate n [v] b' f) := by
  rw [integrate_rotate, integrate_snoc]

private theorem integrate_add (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int) :
    integrate n vs b (fun x => f x + g x) =
      integrate n vs b f + integrate n vs b g := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih => simp [integrate, ih, sum_add]

private theorem integrate_neg (n : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int) :
    integrate n vs b (fun x => -f x) = -integrate n vs b f := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih =>
      change ((List.range n).map (fun x => integrate n vs (put b v x)
        (fun y => -f y))).sum = -((List.range n).map (fun x =>
          integrate n vs (put b v x) f)).sum
      rw [sum_map_congr _ (fun x => integrate n vs (put b v x) (fun y => -f y))
        (fun x => -integrate n vs (put b v x) f) (by
          intro x hx
          exact ih (put b v x))]
      simpa using sum_mul_left (List.range n) (-1) (fun x => integrate n vs (put b v x) f)

private theorem integrate_sub (n : Nat) (vs : List Nat) (b : Bind) (f g : Bind → Int) :
    integrate n vs b (fun x => f x - g x) =
      integrate n vs b f - integrate n vs b g := by
  have heq : (fun x => f x - g x) = (fun x => f x + -g x) := by
    funext x; rw [Int.sub_eq_add_neg]
  rw [heq, integrate_add, integrate_neg, Int.sub_eq_add_neg]

private theorem integrate_mul_left (n : Nat) (vs : List Nat) (b : Bind)
    (c : Int) (f : Bind → Int) :
    integrate n vs b (fun x => c * f x) = c * integrate n vs b f := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih => simp [integrate, ih, sum_mul_left]

private theorem integrate_mul_right (n : Nat) (vs : List Nat) (b : Bind)
    (f : Bind → Int) (c : Int) :
    integrate n vs b (fun x => f x * c) = integrate n vs b f * c := by
  induction vs generalizing b with
  | nil => simp [integrate]
  | cons v vs ih => simp [integrate, ih, sum_mul_right]

private theorem integrate_zero (n : Nat) (vs : List Nat) (b : Bind) :
    integrate n vs b (fun _ => (0 : Int)) = 0 := by
  induction vs generalizing b with
  | nil => rfl
  | cons v vs ih =>
      change ((List.range n).map (fun x => integrate n vs (put b v x)
        (fun _ => (0 : Int)))).sum = 0
      rw [sum_map_congr _ (fun _ => integrate n vs _ (fun _ => (0 : Int)))
        (fun _ => 0) (fun x _ => ih (put b v x)), sum_zero]

private theorem integrate_list_sum {α} (n : Nat) (vs : List Nat) (b : Bind)
    (l : List α) (F : α → Bind → Int) :
    integrate n vs b (fun x => (l.map (fun a => F a x)).sum) =
      (l.map (fun a => integrate n vs b (F a))).sum := by
  induction l with
  | nil => simp [integrate_zero]
  | cons a l ih => simp only [List.map_cons, List.sum_cons, integrate_add, ih]

private theorem integrate_fixed (n : Nat) (vs : List Nat) (b : Bind) (v : Nat)
    (hv : v ∉ vs) (F : Nat → Bind → Int) :
    integrate n vs b (fun x => F (x v) x) =
      integrate n vs b (fun x => F (b v) x) := by
  induction vs generalizing b with
  | nil => rfl
  | cons w ws ih =>
      have hvw : v ≠ w := by intro h; subst w; exact hv (by simp)
      have hvws : v ∉ ws := by intro h; exact hv (by simp [h])
      change ((List.range n).map (fun t => integrate n ws (put b w t)
        (fun x => F (x v) x))).sum =
        ((List.range n).map (fun t => integrate n ws (put b w t)
          (fun x => F (b v) x))).sum
      apply sum_map_congr
      intro t ht
      rw [ih (put b w t) hvws, put_get_other b w v t hvw]

private theorem integrate_fixed2 (n : Nat) (vs : List Nat) (b : Bind) (v w : Nat)
    (hv : v ∉ vs) (hw : w ∉ vs) (F : Nat → Nat → Bind → Int) :
    integrate n vs b (fun x => F (x v) (x w) x) =
      integrate n vs b (fun x => F (b v) (b w) x) := by
  calc
    integrate n vs b (fun x => F (x v) (x w) x)
        = integrate n vs b (fun x => F (b v) (x w) x) :=
          integrate_fixed n vs b v hv (fun u x => F u (x w) x)
    _ = integrate n vs b (fun x => F (b v) (b w) x) :=
          integrate_fixed n vs b w hw (fun u x => F (b v) u x)

/-! Variable elimination is integration in a different order. -/













private theorem respects_msg (n v : Nat) (inc : List Factor)
    (hres : ∀ f ∈ inc, Respects f) :
    Respects ⟨(inc.flatMap Factor.scope).eraseDups.filter (fun w => w != v),
      fun b => integrate n [v] b (product inc)⟩ := by
  intro b b' hb
  change ((List.range n).map (fun x => product inc (put b v x))).sum =
    ((List.range n).map (fun x => product inc (put b' v x))).sum
  apply sum_map_congr
  intro x hx
  apply product_respects_eq hres
  intro f hf w hw
  by_cases hwv : w = v
  · subst w; simp [put]
  · simp [put, hwv]
    apply hb
    have hwmem : w ∈ f.scope := by simpa using hw
    have hwflat : w ∈ inc.flatMap Factor.scope := List.mem_flatMap.mpr ⟨f, hf, hwmem⟩
    have hwErase : w ∈ (inc.flatMap Factor.scope).eraseDups := List.mem_eraseDups.mpr hwflat
    have hmem : w ∈ (inc.flatMap Factor.scope).eraseDups.filter (fun w => w != v) :=
      List.mem_filter.mpr ⟨hwErase, by simp [hwv]⟩
    simpa using hmem

private theorem product_eliminate (n v : Nat) (fs : List Factor) (b : Bind)
    (hres : ∀ f ∈ fs, Respects f) :
    product (eliminate n v fs) b = integrate n [v] b (product fs) := by
  dsimp only [eliminate]
  let inc := (fs.partition (fun f : Factor => f.scope.contains v)).fst
  let rest := (fs.partition (fun f : Factor => f.scope.contains v)).snd
  have hinc_res : ∀ f ∈ inc, Respects f := by
    intro f hf; exact hres f (mem_of_partition_fst hf)
  have hrest_res : ∀ f ∈ rest, Respects f := by
    intro f hf; exact hres f (mem_of_partition_snd hf)
  have hrest_not : ∀ f ∈ rest, f.scope.contains v = false := by
    intro f hf; exact mem_partition_notp (fun g : Factor => g.scope.contains v) hf
  change (integrate n [v] b (fun x => product inc x)) * product rest b =
    integrate n [v] b (product fs)
  change ((List.range n).map (fun x => product inc (put b v x))).sum * product rest b =
    ((List.range n).map (fun x => product fs (put b v x))).sum
  rw [← sum_mul_right]
  apply sum_map_congr
  intro x hx
  rw [← product_put_eq hrest_res hrest_not b x]
  change product inc (put b v x) * product rest (put b v x) = product fs (put b v x)
  unfold product
  rw [← product_partition_get (fun f : Factor => f.scope.contains v) fs (put b v x)]

private theorem respects_eliminate (n v : Nat) (fs : List Factor)
    (hres : ∀ f ∈ fs, Respects f) : ∀ f ∈ eliminate n v fs, Respects f := by
  intro f hf
  dsimp only [eliminate] at hf
  simp only [List.mem_cons] at hf
  rcases hf with rfl | hf
  · exact respects_msg n v (fs.partition (fun g : Factor => g.scope.contains v)).fst
      (by intro g hg; exact hres g (mem_of_partition_fst hg))
  · exact hres f (mem_of_partition_snd hf)

private theorem product_fold_eliminate (n : Nat) (vs : List Nat) (fs : List Factor)
    (b : Bind) (hres : ∀ f ∈ fs, Respects f) :
    product (vs.foldl (fun fs v => eliminate n v fs) fs) b =
      integrate n vs b (product fs) := by
  induction vs generalizing fs with
  | nil => rfl
  | cons v vs ih =>
      change product (vs.foldl (fun fs v => eliminate n v fs) (eliminate n v fs)) b =
        integrate n (v :: vs) b (product fs)
      rw [ih (eliminate n v fs) (respects_eliminate n v fs hres),
        integrate_cons_singleton]
      exact integrate_congr n vs b _ _ (fun b' => product_eliminate n v fs b' hres)

private theorem elimination_eq_reference (p : Pattern) (n : Nat) (db : DB) (b : Bind) :
    elimination p n db b = reference p n db b := by
  unfold elimination reference
  rw [product_fold_eliminate]
  · exact integrate_congr n p.freeVars b _ _ (fun x => by simp [factors, product, Function.comp_def])
  · intro f hf
    rcases List.mem_map.mp hf with ⟨a, ha, rfl⟩
    exact respects_value db a

/-! Telescoping product differences and anchored repair. -/




private theorem zipIdx_succ_map {α} (l : List α) (n : Nat) :
    l.zipIdx (n+1) = (l.zipIdx n).map (fun x => (x.1, x.2+1)) := by
  induction l generalizing n with
  | nil => rfl
  | cons a l ih => rw [List.zipIdx_cons, List.zipIdx_cons, ih]; rfl

private theorem prod_diff_telescope (atoms : List Atom) (old new : DB) (b : Bind) :
    (atoms.map (fun a => value new a b)).prod - (atoms.map (fun a => value old a b)).prod =
      ((atoms.zipIdx.map (fun (a, i) =>
        (value new a b - value old a b) * cpExcl atoms old new i b)).sum) := by
  induction atoms with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.prod_cons, List.zipIdx_cons]
      rw [cpExcl_zero a as old new b]
      have hzip : (as.zipIdx (0+1)).map (fun (x : Atom × Nat) =>
          (value new x.1 b - value old x.1 b) * cpExcl (a :: as) old new x.2 b) =
          (as.zipIdx.map (fun (t, i) =>
            (value new t b - value old t b) * (value new a b * cpExcl as old new i b))) := by
        rw [zipIdx_succ_map as 0]
        simp only [List.map_map, Function.comp_def, cpExcl_succ]
      rw [hzip]
      have hcomm : (as.zipIdx.map (fun (t, i) =>
            (value new t b - value old t b) * (value new a b * cpExcl as old new i b))).sum =
          value new a b * (as.zipIdx.map (fun (t, i) =>
            (value new t b - value old t b) * cpExcl as old new i b)).sum := by
        rw [← sum_mul_left]
        apply sum_map_congr
        intro x hx
        rcases x with ⟨t, i⟩
        ac_rfl
      rw [List.sum_cons, hcomm, ← ih, Int.sub_mul, Int.mul_sub]
      omega

private theorem pivot_point (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (j : Nat) (a : Atom) (hsd : a.src ≠ a.dst) (u w : Nat) :
    let vars := p.freeVars.filter (fun v => v != a.src && v != a.dst)
    let b' := put (put b a.src u) a.dst w
    integrate n vars b' (fun x => (value new a x - value old a x) * cpExcl p.atoms old new j x) =
      (new a.rel u w - old a.rel u w) *
        integrate n vars b' (fun x => cpExcl p.atoms old new j x) := by
  dsimp only
  let vars := p.freeVars.filter (fun v => v != a.src && v != a.dst)
  let b' := put (put b a.src u) a.dst w
  have hsrc_not : a.src ∉ vars := by
    dsimp only [vars]; intro h; have hm := (List.mem_filter.mp h).2; simp at hm
  have hdst_not : a.dst ∉ vars := by
    dsimp only [vars]; intro h; have hm := (List.mem_filter.mp h).2; simp at hm
  have hsrc_b : b' a.src = u := put_src_dst b a.src a.dst u w hsd
  have hdst_b : b' a.dst = w := by simp [b', put]
  change integrate n vars b'
      (fun x => (new a.rel (x a.src) (x a.dst) - old a.rel (x a.src) (x a.dst)) *
        cpExcl p.atoms old new j x) =
    (new a.rel u w - old a.rel u w) * integrate n vars b' (fun x => cpExcl p.atoms old new j x)
  rw [integrate_fixed2 n vars b' a.src a.dst hsrc_not hdst_not
    (fun u v x => (new a.rel u v - old a.rel u v) * cpExcl p.atoms old new j x), hsrc_b, hdst_b,
    integrate_mul_left]



private theorem integrate_extract (n v : Nat) (vs : List Nat) (b : Bind) (f : Bind → Int)
    (hnd : vs.Nodup) (hv : v ∈ vs) :
    integrate n vs b f = integrate n [v] b (fun b' => integrate n (vs.erase v) b' f) := by
  induction vs generalizing b f with
  | nil => simp at hv
  | cons w ws ih =>
      by_cases hwv : w == v
      · have hwv' : w = v := Nat.eq_of_beq_eq_true hwv
        subst w
        rw [List.erase_cons_head]
        rfl
      · have hvw : v ∈ ws := by
          simp only [List.mem_cons] at hv
          rcases hv with rfl | hv
          · simp at hwv
          · exact hv
        have hndws : ws.Nodup := (List.nodup_cons.mp hnd).2
        calc
          integrate n (w :: ws) b f
              = integrate n ws b (fun b' => integrate n [w] b' f) :=
                integrate_cons_singleton n w ws b f
          _ = integrate n [v] b (fun b' => integrate n (ws.erase v) b'
                (fun b'' => integrate n [w] b'' f)) :=
                ih b (fun b' => integrate n [w] b' f) hndws hvw
          _ = integrate n [v] b (fun b' => integrate n (w :: ws.erase v) b' f) := by
                apply integrate_congr; intro b'
                exact (integrate_cons_singleton n w (ws.erase v) b' f).symm
          _ = integrate n [v] b (fun b' => integrate n ((w :: ws).erase v) b' f) := by
                rw [List.erase_cons_tail hwv]

private theorem sum_filter_eq {α} (l : List α) (p : α → Bool) (g : α → Int)
    (h : ∀ x ∈ l, p x = false → g x = 0) :
    ((l.filter p).map g).sum = (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      by_cases hx : p x = true
      · simp [hx, ih (fun y hy hp => h y (by simp [hy]) hp)]
      · have hx0 : g x = 0 := h x (by simp) (by cases h' : p x <;> simp_all)
        simp [hx, hx0, ih (fun y hy hp => h y (by simp [hy]) hp)]

private theorem pivot_integral_eq (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (j : Nat) (a : Atom) (hnd : p.freeVars.Nodup) (hsd : a.src ≠ a.dst) :
    integrate n p.freeVars b
        (fun x => (value new a x - value old a x) * cpExcl p.atoms old new j x) =
      pivotTerm p n old new b j a := by
  let vs := p.freeVars
  let vars := vs.filter (fun v => v != a.src && v != a.dst)
  let f : Bind → Int := fun x =>
    (value new a x - value old a x) * cpExcl p.atoms old new j x
  have hsrc_not : a.src ∉ vars := by simp [vars]
  have hdst_not : a.dst ∉ vars := by simp [vars]
  by_cases hs : a.src ∈ vs
  · by_cases hd : a.dst ∈ vs
    · have hd_erase : a.dst ∈ vs.erase a.src := by
        rw [← filter_ne_eq_erase vs a.src hnd]
        exact List.mem_filter.mpr ⟨hd, by simp [hsd.symm]⟩
      calc
        integrate n vs b f
            = integrate n [a.src] b (fun b' => integrate n (vs.erase a.src) b' f) :=
              integrate_extract n a.src vs b f hnd hs
        _ = integrate n [a.src] b (fun b' => integrate n [a.dst] b'
              (fun b'' => integrate n ((vs.erase a.src).erase a.dst) b'' f)) := by
              apply integrate_congr; intro b'
              exact integrate_extract n a.dst (vs.erase a.src) b' f (hnd.erase _) hd_erase
        _ = integrate n [a.src] b (fun b' => integrate n [a.dst] b'
              (fun b'' => integrate n vars b'' f)) := by
              apply integrate_congr; intro b'
              apply integrate_congr; intro b''
              rw [show (vs.erase a.src).erase a.dst = vars from
                erase_erase_filter vs a.src a.dst hnd]
        _ = pivotTerm p n old new b j a := by
              dsimp only [f, pivotTerm]
              have hsc : p.freeVars.contains a.src = true := List.contains_iff_mem.mpr hs
              have hdc : p.freeVars.contains a.dst = true := List.contains_iff_mem.mpr hd
              rw [hsc, hdc]
              change ((List.range n).map (fun u => ((List.range n).map (fun v =>
                integrate n vars (put (put b a.src u) a.dst v) f)).sum)).sum =
                ((List.range n).map (fun u => (((List.range n).filter
                  (fun v => old a.rel u v != new a.rel u v)).map
                    (fun v => (new a.rel u v - old a.rel u v) *
                      integrate n vars (put (put b a.src u) a.dst v)
                        (fun x => cpExcl p.atoms old new j x))).sum)).sum
              apply congrArg List.sum
              apply List.map_congr_left
              intro u hu
              have hfac : (fun v => integrate n vars (put (put b a.src u) a.dst v) f) =
                  (fun v => (new a.rel u v - old a.rel u v) *
                    integrate n vars (put (put b a.src u) a.dst v)
                      (fun x => cpExcl p.atoms old new j x)) := by
                funext v
                exact pivot_point p n old new b j a hsd u v
              rw [hfac]
              exact (sum_filter_eq _ _ _ (by
                intro v hv hp
                have heq : old a.rel u v = new a.rel u v := by
                  cases h' : (old a.rel u v == new a.rel u v) <;> simp_all
                rw [heq]; simp)).symm
    · have hvars : vs.erase a.src = vars := by
        rw [← filter_ne_eq_erase vs a.src hnd]
        apply List.filter_congr
        intro x hx
        by_cases hxd : x = a.dst
        · subst x; exact False.elim (hd hx)
        · simp [hxd]
      calc
        integrate n vs b f
            = integrate n [a.src] b (fun b' => integrate n (vs.erase a.src) b' f) :=
              integrate_extract n a.src vs b f hnd hs
        _ = integrate n [a.src] b (fun b' => integrate n vars b' f) := by
              apply integrate_congr; intro b'; rw [hvars]
        _ = pivotTerm p n old new b j a := by
              dsimp only [f, pivotTerm]
              have hsc : p.freeVars.contains a.src = true := List.contains_iff_mem.mpr hs
              have hdc : p.freeVars.contains a.dst = false := by simpa using hd
              rw [hsc, hdc]
              simp only [Bool.false_eq_true, ite_false, ite_true, List.map_singleton,
                List.sum_singleton, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil,
                Int.add_zero]
              change ((List.range n).map (fun u => integrate n vars (put b a.src u) f)).sum =
                ((List.range n).map (fun u => ((([b a.dst].filter
                  (fun v => old a.rel u v != new a.rel u v)).map
                    (fun v => (new a.rel u v - old a.rel u v) *
                      integrate n vars (put (put b a.src u) a.dst v)
                        (fun x => cpExcl p.atoms old new j x))).sum))).sum
              apply sum_map_congr
              intro u hu
              let G : Nat → Int := fun v => (new a.rel u v - old a.rel u v) *
                integrate n vars (put (put b a.src u) a.dst v)
                  (fun x => cpExcl p.atoms old new j x)
              change integrate n vars (put b a.src u) f =
                ((([b a.dst].filter (fun v => old a.rel u v != new a.rel u v)).map G).sum)
              rw [sum_filter_eq [b a.dst] (fun v => old a.rel u v != new a.rel u v) G (by
                intro v hv hp
                have heq : old a.rel u v = new a.rel u v := by
                  cases h' : (old a.rel u v == new a.rel u v) <;> simp_all
                dsimp only [G]
                rw [heq]; simp)]
              simp only [List.map_singleton, List.sum_singleton]
              dsimp only [G]
              rw [put_keep_other b a.src a.dst u hsd]
              simpa only [f, put_keep_other b a.src a.dst u hsd] using
                pivot_point p n old new b j a hsd u (b a.dst)
  · by_cases hd : a.dst ∈ vs
    · have hvars : vs.erase a.dst = vars := by
        rw [← filter_ne_eq_erase vs a.dst hnd]
        apply List.filter_congr
        intro x hx
        by_cases hxs : x = a.src
        · subst x; exact False.elim (hs hx)
        · simp [hxs]
      calc
        integrate n vs b f
            = integrate n [a.dst] b (fun b' => integrate n (vs.erase a.dst) b' f) :=
              integrate_extract n a.dst vs b f hnd hd
        _ = integrate n [a.dst] b (fun b' => integrate n vars b' f) := by
              apply integrate_congr; intro b'; rw [hvars]
        _ = pivotTerm p n old new b j a := by
              dsimp only [f, pivotTerm]
              have hsc : p.freeVars.contains a.src = false := by simpa using hs
              have hdc : p.freeVars.contains a.dst = true := List.contains_iff_mem.mpr hd
              rw [hsc, hdc]
              simp only [Bool.false_eq_true, ite_false, ite_true, List.filter_cons,
                beq_self_eq_true, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil,
                Int.add_zero]
              change ((List.range n).map (fun w => integrate n vars (put b a.dst w) f)).sum =
                (((List.range n).filter (fun v =>
                    old a.rel (b a.src) v != new a.rel (b a.src) v)).map
                    (fun v => (new a.rel (b a.src) v - old a.rel (b a.src) v) *
                      integrate n vars (put (put b a.src (b a.src)) a.dst v)
                        (fun x => cpExcl p.atoms old new j x))).sum
              let G : Nat → Int := fun v =>
                (new a.rel (b a.src) v - old a.rel (b a.src) v) *
                  integrate n vars (put (put b a.src (b a.src)) a.dst v)
                    (fun x => cpExcl p.atoms old new j x)
              change ((List.range n).map (fun w => integrate n vars (put b a.dst w) f)).sum =
                (((List.range n).filter
                  (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v)).map G).sum
              rw [sum_filter_eq (List.range n)
                (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v) G (by
                  intro v hv hp
                  have heq : old a.rel (b a.src) v = new a.rel (b a.src) v := by
                    cases h' : (old a.rel (b a.src) v == new a.rel (b a.src) v) <;> simp_all
                  dsimp only [G]
                  rw [heq]; simp)]
              apply sum_map_congr
              intro w hw
              dsimp only [G]
              rw [put_pinned b a.src]
              simpa only [f, put_pinned b a.src, put_keep_other b a.src a.dst w hsd] using
                pivot_point p n old new b j a hsd (b a.src) w
    · have hvars : vs = vars := by
        have hf : vs.filter (fun v => v != a.src && v != a.dst) = vs := by
          apply List.filter_eq_self.mpr
          intro x hx
          have hxs : x ≠ a.src := by intro h; subst x; exact hs hx
          have hxd : x ≠ a.dst := by intro h; subst x; exact hd hx
          simp [hxs, hxd]
        exact hf.symm
      calc
        integrate n vs b f = integrate n vars b f := by rw [hvars]
        _ = pivotTerm p n old new b j a := by
              dsimp only [f, pivotTerm]
              have hsc : p.freeVars.contains a.src = false := by simpa using hs
              have hdc : p.freeVars.contains a.dst = false := by simpa using hd
              rw [hsc, hdc]
              simp only [Bool.false_eq_true, ite_false, List.map_singleton, List.sum_singleton]
              let G : Nat → Int := fun v =>
                (new a.rel (b a.src) v - old a.rel (b a.src) v) *
                  integrate n vars (put (put b a.src (b a.src)) a.dst v)
                    (fun x => cpExcl p.atoms old new j x)
              change integrate n vars b f =
                ((([b a.dst].filter
                  (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v)).map G).sum)
              rw [sum_filter_eq [b a.dst]
                (fun v => old a.rel (b a.src) v != new a.rel (b a.src) v) G (by
                  intro v hv hp
                  have heq : old a.rel (b a.src) v = new a.rel (b a.src) v := by
                    cases h' : (old a.rel (b a.src) v == new a.rel (b a.src) v) <;> simp_all
                  dsimp only [G]
                  rw [heq]; simp)]
              simp only [List.map_singleton, List.sum_singleton]
              dsimp only [G]
              rw [put_pinned b a.src, put_pinned b a.dst]
              simpa only [f, put_pinned b a.src, put_pinned b a.dst] using
                pivot_point p n old new b j a hsd (b a.src) (b a.dst)

private theorem anchored_repair_generic (p : Pattern) (n : Nat) (old new : DB) (b : Bind)
    (hnd : p.freeVars.Nodup) (hsd : ∀ a ∈ p.atoms, a.src ≠ a.dst) :
    reference p n new b - reference p n old b =
      (p.atoms.zipIdx.map (fun (a, i) => pivotTerm p n old new b i a)).sum := by
  have htel : ∀ x : Bind,
      (p.atoms.map (fun a => value new a x)).prod - (p.atoms.map (fun a => value old a x)).prod =
        ((p.atoms.zipIdx.map (fun (a, i) =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x)).sum) :=
    fun x => prod_diff_telescope p.atoms old new x
  calc
    reference p n new b - reference p n old b
        = integrate n p.freeVars b (fun x => (p.atoms.map (fun a => value new a x)).prod) -
            integrate n p.freeVars b (fun x => (p.atoms.map (fun a => value old a x)).prod) := rfl
    _ = integrate n p.freeVars b (fun x =>
          (p.atoms.map (fun a => value new a x)).prod -
          (p.atoms.map (fun a => value old a x)).prod) := by rw [integrate_sub]
    _ = integrate n p.freeVars b (fun x => (p.atoms.zipIdx.map (fun (a, i) =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x)).sum) := by
          exact integrate_congr n p.freeVars b _ _ htel
    _ = (p.atoms.zipIdx.map (fun (a, i) => integrate n p.freeVars b (fun x =>
          (value new a x - value old a x) * cpExcl p.atoms old new i x))).sum :=
          integrate_list_sum n p.freeVars b _ _
    _ = (p.atoms.zipIdx.map (fun (a, i) => pivotTerm p n old new b i a)).sum := by
          apply sum_map_congr
          intro ai hai
          rcases ai with ⟨a, i⟩
          have hmem : a ∈ p.atoms := by
            have hz := List.mem_zipIdx' hai
            rw [hz.2]
            exact List.get_mem p.atoms ⟨i, hz.1⟩
          exact pivot_integral_eq p n old new b i a hnd (hsd a hmem)

private theorem bridge_pos_iff (n : Nat) (db : DB) (r s x y : Nat)
    (h : ∀ r i j, 0 ≤ db r i j) :
    0 < bridge n db r s x y ↔ ∃ k, k < n ∧ 0 < db r x k ∧ 0 < db s k y := by
  change 0 < rsum n (fun k => db r x k * db s k y) ↔
    ∃ k, k < n ∧ 0 < db r x k ∧ 0 < db s k y
  rw [rsum_pos_iff]
  · constructor
    · rintro ⟨k, hk, hp⟩
      exact ⟨k, hk, (int_mul_pos_of_nonneg (h r x k) (h s k y)).mp hp⟩
    · rintro ⟨k, hk, h1, h2⟩
      exact ⟨k, hk, (int_mul_pos_of_nonneg (h r x k) (h s k y)).mpr ⟨h1, h2⟩⟩
  · intro i hi
    exact Int.mul_nonneg (h r x i) (h s i y)

private theorem twohop_reference_factor (n : Nat) (db : DB) (b : Bind) :
    reference TwoHopAntiWitness.pattern n db b =
      rsum n (fun z => bridge n db 0 1 (b 0) z * bridge n db 2 1 (b 0) z *
        total n (db 0 z)) := by
  simp [reference, integrate, TwoHopAntiWitness.pattern, value, put, bridge, total]
  change rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x2 =>
    db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) =
    rsum n (fun z => (rsum n (fun k => db 0 (b 0) k * db 1 k z)) *
      (rsum n (fun k => db 2 (b 0) k * db 1 k z)) * rsum n (db 0 z))
  calc
    rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x2 =>
        db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4)))))))
        = rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x4 =>
            db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) :=
          rsum_swap34 n _
    _ = rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) := by
          apply rsum_congr; intro x1 hx1
          exact rsum_comm n n (fun x3 x2 => rsum n (fun x4 =>
            db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4)))))
    _ = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) :=
          rsum_comm n n _
    _ = rsum n (fun z => (rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 z)) *
          (rsum n (fun x3 => db 2 (b 0) x3 * db 1 x3 z)) * rsum n (db 0 z)) := by
          apply rsum_congr
          intro z hz
          simpa only [Int.mul_assoc] using rsum_prod3 n n n
            (fun x1 => db 0 (b 0) x1 * db 1 x1 z)
            (fun x3 => db 2 (b 0) x3 * db 1 x3 z) (db 0 z)

theorem sound_TwoHopAntiWitness_IndependentWitness : TwoHopAntiWitness.IndependentWitness.Goal := by
  intro n db b hnonneg
  rw [twohop_reference_factor]
  change 0 < rsum n (fun z =>
    (rsum n (fun k => db 0 (b 0) k * db 1 k z)) *
      (rsum n (fun k => db 2 (b 0) k * db 1 k z)) * rsum n (db 0 z)) ↔
    ∃ z, z < n ∧ 0 < rsum n (fun k => db 0 (b 0) k * db 1 k z) ∧
      0 < rsum n (fun k => db 2 (b 0) k * db 1 k z) ∧ 0 < rsum n (db 0 z)
  rw [rsum_pos_iff]
  · constructor
    · rintro ⟨z, hz, hp⟩
      have hpos := int_mul_pos_of_nonneg
        (a := rsum n (fun i => db 0 (b 0) i * db 1 i z) *
          rsum n (fun i => db 2 (b 0) i * db 1 i z))
        (b := total n (db 0 z))
        (Int.mul_nonneg (rsum_nonneg n _ (fun i hi =>
          Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
          (rsum_nonneg n _ (fun i hi =>
            Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z))))
        (rsum_nonneg n (db 0 z) (fun i hi => hnonneg 0 z i))
      have h1 := hpos.mp hp
      have hb := int_mul_pos_of_nonneg
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z)))
      have hbridges := hb.mp (And.left h1)
      exact ⟨z, hz, And.left hbridges, And.right hbridges, And.right h1⟩
    · rintro ⟨z, hz, h1, h2, h3⟩
      have hb := int_mul_pos_of_nonneg
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z)))
      have hpos := int_mul_pos_of_nonneg
        (a := rsum n (fun i => db 0 (b 0) i * db 1 i z) *
          rsum n (fun i => db 2 (b 0) i * db 1 i z))
        (b := total n (db 0 z))
        (Int.mul_nonneg (rsum_nonneg n _ (fun i hi =>
          Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
          (rsum_nonneg n _ (fun i hi =>
            Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z))))
        (rsum_nonneg n (db 0 z) (fun i hi => hnonneg 0 z i))
      exact ⟨z, hz, hpos.mpr ⟨hb.mpr ⟨h1, h2⟩, h3⟩⟩
  · intro i hi
    exact Int.mul_nonneg
      (Int.mul_nonneg (rsum_nonneg n _ (fun j hj =>
        Int.mul_nonneg (hnonneg 0 (b 0) j) (hnonneg 1 j i)))
        (rsum_nonneg n _ (fun j hj =>
          Int.mul_nonneg (hnonneg 2 (b 0) j) (hnonneg 1 j i))))
      (rsum_nonneg n (db 0 i) (fun j hj => hnonneg 0 i j))

theorem sound_HubWithChords_ChordComponents : HubWithChords.ChordComponents.Goal := by
  intro n db b
  unfold reference
  have hperm : HubWithChords.pattern.freeVars.Perm [0,1,2,3,4,5] := by decide
  rw [integrate_perm n hperm b]
  simp [integrate, HubWithChords.pattern, value, put, total, dot]
  change rsum n (fun x => rsum n (fun a => rsum n (fun b' => rsum n (fun c =>
    rsum n (fun d => rsum n (fun e =>
      db 0 x a * (db 1 x b' * (db 2 x c * (db 3 x d * (db 4 x e * (db 5 a b' * db 6 c d))))))))))) =
    rsum n (fun x => (rsum n (fun a => db 0 x a * rsum n (fun b' => db 5 a b' * db 1 x b'))) *
      (rsum n (fun c => db 2 x c * rsum n (fun d => db 6 c d * db 3 x d))) * rsum n (db 4 x))
  have hEq :
      rsum n (fun x =>
        (rsum n (fun a => db 0 x a * rsum n (fun b' => db 5 a b' * db 1 x b'))) *
        (rsum n (fun c => db 2 x c * rsum n (fun d => db 6 c d * db 3 x d))) *
        rsum n (db 4 x)) =
      rsum n (fun x =>
        (rsum n (fun a => rsum n (fun b' => db 0 x a * (db 1 x b' * db 5 a b')))) *
        (rsum n (fun c => rsum n (fun d => db 2 x c * (db 3 x d * db 6 c d)))) *
        rsum n (db 4 x)) := by
    apply rsum_congr
    intro x hx
    rw [show rsum n (fun a => db 0 x a * rsum n (fun b' => db 5 a b' * db 1 x b')) =
        rsum n (fun a => rsum n (fun b' => db 0 x a * (db 1 x b' * db 5 a b'))) by
          apply rsum_congr; intro a ha
          rw [rsum_const_mul]
          have hb : rsum n (fun b' => db 5 a b' * db 1 x b') =
              rsum n (fun b' => db 1 x b' * db 5 a b') := by
            apply rsum_congr
            intro b' hb'
            ac_rfl
          rw [hb]]
    rw [show rsum n (fun c => db 2 x c * rsum n (fun d => db 6 c d * db 3 x d)) =
        rsum n (fun c => rsum n (fun d => db 2 x c * (db 3 x d * db 6 c d))) by
          apply rsum_congr; intro c hc
          rw [rsum_const_mul]
          have hd : rsum n (fun d => db 6 c d * db 3 x d) =
              rsum n (fun d => db 3 x d * db 6 c d) := by
            apply rsum_congr
            intro d hd
            ac_rfl
          rw [hd]]
  rw [hEq, rsum_factor_two_pairs]

theorem sound_IntersectingCycles_TwoSeparators : IntersectingCycles.TwoSeparators.Goal := by
  intro n db b
  unfold reference
  have hperm : IntersectingCycles.pattern.freeVars.Perm [2,3,1,0,4,5] := by decide
  rw [integrate_perm n hperm b]
  simp [integrate, IntersectingCycles.pattern, value, put, bridge, total]
  have hfold : ∀ f : Nat → Int, ((List.range n).map f).sum = rsum n f := fun _ => rfl
  simp only [hfold]
  have hreorder :
      rsum n (fun x => rsum n (fun x_1 => rsum n (fun x_2 => rsum n (fun x_3 => rsum n (fun x_4 => rsum n (fun x_5 =>
        db 0 x_3 x_2 * (db 0 x_2 x * (db 0 x x_1 * (db 0 x_1 x_3 * (db 1 x x_4 * (db 2 x_4 x_5 * db 2 x_5 x_1))))))))))) =
      rsum n (fun y => rsum n (fun z => rsum n (fun u => rsum n (fun w => rsum n (fun v => rsum n (fun q =>
        db 0 y z * (db 0 z w * (db 0 w u * (db 0 u y * (db 1 y v * (db 2 v q * db 2 q z))))))))))) := by
    apply rsum_congr; intro x hx
    apply rsum_congr; intro x1 hx1
    apply rsum_congr; intro x2 hx2
    apply rsum_congr; intro x3 hx3
    apply rsum_congr; intro x4 hx4
    apply rsum_congr; intro x5 hx5
    ac_rfl
  rw [hreorder, rsum_factor_paths]
  apply rsum_congr
  intro y hy
  apply rsum_congr
  intro z hz
  have hFirst : rsum n (fun u => rsum n (fun w => db 0 z w * (db 0 w u * db 0 u y))) =
      rsum n (fun u => (rsum n (fun w => db 0 z w * db 0 w u)) * db 0 u y) := by
    apply rsum_congr
    intro u hu
    have : rsum n (fun w => db 0 z w * (db 0 w u * db 0 u y)) =
        rsum n (fun w => (db 0 z w * db 0 w u) * db 0 u y) := by
      apply rsum_congr; intro w hw; ac_rfl
    rw [this, rsum_mul_const n (fun w => db 0 z w * db 0 w u) (db 0 u y)]
  have hSecond : rsum n (fun v => rsum n (fun q => db 1 y v * (db 2 v q * db 2 q z))) =
      rsum n (fun v => (rsum n (fun q => db 1 y q * db 2 q v)) * db 2 v z) := by
    rw [rsum_comm n n (fun v q => db 1 y v * (db 2 v q * db 2 q z))]
    change rsum n (fun v => rsum n (fun q => db 1 y q * (db 2 q v * db 2 v z))) = rsum n (fun v => (rsum n (fun q => db 1 y q * db 2 q v)) * db 2 v z)
    apply rsum_congr
    intro v hv
    have : rsum n (fun q => db 1 y q * (db 2 q v * db 2 v z)) =
        rsum n (fun q => (db 1 y q * db 2 q v) * db 2 v z) := by
      apply rsum_congr; intro q hq; ac_rfl
    rw [this, rsum_mul_const n (fun q => db 1 y q * db 2 q v) (db 2 v z)]
  rw [hFirst, hSecond]

/-! The five boundary-message goals. -/

theorem sound_TwoHopAntiWitness_BoundaryMessages : TwoHopAntiWitness.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference TwoHopAntiWitness.pattern n db b

theorem sound_HubWithChords_BoundaryMessages : HubWithChords.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference HubWithChords.pattern n db b

theorem sound_SupplierClique_BoundaryMessages : SupplierClique.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference SupplierClique.pattern n db b

theorem sound_IntersectingCycles_BoundaryMessages : IntersectingCycles.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference IntersectingCycles.pattern n db b

theorem sound_ParallelLineage_BoundaryMessages : ParallelLineage.BoundaryMessages.Goal := by
  intro n db b
  exact elimination_eq_reference ParallelLineage.pattern n db b

/-! The five anchored-repair goals. -/

theorem sound_TwoHopAntiWitness_AnchoredRepair : TwoHopAntiWitness.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic TwoHopAntiWitness.pattern n old new b (by decide) (by decide)

theorem sound_HubWithChords_AnchoredRepair : HubWithChords.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic HubWithChords.pattern n old new b (by decide) (by decide)

theorem sound_SupplierClique_AnchoredRepair : SupplierClique.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic SupplierClique.pattern n old new b (by decide) (by decide)

theorem sound_IntersectingCycles_AnchoredRepair : IntersectingCycles.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic IntersectingCycles.pattern n old new b (by decide) (by decide)

theorem sound_ParallelLineage_AnchoredRepair : ParallelLineage.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic ParallelLineage.pattern n old new b (by decide) (by decide)

end TinylambOpt.ResearchProofs.Atlas.JoinPlans.ChordAndWitnessBoundaryMessages
