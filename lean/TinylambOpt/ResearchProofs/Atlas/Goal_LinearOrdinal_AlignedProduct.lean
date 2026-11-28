import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_2a5e0ea711
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f55a9f57b9

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `LinearOrdinal.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_LinearOrdinal_AlignedProduct
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f55a9f57b9.V1 (sum_map_const)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_2a5e0ea711.V1 (bezout_one_coeff bezout_spec sum_range_single)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V4 (choose2_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (filterMap_congr' filterMap_some_eq_map squares_succ sum_map_add sum_map_eq_zero sum_prod sum_range_succ tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Bezout coefficient for a stride-1 lane -/



private theorem unit_root_sub (s d : Nat) :
    (((s : Int) * (bezout 1 d).1 - (s : Int)) % (d : Int)) = 0 := by
  have h := bezout_one_coeff d
  apply Int.emod_eq_zero_of_dvd
  refine ⟨-(s : Int) * (bezout 1 d).2, ?_⟩
  grind

private theorem intersection_linear (n s d m : Nat) (ab as bb bs : Int)
    (hn : n ≠ 0) (hm : m ≠ 0) (hd : 0 < d) :
    intersection (positions ⟨0, 1, n, ab, as⟩) (positions ⟨s, d, m, bb, bs⟩) =
      let high := min ((n - 1 : Nat) : Int) ((s : Int) + ((m - 1 : Nat) : Int) * (d : Int))
      ⟨(s : Int), d, if (s : Int) ≤ high then ((high - (s : Int)) / (d : Int)).toNat + 1 else 0⟩ := by
  simp [positions, intersection, hn, hm, Nat.ne_of_gt hd, Nat.gcd_one_left, unit_root_sub, lastVal]

/-! ## List sum helpers -/



private theorem rows_linear (c : Config) :
    rows LinearOrdinal.layout c = (List.range c.n).map (fun (i : Nat) => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  rw [show (List.range c.n).filterMap (fun (i : Nat) =>
        (LinearOrdinal.layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).filterMap (fun (i : Nat) => some (i, c.base + c.step * (i : Int))) from by
    apply filterMap_congr'
    intro i hi
    simp [LinearOrdinal.layout]]
  exact filterMap_some_eq_map _ _



private theorem sum_map_mul_left {α : Type} (l : List α) (f : α → Int) (c : Int) :
    (l.map (fun x => c * f x)).sum = c * (l.map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.mul_add]


private theorem sum_map_sum_comm {α β : Type} (la : List α) (lb : List β) (f : α → β → Int) :
    (la.map (fun a => (lb.map (fun b => f a b)).sum)).sum =
      (lb.map (fun b => (la.map (fun a => f a b)).sum)).sum := by
  induction la with
  | nil => simp [sum_map_const]
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih, ← sum_map_add]


private theorem sum_range_if_le (Q m : Nat) (f : Nat → Int) :
    ((List.range m).map (fun j => if j ≤ Q then f j else 0)).sum =
      ((List.range (min m (Q + 1))).map f).sum := by
  induction m generalizing Q with
  | zero => simp
  | succ m ih =>
      rw [show m + 1 = Nat.succ m by omega, List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_singleton, List.sum_singleton]
      by_cases hQm : Q < m
      · have hmin : min (m + 1) (Q + 1) = min m (Q + 1) := by omega
        rw [hmin, ih]
        simp [show ¬m ≤ Q by omega]
      · have hQge : m ≤ Q := by omega
        have hmin : min (m + 1) (Q + 1) = m + 1 := by omega
        rw [hmin, ih]
        have hmin2 : min m (Q + 1) = m := by omega
        rw [hmin2]
        rw [show m + 1 = Nat.succ m by omega, List.range_succ, List.map_append, List.sum_append]
        simp [hQge]

/-! ## Closed form of a product of two aligned arithmetic progressions -/





private theorem aligned_linear (n s d m : Nat) (hn : n ≠ 0) (hm : m ≠ 0) (hd : 0 < d)
    (ab as bb bs : Int) :
    aligned ⟨0, 1, n, ab, as⟩ ⟨s, d, m, bb, bs⟩ =
      let high := min ((n - 1 : Nat) : Int) ((s : Int) + ((m - 1 : Nat) : Int) * (d : Int))
      let cnt := if (s : Int) ≤ high then ((high - (s : Int)) / (d : Int)).toNat + 1 else 0
      ((List.range cnt).map (fun k =>
        (ab + as * ((s + k * d : Nat) : Int)) * (bb + bs * (k : Int)))).sum := by
  unfold aligned
  rw [intersection_linear n s d m ab as bb bs hn hm hd]
  dsimp only
  simp [firstAt, slopeAt, Nat.div_self hd]
  rw [← sum_prod]
  apply congrArg List.sum
  apply List.map_congr_left
  intro k hk
  grind

/-! ## Left-hand side as a single sum over the right lane -/

private theorem lhs_sum (n s d m : Nat) (ab as bb bs : Int) :
    ((List.range n).map (fun (i : Nat) => ((List.range m).map (fun (j : Nat) =>
      if i = s + j * d then (ab + as * (i : Int)) * (bb + bs * (j : Int)) else 0)).sum)).sum =
    ((List.range m).map (fun (j : Nat) => if s + j * d < n then
      (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0)).sum := by
  rw [sum_map_sum_comm]
  apply congrArg List.sum
  apply List.map_congr_left
  intro j hj
  have hfun : (fun (a : Nat) => if a = s + j * d then
        (ab + as * (a : Int)) * (bb + bs * (j : Int)) else 0) =
      (fun (a : Nat) => if a = s + j * d then
        (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0) := by
    funext a
    by_cases h : a = s + j * d
    · subst a
      simp
    · simp [h]
  rw [hfun, sum_range_single]

/-! ## Counting the matching ordinals -/


private theorem sum_aligned_eq (n s d m : Nat) (hn : n ≠ 0) (hm : m ≠ 0) (hd : 0 < d)
    (ab as bb bs : Int) :
    ((List.range m).map (fun (j : Nat) => if s + j * d < n then
      (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0)).sum =
    let high := min ((n - 1 : Nat) : Int) ((s : Int) + ((m - 1 : Nat) : Int) * (d : Int))
    let cnt := if (s : Int) ≤ high then ((high - (s : Int)) / (d : Int)).toNat + 1 else 0
    ((List.range cnt).map (fun k =>
      (ab + as * ((s + k * d : Nat) : Int)) * (bb + bs * (k : Int)))).sum := by
  have hn0 : 0 < n := Nat.pos_of_ne_zero hn
  have hm0 : 0 < m := Nat.pos_of_ne_zero hm
  have hdI : (0 : Int) < (d : Int) := by exact_mod_cast hd
  let high := min ((n - 1 : Nat) : Int) ((s : Int) + ((m - 1 : Nat) : Int) * (d : Int))
  let q := (high - (s : Int)) / (d : Int)
  change ((List.range m).map (fun (j : Nat) => if s + j * d < n then
      (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0)).sum =
    ((List.range (if (s : Int) ≤ high then q.toNat + 1 else 0)).map (fun k =>
      (ab + as * ((s + k * d : Nat) : Int)) * (bb + bs * (k : Int)))).sum
  by_cases hs : s < n
  ·
    have hhigh_s : high - (s : Int) = ((min (n - 1 - s) ((m - 1) * d) : Nat) : Int) := by
      dsimp [high]
      have hnsub : (n - 1 : Nat) = s + (n - 1 - s) := by omega
      rw [hnsub]
      push_cast
      omega
    have hqnon : 0 ≤ q := by
      dsimp [q]
      apply Int.ediv_nonneg
      · rw [hhigh_s]
        exact_mod_cast (Nat.zero_le (min (n - 1 - s) ((m - 1) * d)))
      · exact Int.le_of_lt hdI
    have hqcast : (q.toNat : Int) = q := Int.toNat_of_nonneg hqnon
    have hjiff : ∀ j, j < m → (s + j * d < n ↔ (j : Int) ≤ q) := by
      intro j hj
      constructor
      · intro hlt
        have hjn : j * d ≤ n - 1 - s := by omega
        have hjm : j * d ≤ (m - 1) * d := Nat.mul_le_mul_right d (by omega)
        have hminle : j * d ≤ min (n - 1 - s) ((m - 1) * d) := by omega
        have hminleI : ((j * d : Nat) : Int) ≤ ((min (n - 1 - s) ((m - 1) * d) : Nat) : Int) := by
          exact_mod_cast hminle
        rw [← hhigh_s] at hminleI
        have hmul : (j : Int) * (d : Int) ≤ high - (s : Int) := by
          push_cast at hminleI
          exact hminleI
        dsimp [q]
        exact (Int.le_ediv_iff_mul_le hdI).mpr hmul
      · intro hle
        have hmul : (j : Int) * (d : Int) ≤ high - (s : Int) := by
          dsimp [q] at hle
          exact (Int.le_ediv_iff_mul_le hdI).mp hle
        have hmul' : j * d ≤ min (n - 1 - s) ((m - 1) * d) := by
          rw [hhigh_s] at hmul
          push_cast at hmul
          exact_mod_cast hmul
        have hjn : j * d ≤ n - 1 - s := by omega
        omega
    have hqle : q.toNat + 1 ≤ m := by
      have hminle : min (n - 1 - s) ((m - 1) * d) ≤ (m - 1) * d := Nat.min_le_right _ _
      have hleInt : ((min (n - 1 - s) ((m - 1) * d) : Nat) : Int) ≤ ((m - 1 : Nat) : Int) * (d : Int) := by
        exact_mod_cast hminle
      rw [← hhigh_s] at hleInt
      have hedive : q ≤ ((m - 1 : Nat) : Int) := by
        dsimp [q]
        rw [Int.ediv_le_iff_le_mul hdI]
        omega
      rw [← hqcast] at hedive
      omega
    have hshigh : (s : Int) ≤ high := by
      dsimp [high]
      have hsle : s ≤ n - 1 := by omega
      have hmle : 0 ≤ ((m - 1 : Nat) : Int) * (d : Int) := by omega
      omega
    have hcnt : (if (s : Int) ≤ high then ((high - (s : Int)) / (d : Int)).toNat + 1 else 0) = q.toNat + 1 := by
      simp [hshigh, q]
    -- rewrite the left sum using the congruence test
    have hleft : ((List.range m).map (fun (j : Nat) => if s + j * d < n then
        (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0)).sum =
      ((List.range m).map (fun (j : Nat) => if j ≤ q.toNat then
        (ab + as * ((s + j * d : Nat) : Int)) * (bb + bs * (j : Int)) else 0)).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro j hjmem
      have hj : j < m := List.mem_range.mp hjmem
      have hiff := hjiff j hj
      by_cases hcond : s + j * d < n
      · have hjle : (j : Int) ≤ q := hiff.mp hcond
        have hjle' : j ≤ q.toNat := by omega
        simp [hcond, hjle']
      · have hjle : ¬ (j : Int) ≤ q := by
          intro hle
          exact hcond (hiff.mpr hle)
        have hjle' : ¬ j ≤ q.toNat := by omega
        simp [hcond, hjle']
    rw [hleft, sum_range_if_le]
    have hmincnt : min m (q.toNat + 1) = q.toNat + 1 := by omega
    rw [hmincnt, hcnt]
  · have hge : n ≤ s := by omega
    have hnot : ¬ (s : Int) ≤ min ((n - 1 : Nat) : Int) ((s : Int) + ((m - 1 : Nat) : Int) * (d : Int)) := by
      have hnle : ((n - 1 : Nat) : Int) ≤ (s : Int) := by omega
      have hle2 : (s : Int) ≤ (s : Int) + ((m - 1 : Nat) : Int) * (d : Int) := by
        have : 0 ≤ ((m - 1 : Nat) : Int) * (d : Int) :=
          Int.mul_nonneg (by exact_mod_cast (Nat.zero_le (m - 1))) (Int.le_of_lt hdI)
        omega
      omega
    rw [ite_eq_right hnot]
    simp only [List.range_zero, List.map_nil, List.sum_nil]
    apply sum_map_eq_zero
    intro j hj
    have hj' := List.mem_range.mp hj
    have : ¬ s + j * d < n := by omega
    simp [this]

/-! ## Main theorem -/

theorem sound_LinearOrdinal_AlignedProduct : LinearOrdinal.AlignedProduct.Goal := by
  rintro ⟨n, split, parameter, ab, as, bias, dict⟩ ⟨s, d, m, bb, bs⟩ hd
  simp only at hd
  rw [rows_linear]
  rw [List.map_map]
  rw [Function.comp_def]
  simp only [beq_iff_eq]
  simp [LinearOrdinal.layout, lane]
  by_cases hn : n = 0
  · subst n
    simp [aligned, intersection, positions, tri, squares,
      TinylambOpt.ResearchGoals.PairAggregates.choose2]
  by_cases hm : m = 0
  · subst m
    simp [aligned, intersection, positions, tri, squares,
      TinylambOpt.ResearchGoals.PairAggregates.choose2, sum_map_eq_zero]
  rw [lhs_sum n s d m ab as bb bs]
  rw [aligned_linear n s d m hn hm hd ab as bb bs]
  exact sum_aligned_eq n s d m hn hm hd ab as bb bs

end TinylambOpt.ResearchProofs.Atlas.Goal_LinearOrdinal_AlignedProduct
