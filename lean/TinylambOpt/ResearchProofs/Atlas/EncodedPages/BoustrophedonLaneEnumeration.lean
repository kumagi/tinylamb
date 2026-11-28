import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_37c39b43ac

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

The modeled inputs and results come from `TinylambOpt.ResearchGoals.Atlas.EncodedPages`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.BoustrophedonLaneEnumeration
open TinylambOpt.ResearchProofs.SharedPairs.Sig_37c39b43ac.V1 (range_pairwise_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (allPoints filterMap_some_eq_map lanePoints)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771.V1 (bezout_spec contains_bounds contains_bounds_of_common contains_div_of_common contains_npos contains_of_bounds_mod crt_period crt_root_mod dvd_lcm_of_both intersection_contains intersection_eq_of_pos intersection_n_eq_filter_length intersection_progvals_eq intersection_step_pos lastVal_count list_sorted_eq_of_mem mem_progVals nat_dvd_int progVals_pairwise)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon















open TinylambOpt.ResearchGoals.Atlas.EncodedPages







open TinylambOpt.ResearchGoals.Atlas.EncodedPages

private theorem list_sorted_eq_of_mem_nat {xs ys : List Nat}
    (hxs : xs.Pairwise (· < ·)) (hys : ys.Pairwise (· < ·))
    (hmem : ∀ v, v ∈ xs ↔ v ∈ ys) : xs = ys := by
  induction xs generalizing ys with
  | nil =>
      cases ys with
      | nil => rfl
      | cons y ys =>
          have hy : y ∈ ([] : List Nat) := (hmem y).2 (by simp)
          simp at hy
  | cons x xs ih =>
      cases ys with
      | nil =>
          have hx : x ∈ ([] : List Nat) := (hmem x).1 (by simp)
          simp at hx
      | cons y ys =>
          have hylex : y ≤ x := by
            have hxiny : x ∈ y :: ys := (hmem x).1 (by simp)
            rcases List.mem_cons.mp hxiny with hxy | hxTail
            · omega
            · have hlt := List.rel_of_pairwise_cons hys hxTail
              omega
          have hxley : x ≤ y := by
            have hyinxs : y ∈ x :: xs := (hmem y).2 (by simp)
            rcases List.mem_cons.mp hyinxs with hyx | hyTail
            · omega
            · have hlt := List.rel_of_pairwise_cons hxs hyTail
              omega
          have hxy : x = y := by omega
          subst y
          have hxs' : xs.Pairwise (· < ·) := (List.pairwise_cons.mp hxs).2
          have hys' : ys.Pairwise (· < ·) := (List.pairwise_cons.mp hys).2
          have hmem' : ∀ v, v ∈ xs ↔ v ∈ ys := by
            intro v
            constructor
            · intro hv
              have h : v ∈ x :: xs := by simp [hv]
              have h' := (hmem v).1 h
              rcases List.mem_cons.mp h' with hveq | hvys
              · subst v
                have hxx : x ∈ xs := by simpa using hv
                have hlt := List.rel_of_pairwise_cons hxs hxx
                omega
              · exact hvys
            · intro hv
              have h : v ∈ x :: ys := by simp [hv]
              have h' := (hmem v).2 h
              rcases List.mem_cons.mp h' with hveq | hvxs
              · subst v
                have hxx : x ∈ ys := by simpa using hv
                have hlt := List.rel_of_pairwise_cons hys hxx
                omega
              · exact hvxs
          rw [ih hxs' hys' hmem']


private theorem arith_positions_pairwise (m r d : Nat) (hd : 0 < d) :
    ((List.range m).map (fun j => r + j * d)).Pairwise (· < ·) := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.map_append, List.pairwise_append]
      refine ⟨ih, by simp, ?_⟩
      intro a ha b hb
      rcases List.mem_map.mp ha with ⟨k, hk, rfl⟩
      have hklt : k < m := List.mem_range.mp hk
      simp at hb
      subst b
      have hdiff : 0 < m - k := by omega
      have hmul : 0 < (m - k) * d := Nat.mul_pos hdiff hd
      have hm : m = k + (m - k) := by omega
      rw [hm, Nat.add_mul]
      omega

private theorem lane_count_formula (n r d : Nat) (hd : 0 < d) (hr : r < d) :
    (lane n r d 0 0).n = if r < n then (n - 1 - r) / d + 1 else 0 := by
  dsimp [lane]
  by_cases hrn : r < n
  · rw [if_pos hrn]
    have hle : r ≤ n - 1 := by omega
    have h1 : n - r + d - 1 = n - 1 - r + d := by omega
    rw [h1]
    rw [show n - 1 - r + d = n - 1 - r + d * 1 by simp]
    rw [Nat.add_mul_div_left (n - 1 - r) 1 hd]
  · rw [if_neg hrn]
    have hsub : n - r = 0 := by omega
    rw [hsub]
    simp
    omega

private theorem range_arith_eq_filter_mod (n r d : Nat) (hd : 0 < d) (hr : r < d) :
    (List.range ((lane n r d 0 0).n)).map (fun j : Nat => r + j * d) =
      (List.range n).filter (fun i : Nat => i % d == r) := by
  apply list_sorted_eq_of_mem_nat
  · exact arith_positions_pairwise _ r d hd
  · exact (range_pairwise_lt n).filter _
  · intro p
    constructor
    · intro hp
      rcases List.mem_map.mp hp with ⟨j, hj, rfl⟩
      have hjlt : j < (lane n r d 0 0).n := List.mem_range.mp hj
      rw [lane_count_formula n r d hd hr] at hjlt
      by_cases hrn : r < n
      · rw [if_pos hrn] at hjlt
        simp only [List.mem_filter, List.mem_range]
        have hle : j ≤ (n - 1 - r) / d := by omega
        have hmul := Nat.mul_le_mul_right d hle
        have hdivle : ((n - 1 - r) / d) * d ≤ n - 1 - r := Nat.div_mul_le_self _ _
        have hbound : r + j * d < n := by omega
        refine ⟨hbound, ?_⟩
        rw [Nat.add_mod]
        simp [Nat.mod_eq_of_lt hr]
      · rw [if_neg hrn] at hjlt
        omega
    · intro hp
      simp only [List.mem_filter, List.mem_range] at hp
      rcases hp with ⟨hpn, hmod⟩
      have hmod' : p % d = r := by simpa using hmod
      rw [lane_count_formula n r d hd hr]
      by_cases hrn : r < n
      · rw [if_pos hrn]
        have hdec := Nat.mod_add_div p d
        rw [hmod'] at hdec
        have hpr : p = r + d * (p / d) := hdec.symm
        refine List.mem_map.mpr ⟨p / d, ?_, ?_⟩
        · have hmul_le : (p / d) * d ≤ n - 1 - r := by
            rw [Nat.mul_comm (p / d) d]
            omega
          have hle : p / d ≤ (n - 1 - r) / d := (Nat.le_div_iff_mul_le hd).2 hmul_le
          exact List.mem_range.mpr (by omega)
        · rw [Nat.mul_comm (p / d) d]
          omega
      · have hmod'' : p % d = r := by simpa using hmod
        have hmodle : p % d ≤ p := Nat.mod_le p d
        omega


private theorem count_range_nat (n p : Nat) :
    List.count p (List.range n) = if p < n then 1 else 0 := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.count_append, ih, List.count_singleton]
      by_cases hp : p = n
      · subst p; simp
      · have hnp' : n ≠ p := by omega
        have hnep : (n == p) = false := by simpa [hnp']
        rw [hnep]
        by_cases hlt : p < n
        · have hlt1 : p < n + 1 := by omega
          simp [hlt, hlt1]
        · have hlt1 : ¬ p < n + 1 := by omega
          simp [hlt, hlt1]

private theorem sum_indicator_range (m p : Nat) :
    ((List.range m).map (fun r : Nat => if p == r then 1 else 0)).sum =
      if p < m then 1 else 0 := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      by_cases hpm : p < m
      · have hpm1 : p < m + 1 := by omega
        have hpnm : p ≠ m := by omega
        have hpne : (p == m) = false := by simpa [hpnm]
        simp [hpm, hpm1, hpne]
        omega
      · by_cases hpeq : p = m
        · subst p
          simp
        · have hpne : (p == m) = false := by simpa [hpeq]
          have hpm1 : ¬ p < m + 1 := by omega
          simp [hpm, hpm1, hpne]
          exact hpeq

private theorem count_filter_of_mem {α : Type} [BEq α] [LawfulBEq α]
    (l : List α) (p : α) (f : α → Bool) (hf : f p = true) :
    List.count p (l.filter f) = List.count p l := by
  induction l with
  | nil => rfl
  | cons x xs ih =>
      by_cases hx : f x = true
      · rw [List.filter_cons_of_pos hx]
        by_cases hxp : (x == p) = true
        · simp [List.count_cons, ih, hxp]
        · have hxpf : (x == p) = false := by simpa [hxp]
          simp [List.count_cons, ih, hxpf]
      · rw [List.filter_cons_of_neg hx]
        have hxp' : (x == p) = false := by
          by_cases h : (x == p) = true
          · have heq : x = p := by simpa using h
            subst x
            exact False.elim (hx hf)
          · exact Bool.eq_false_of_ne_true h
        simp [List.count_cons, ih, hxp']

private theorem range_perm_by_mod (n d : Nat) (hd : 0 < d) :
    (List.range n).Perm
      ((List.range (min d n)).flatMap
        (fun r : Nat => (List.range n).filter (fun i : Nat => i % d == r))) := by
  apply List.perm_iff_count.mpr
  intro p
  rw [List.count_flatMap]
  change (List.range n).count p =
    ((List.range (min d n)).map
      (fun r : Nat => List.count p ((List.range n).filter (fun i : Nat => i % d == r)))).sum
  rw [count_range_nat]
  by_cases hpn : p < n
  · rw [if_pos hpn]
    have hmodlt : p % d < d := Nat.mod_lt _ hd
    have hmodn : p % d < n := by
      have hle : p % d ≤ p := Nat.mod_le p d
      omega
    have hrmin : p % d < min d n := by omega
    have hfilter : ∀ r : Nat,
        List.count p ((List.range n).filter (fun i : Nat => i % d == r)) =
          if (p % d) == r then 1 else 0 := by
      intro r
      by_cases hr : (p % d) == r
      · have hrmod : p % d = r := by simpa using hr
        have hpr : (fun i : Nat => i % d == r) p = true := by simp [hrmod]
        rw [count_filter_of_mem _ p _ hpr]
        rw [count_range_nat, if_pos hpn, hr]
        simp
      · have hnot : ¬ p ∈ (List.range n).filter (fun i : Nat => i % d == r) := by
          simp only [List.mem_filter, List.mem_range]
          intro hh
          apply hr
          simpa using hh.2.symm
        rw [List.count_eq_zero.mpr hnot]
        simp [hr]
    simp only [hfilter]
    have hsum := sum_indicator_range (min d n) (p % d)
    rw [hsum, if_pos hrmin]
  · rw [if_neg hpn]
    have hnot : ∀ r : Nat,
        List.count p ((List.range n).filter (fun i : Nat => i % d == r)) = 0 := by
      intro r
      apply List.count_eq_zero.mpr
      simp only [List.mem_filter, List.mem_range]
      intro hh
      exact hpn hh.1
    have hmap : ((List.range (min d n)).map
        (fun r : Nat => List.count p ((List.range n).filter (fun i : Nat => i % d == r)))).sum =
        ((List.range (min d n)).map (fun _ : Nat => 0)).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro r hr
      exact hnot r
    rw [hmap]
    symm
    induction (List.range (min d n)) with
    | nil => simp
    | cons x xs ih => simp [ih]



private theorem flatMap_congr {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      simp [List.flatMap_cons, h a (by simp), ih (fun b hb => h b (by simp [hb]))]


private theorem bous_lane_value (c : Config) (r j : Nat) (hr : r < 2 * width c) :
    c.base + c.step * (if r < width c then r else 3 * width c - 1 - r : Nat) +
        (j : Int) * (c.step * (2 * width c)) =
      c.base + c.step *
        (let i := r + j * (2 * width c)
         let k := i / width c
         let rr := i % width c
         (k * width c + (if k % 2 == 0 then rr else width c - 1 - rr) : Nat)) := by
  let w := width c
  have hw : 0 < w := by dsimp [w, width]; omega
  have hi_div_w : (r + j * (2 * w)) / w = 2 * j + r / w := by
    have h1 : r + j * (2 * w) = r + w * (2 * j) := by grind
    rw [h1, Nat.add_mul_div_left r (2 * j) hw]
    omega
  have hi_mod_w : (r + j * (2 * w)) % w = r % w := by
    have h1 : r + j * (2 * w) = r + w * (2 * j) := by grind
    rw [h1, Nat.add_mul_mod_self_left]
  by_cases hrw : r < w
  · have hrw0 : r / w = 0 := Nat.div_eq_of_lt hrw
    have hrwmod : r % w = r := Nat.mod_eq_of_lt hrw
    simp [hi_div_w, hi_mod_w, hrw0, hrwmod, hrw, w]
    grind
  · have hrwge : w ≤ r := by omega
    have hrwlt : r < 2 * w := by simpa [w] using hr
    have hrwdiv : r / w = 1 := by
      apply Nat.div_eq_of_lt_le <;> omega
    have hrwmod : r % w = r - w := by
      have hdec := Nat.mod_add_div r w
      rw [hrwdiv] at hdec
      simp at hdec
      omega
    simp [hi_div_w, hi_mod_w, hrwdiv, hrwmod, hrw, w]
    grind

private theorem bous_rows_eq (c : Config) :
    (rows layout c).Perm (allPoints (layout.lanes c)) := by
  unfold rows
  simp only [layout, Option.map_some]
  rw [filterMap_some_eq_map]
  have hperm := range_perm_by_mod c.n (2 * width c) (by dsimp [width]; omega)
  let G : Nat → Nat × Int := fun i =>
      (i, c.base + c.step *
        (let k := i / width c
         let r := i % width c
         (k * width c + (if k % 2 == 0 then r else width c - 1 - r) : Nat)))
  have hperm' := hperm.map G
  have heq : allPoints (layout.lanes c) =
      List.map G (List.flatMap
        (fun r : Nat => (List.range c.n).filter (fun i : Nat => i % (2 * width c) == r))
        (List.range (min (2 * width c) c.n))) := by
    rw [List.map_flatMap]
    unfold allPoints
    simp only [layout, striped]
    rw [List.flatMap_map]
    apply flatMap_congr
    intro r hrmem
    have hr : r < 2 * width c := by
      have := List.mem_range.mp hrmem
      omega
    have hpos := range_arith_eq_filter_mod c.n r (2 * width c) (by dsimp [width]; omega) hr
    rw [← hpos]
    simp only [List.map_map]
    apply List.map_congr_left
    intro j hj
    dsimp [lanePoints]
    congr 1
    have hbase : c.base + c.step * (if r < width c then r else 2 * width c - 1 - (r - width c)) =
        c.base + c.step * (if r < width c then r else 3 * width c - 1 - r) := by
      by_cases hrw : r < width c
      · simp [hrw]
      · have heq : 2 * width c - 1 - (r - width c) = 3 * width c - 1 - r := by omega
        simp [hrw, heq]
    rw [hbase]
    dsimp [lane]
    simpa using (bous_lane_value c r j hr)
  change (List.map G (List.range c.n)).Perm (allPoints (layout.lanes c))
  rw [heq]
  exact hperm'

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.BoustrophedonLaneEnumeration
