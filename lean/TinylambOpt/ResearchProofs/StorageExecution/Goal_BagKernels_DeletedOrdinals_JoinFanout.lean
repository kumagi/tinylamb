import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d0498f9df1

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.JoinFanout` — Evaluate band join count from the two weighted
  supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d0498f9df1.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup decide_le_toNat pairs_length_eq_sum sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_indicator_eq_filter_length sum_ite_bool_eq_filter_length sum_map_add sum_map_eq_count_head sum_map_filter_eq sum_map_zero)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

/-! ## Generic list lemmas -/














/-! ## DeletedOrdinals bag facts -/

private theorem countP_as_sum (l : List Nat) (p : Nat → Bool) :
    l.countP p = (l.map (fun i => (p i).toNat)).sum := by
  induction l with
  | nil => simp
  | cons i is ih => rw [List.countP_cons, List.map_cons, List.sum_cons, ih]; by_cases h : p i <;> simp [h, Nat.add_comm]

private theorem sum_split_nodup (l : List Nat) (hl : l.Nodup) (a : Nat) (p q : Nat → Nat)
    (h : ∀ i, i ∈ l → p i = q i + (if i == a then 1 else 0)) :
    (l.map p).sum = (l.map q).sum + (if a ∈ l then 1 else 0) := by
  induction l with
  | nil => simp
  | cons b bs ih =>
      have hparts := List.nodup_cons.mp hl
      have hbs : bs.Nodup := hparts.2
      have hbne : b ∉ bs := hparts.1
      rw [List.map_cons, List.map_cons, List.sum_cons, List.sum_cons,
        ih hbs (by intro i hi; exact h i (by simp [hi]))]
      simp only [List.mem_cons]
      by_cases hba : b = a
      · subst b
        have hnot : a ∉ bs := hbne
        have hself : (a == a) = true := beq_iff_eq.mpr rfl
        have hpb := h a (by simp)
        simp [hself, hnot] at hpb ⊢
        omega
      · have hba' : (b == a) = false := Bool.eq_false_of_ne_true (by
          intro h'
          exact hba (beq_iff_eq.mp h'))
        have hab : a ≠ b := by intro h'; exact hba h'.symm
        have hpb := h b (by simp)
        simp [hba', hab] at hpb ⊢
        omega

private theorem deleted_pred_step_eq (x : Nat) (xs : List Nat) (k n i : Nat) (hx : (x == k) = true) :
    (decide (n ≤ i) && (x :: xs)[i - n]? == some k).toNat =
      (decide (n + 1 ≤ i) && xs[i - (n + 1)]? == some k).toNat + (if i == n then 1 else 0) := by
  by_cases hin : i < n
  · have hnle : ¬ n ≤ i := Nat.not_le.mpr hin
    have hnle1 : ¬ n + 1 ≤ i := by omega
    have hine : (i == n) = false := Bool.eq_false_of_ne_true (by
      intro h
      have h' : i = n := beq_iff_eq.mp h
      omega)
    simp [hnle, hnle1, hine]
  · have hni : n ≤ i := Nat.le_of_not_gt hin
    by_cases heq : i = n
    · subst i
      have hnle1 : ¬ n + 1 ≤ n := by omega
      have hself : (n == n) = true := beq_iff_eq.mpr rfl
      simp [hnle1, hself, hx]
    · have hlt : n < i := by omega
      let j := i - (n + 1)
      have hdecomp : i = n + 1 + j := by omega
      have hsub1 : n + 1 + j - n = j + 1 := by omega
      have hsub2 : n + 1 + j - (n + 1) = j := by omega
      have hine : (n + 1 + j == n) = false := by
        apply Bool.eq_false_of_ne_true
        intro h
        have := beq_iff_eq.mp h
        omega
      rw [hdecomp, hsub1, hsub2]
      simp only [List.getElem?_cons_succ]
      have hnle1 : n + 1 ≤ n + 1 + j := by omega
      have hnle0 : n ≤ n + 1 + j := by omega
      simp [hnle1, hnle0, hine]

private theorem deleted_count_step (x : Nat) (xs ds : List Nat) (k n : Nat) :
    ds.eraseDups.countP (fun i => decide (n ≤ i) && (x :: xs)[i - n]? == some k) =
      ds.eraseDups.countP (fun i => decide (n + 1 ≤ i) && xs[i - (n + 1)]? == some k) +
        (if ds.contains n && x == k then 1 else 0) := by
  rw [countP_as_sum, countP_as_sum]
  let p : Nat → Nat := fun i => (decide (n ≤ i) && (x :: xs)[i - n]? == some k).toNat
  let q : Nat → Nat := fun i => (decide (n + 1 ≤ i) && xs[i - (n + 1)]? == some k).toNat
  change (ds.eraseDups.map p).sum = (ds.eraseDups.map q).sum +
    (if (ds.contains n && x == k) = true then 1 else 0)
  by_cases hx : (x == k) = true
  · have hpq : ∀ i, i ∈ ds.eraseDups → p i = q i + (if i == n then 1 else 0) := by
      intro i hi
      dsimp [p, q]
      exact deleted_pred_step_eq x xs k n i hx
    rw [sum_split_nodup ds.eraseDups (eraseDups_nodup ds) n p q hpq]
    by_cases hn : n ∈ ds
    · have hn' : n ∈ ds.eraseDups := List.mem_eraseDups.mpr hn
      have hc : ds.contains n = true := by
        change List.elem n ds = true
        rw [List.elem_eq_mem]
        simp [hn]
      simp [hn', hn, hc, hx]
    · have hn' : n ∉ ds.eraseDups := by intro h; exact hn (List.mem_eraseDups.mp h)
      have hc : ds.contains n = false := by
        change List.elem n ds = false
        rw [List.elem_eq_mem]
        simp [hn]
      simp [hn', hn, hc]
  · have hxf : (x == k) = false := Bool.eq_false_of_ne_true hx
    have hpq : ∀ i, i ∈ ds.eraseDups → p i = q i := by
      intro i hi
      -- same pointwise equality, with no head contribution
      by_cases hin : i < n
      · have hnle : ¬ n ≤ i := Nat.not_le.mpr hin
        have hnle1 : ¬ n + 1 ≤ i := by omega
        dsimp [p, q]
        simp [hnle, hnle1]
      · have hni : n ≤ i := Nat.le_of_not_gt hin
        by_cases heq : i = n
        · subst i
          have hnle1 : ¬ n + 1 ≤ n := by omega
          dsimp [p, q]
          simp [hnle1, hxf]
        · have hlt : n < i := by omega
          let j := i - (n + 1)
          have hi_sub : i - n = j + 1 := by omega
          have hi_sub2 : i - (n + 1) = j := rfl
          dsimp [p, q]
          rw [hi_sub, hi_sub2]
          simp only [List.getElem?_cons_succ]
          have hnle1 : n + 1 ≤ i := by omega
          have hnle0 : n ≤ i := by omega
          simp [hnle1, hnle0]
    have hsum : (ds.eraseDups.map p).sum = (ds.eraseDups.map q).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro i hi
      exact hpq i hi
    rw [hsum]
    simp [hxf]

private theorem expand_count_add_deleted_count (xs ds : List Nat) (k n : Nat) :
    (((xs.zipIdx n).filter (fun e => !ds.contains e.2)).map Prod.fst).count k +
      ds.eraseDups.countP (fun i => decide (n ≤ i) && xs[i - n]? == some k) = xs.count k := by
  induction xs generalizing n ds k with
  | nil => simp
  | cons x xs ih =>
      rw [List.zipIdx_cons]
      by_cases hdn : n ∈ ds
      · have hp : (!(ds.contains n)) = false := by
          change (!(List.elem n ds)) = false
          rw [List.elem_eq_mem]
          simp [hdn]
        rw [List.filter_cons]
        rw [hp]
        simp
        rw [deleted_count_step x xs ds k n]
        rw [List.count_cons]
        have htail := ih (n := n + 1) (ds := ds) (k := k)
        have hc : ds.contains n = true := by
          change List.elem n ds = true
          rw [List.elem_eq_mem]
          simp [hdn]
        rw [hc]
        simp
        by_cases hx : (x == k) = true
        · simp [hx] at htail ⊢
          omega
        · have hxf : (x == k) = false := Bool.eq_false_of_ne_true hx
          simp [hxf] at htail ⊢
          omega
      · have hp : (!(ds.contains n)) = true := by
          change (!(List.elem n ds)) = true
          rw [List.elem_eq_mem]
          simp [hdn]
        rw [List.filter_cons]
        rw [hp]
        simp only [ite_true, List.map_cons]
        rw [deleted_count_step x xs ds k n]
        rw [List.count_cons]
        have htail := ih (n := n + 1) (ds := ds) (k := k)
        have hc : ds.contains n = false := by
          change List.elem n ds = false
          rw [List.elem_eq_mem]
          simp [hdn]
        rw [hc]
        simp
        rw [List.count_cons]
        by_cases hx : (x == k) = true
        · have hx' : x = k := beq_iff_eq.mp hx
          simp [hx'] at htail ⊢
          omega
        · have hxf : (x == k) = false := Bool.eq_false_of_ne_true hx
          have hxf' : x ≠ k := by
            intro h
            have hb : (x == k) = true := beq_iff_eq.mpr h
            simp [hb] at hxf
          simp [hxf'] at htail ⊢
          omega

private theorem mass_eq_count (xs ds : List Nat) (k : Nat) :
    bag.mass (xs, ds) k = (bag.expand (xs, ds)).count k := by
  change xs.count k - ds.eraseDups.countP (fun i => xs[i]? == some k) =
    (((xs.zipIdx).filter (fun e => !ds.contains e.2)).map Prod.fst).count k
  have H := expand_count_add_deleted_count xs ds k 0
  change (((xs.zipIdx).filter (fun e => !ds.contains e.2)).map Prod.fst).count k +
      ds.eraseDups.countP (fun i => xs[i]? == some k) = xs.count k at H
  omega


private theorem mass_zero_of_not_mem_expand (xs ds : List Nat) (k : Nat)
    (h : k ∉ bag.expand (xs, ds)) : bag.mass (xs, ds) k = 0 := by
  rw [mass_eq_count]
  exact List.count_eq_zero.mpr h

private theorem weighted_eq_expand_sum (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨xs, ds⟩
  let m : Nat → Nat := fun k => bag.mass (xs, ds) k
  change ((bag.keys (xs, ds)).eraseDups.map fun k => m k * f k).sum =
    ((bag.expand (xs, ds)).map f).sum
  have hL : ((bag.keys (xs, ds)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (xs, ds)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro x hx hxnot
      have hxnot' : x ∉ bag.expand (xs, ds) := by
        intro hxE
        apply hxnot
        rw [List.mem_eraseDups]
        exact hxE
      simp [m, mass_zero_of_not_mem_expand xs ds x hxnot']
    · intro x hx hxnot
      exfalso
      apply hxnot
      rw [List.mem_eraseDups]
      rw [List.mem_eraseDups] at hx
      exact mem_keys_of_mem_expand xs ds x hx
  have hR : ((bag.expand (xs, ds)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (xs, ds)).map f).sum := by
    rw [← dedup_weight_sum f (bag.expand (xs, ds))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [← mass_eq_count]
  exact hL.trans hR

/-! ## Goal -/

theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c slack
  calc
    weighted bag a (fun x => weighted bag c
        (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))
        = ((bag.expand a).map (fun x => weighted bag c
            (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))).sum := by
              rw [weighted_eq_expand_sum]
    _ = ((bag.expand a).map (fun x =>
          ((bag.expand c).filter (fun y => x ≤ y && y ≤ x + slack)).length)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro x hx
            rw [weighted_eq_expand_sum]
            exact sum_indicator_eq_filter_length (bag.expand c) x slack
    _ = (pairs (bag.expand a) (bag.expand c) (fun x y => x ≤ y && y ≤ x + slack)).length := by
            rw [pairs_length_eq_sum]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_JoinFanout
