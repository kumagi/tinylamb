import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4bcb736eaf
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4fd675e18f

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.AntiRevenue` — Compute revenue of all left rows whose key is
  absent on the right.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_AntiRevenue
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4fd675e18f.V1 (countP_eq_sum_toNat)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b.V1 (dedup_weight_sum sum_map_eq_count_head)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4bcb736eaf.V1 (sum_map_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

private theorem count_zipIdx_index (d : List Nat) (s k i : Nat) :
    (((d.zipIdx s).filter (fun e => e.1 == k)).map (fun e => (decide (e.2 == i)).toNat)).sum =
      if s ≤ i then (decide (d[i - s]? == some k)).toNat else 0 := by
  induction d generalizing s i with
  | nil =>
      simp
  | cons x xs ih =>
      rw [List.zipIdx_cons, List.filter_cons]
      by_cases hxk : x == k
      · rw [if_pos hxk]
        simp only [List.map_cons, List.sum_cons]
        simp only [beq_iff_eq]
        by_cases hs : s ≤ i
        · by_cases his : i = s
          · subst i
            have ht :
                (List.map (fun e => (decide (e.2 = s)).toNat)
                  (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum = 0 := by
              have ht' :
                  (List.map (fun e => (decide (e.2 = s)).toNat)
                    (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum =
                    if s + 1 ≤ s then (decide (xs[s - (s + 1)]? == some k)).toNat else 0 := by
                simpa [beq_iff_eq] using (ih (s + 1) s)
              rw [ht']
              simp [show ¬ s + 1 ≤ s by omega]
            rw [ht]
            have hxkeq : x = k := beq_iff_eq.mp hxk
            simp [hxkeq]
          · have hsi : s + 1 ≤ i := by omega
            have hsne : s ≠ i := by omega
            have hIdx : i - s = (i - (s + 1)) + 1 := by omega
            rw [hIdx, List.getElem?_cons_succ]
            rw [show (List.map (fun e => (decide (e.2 = i)).toNat)
                  (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum =
                (if s + 1 ≤ i then (decide (xs[i - (s + 1)]? == some k)).toNat else 0) by
                  simpa [beq_iff_eq] using (ih (s + 1) i)]
            simp [hs, hsi, hsne]
        · have hsi : ¬ s + 1 ≤ i := by omega
          have hsne : s ≠ i := by omega
          rw [show (List.map (fun e => (decide (e.2 = i)).toNat)
                (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum =
              (if s + 1 ≤ i then (decide (xs[i - (s + 1)]? == some k)).toNat else 0) by
                simpa [beq_iff_eq] using (ih (s + 1) i)]
          simp [hs, hsi, hsne]
      · rw [if_neg hxk]
        by_cases hs : s ≤ i
        · by_cases his : i = s
          · subst i
            have ht :
                (List.map (fun e => (decide (e.2 = s)).toNat)
                  (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum = 0 := by
              have ht' :
                  (List.map (fun e => (decide (e.2 = s)).toNat)
                    (List.filter (fun e => e.1 == k) (xs.zipIdx (s + 1)))).sum =
                    if s + 1 ≤ s then (decide (xs[s - (s + 1)]? == some k)).toNat else 0 := by
                simpa [beq_iff_eq] using (ih (s + 1) s)
              rw [ht']
              simp [show ¬ s + 1 ≤ s by omega]
            simp only [beq_iff_eq]
            rw [ht]
            have hxkne : x ≠ k := by intro h; apply hxk; simpa [h]
            simp [hxkne]
          · have hsi : s + 1 ≤ i := by omega
            have hIdx : i - s = (i - (s + 1)) + 1 := by omega
            rw [hIdx, List.getElem?_cons_succ]
            rw [ih (s + 1) i]
            simp [hs, hsi]
        · have hsi : ¬ s + 1 ≤ i := by omega
          rw [ih (s + 1) i]
          simp [hs, hsi]


private theorem count_eq_sum_decide_eq (ids : List Nat) (x : Nat) :
    ids.count x = (ids.map (fun i => (decide (x == i)).toNat)).sum := by
  induction ids with
  | nil => simp
  | cons i is ih =>
      rw [List.count_cons, List.map_cons, List.sum_cons, ih]
      by_cases h : i == x
      · have heq : i = x := beq_iff_eq.mp h
        have h' : x == i := beq_iff_eq.mpr heq.symm
        simp [h, h', Nat.add_comm]
      · have hne : i ≠ x := by
          intro he
          apply h
          simpa [he]
        have hne' : x ≠ i := by
          intro hh
          exact hne hh.symm
        have h' : (x == i) = false := by simpa [beq_iff_eq] using hne'
        simp [h, h']

private theorem sum_map_add {α : Type} (l : List α) (g h : α → Nat) :
    (l.map (fun x => g x + h x)).sum = (l.map g).sum + (l.map h).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp [ih, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]


private theorem sum_map_sum {α β : Type} (xs : List α) (ys : List β) (f : α → β → Nat) :
    (xs.map (fun a => (ys.map (fun b => f a b)).sum)).sum =
      (ys.map (fun b => (xs.map (fun a => f a b)).sum)).sum := by
  induction xs with
  | nil => simp [sum_map_zero]
  | cons a xs ih =>
      simp [sum_map_add, ih]

private theorem count_expand_eq_mass (d ids : List Nat) (k : Nat) :
    (bag.expand (d, ids)).count k = bag.mass (d, ids) k := by
  rw [show bag.expand (d, ids) = ids.filterMap (fun i => d[i]?) by rfl]
  rw [List.count_filterMap]
  rw [countP_eq_sum_toNat (fun i => d[i]? == some k) ids]
  unfold bag
  simp only
  rw [show ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum =
      ((d.zipIdx.filter (fun e => e.1 == k)).map
        (fun e => (ids.map (fun i => (decide (e.2 == i)).toNat)).sum)).sum by
    apply congrArg List.sum
    apply List.map_congr_left
    intro e he
    exact count_eq_sum_decide_eq ids e.2]
  rw [sum_map_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro i hi
  have hdec : (decide (d[i]? = some k)).toNat = (d[i]? == some k).toNat := by
    by_cases hh : d[i]? == some k
    · have hheq : d[i]? = some k := by simpa using hh
      simp [hh, hheq]
    · have hhne : d[i]? ≠ some k := by
        intro he
        apply hh
        simpa [he]
      simp [hh, hhne]
  simpa [hdec] using (count_zipIdx_index d 0 k i).symm

private theorem mem_keys_of_mem_expand (d ids : List Nat) {k : Nat}
    (hk : k ∈ bag.expand (d, ids)) : k ∈ bag.keys (d, ids) := by
  rw [show bag.expand (d, ids) = ids.filterMap (fun i => d[i]?) by rfl] at hk
  rw [List.mem_filterMap] at hk
  rcases hk with ⟨i, hi, hval⟩
  rw [show bag.keys (d, ids) = d by rfl]
  rcases List.getElem?_eq_some_iff.mp hval with ⟨hidx, heq⟩
  rw [← heq]
  exact List.getElem_mem hidx










private theorem mass_zero_of_not_mem_expand (d ids : List Nat) (k : Nat)
    (h : k ∉ bag.expand (d, ids)) : bag.mass (d, ids) k = 0 := by
  rw [← count_expand_eq_mass]
  exact List.count_eq_zero_of_not_mem h

private theorem mass_zero_of_not_mem_keys (d ids : List Nat) (k : Nat)
    (h : k ∉ bag.keys (d, ids)) : bag.mass (d, ids) k = 0 := by
  rw [← count_expand_eq_mass]
  apply List.count_eq_zero_of_not_mem
  intro hk
  exact h (mem_keys_of_mem_expand d ids hk)

private theorem mass_eq_zero_bool_iff_not_mem_expand (d ids : List Nat) (k : Nat) :
    (bag.mass (d, ids) k == 0) = true ↔ k ∉ bag.expand (d, ids) := by
  rw [← count_expand_eq_mass d ids k]
  constructor
  · intro h
    have hz : (bag.expand (d, ids)).count k = 0 := by simpa using h
    exact List.count_eq_zero.mp hz
  · intro h
    have hz : (bag.expand (d, ids)).count k = 0 := List.count_eq_zero.mpr h
    simp [hz]

private theorem contains_true_iff_mem (l : List Nat) (k : Nat) :
    l.contains k = true ↔ k ∈ l := by
  induction l with
  | nil => simp
  | cons x xs ih => simp

private theorem not_contains_true_iff_not_mem (l : List Nat) (k : Nat) :
    (!l.contains k) = true ↔ k ∉ l := by
  have hc := contains_true_iff_mem l k
  constructor
  · intro h hm
    have ht : l.contains k = true := hc.mpr hm
    rw [ht] at h
    simp at h
  · intro h
    cases heq : l.contains k <;> simp_all

theorem sound_AntiRevenue : AntiRevenue.Goal := by
  intro a c
  rcases a with ⟨a₁, a₂⟩
  rcases c with ⟨c₁, c₂⟩
  let f : Nat → Nat := fun k => if bag.mass (c₁, c₂) k == 0 then k else 0
  change ((bag.keys (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
    ((bag.expand (a₁, a₂)).filter (fun x => !(bag.expand (c₁, c₂)).contains x)).sum

  have hL : ((bag.keys (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
      ((bag.expand (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnotE : d ∉ bag.expand (a₁, a₂) := by
        intro hdE
        apply hdnot
        rw [List.mem_eraseDups]
        exact hdE
      simp [mass_zero_of_not_mem_expand a₁ a₂ d hdnotE]
    · intro d hd hdnot
      have hdnotK : d ∉ bag.keys (a₁, a₂) := by
        intro hdk
        apply hdnot
        rw [List.mem_eraseDups]
        exact hdk
      simp [mass_zero_of_not_mem_keys a₁ a₂ d hdnotK]
  rw [hL]

  have hD0 := dedup_weight_sum f (bag.expand (a₁, a₂))
  have hD : ((bag.expand (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
      ((bag.expand (a₁, a₂)).map f).sum := by
    rw [← hD0]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]
  rw [hD]

  have hfilter : ((bag.expand (a₁, a₂)).filter
      (fun x => !(bag.expand (c₁, c₂)).contains x)).sum =
      ((bag.expand (a₁, a₂)).map
        (fun x => if (!(bag.expand (c₁, c₂)).contains x) = true then x else 0)).sum := by
    simpa using (sum_filter_eq_sum_ite (bag.expand (a₁, a₂))
      (fun x => !(bag.expand (c₁, c₂)).contains x) (fun x : Nat => x))
  rw [hfilter]
  apply congrArg List.sum
  apply List.map_congr_left
  intro k hk
  by_cases hzero : (bag.mass (c₁, c₂) k == 0) = true
  · have hnotmem : k ∉ bag.expand (c₁, c₂) :=
      (mass_eq_zero_bool_iff_not_mem_expand c₁ c₂ k).mp hzero
    have hnotcontains : (!(bag.expand (c₁, c₂)).contains k) = true :=
      (not_contains_true_iff_not_mem (bag.expand (c₁, c₂)) k).mpr hnotmem
    have hmassz : bag.mass (c₁, c₂) k = 0 := beq_iff_eq.mp hzero
    simp [f, hmassz, hnotmem]
  · have hnotcontains : ¬ ((!(bag.expand (c₁, c₂)).contains k) = true) := by
      intro hnc
      have hnotmem : k ∉ bag.expand (c₁, c₂) :=
        (not_contains_true_iff_not_mem (bag.expand (c₁, c₂)) k).mp hnc
      exact hzero ((mass_eq_zero_bool_iff_not_mem_expand c₁ c₂ k).mpr hnotmem)
    have hmem : k ∈ bag.expand (c₁, c₂) := by
      by_cases hm : k ∈ bag.expand (c₁, c₂)
      · exact hm
      · have hnc : (!(bag.expand (c₁, c₂)).contains k) = true :=
          (not_contains_true_iff_not_mem (bag.expand (c₁, c₂)) k).mpr hm
        exact (hnotcontains hnc).elim
    have hmassnz : bag.mass (c₁, c₂) k ≠ 0 := by
      intro hm0
      apply hzero
      simp [hm0]
    simp [f, hzero, hnotcontains, hmem, hmassnz]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_AntiRevenue
