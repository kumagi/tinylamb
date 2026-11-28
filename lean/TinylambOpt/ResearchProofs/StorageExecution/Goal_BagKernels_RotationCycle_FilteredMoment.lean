import TinylambOpt.ResearchProofs.SharedPairs.Pair_464ac713eb
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RotationCycle.FilteredMoment` — Use a histogram for a filtered sum of squared
  values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Pair_464ac713eb.V1 (sum_map_ite_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle

private theorem mod_add_eq_key_iff (s0 a k q : Nat) (hq : 0 < q) (hs0 : s0 < q) (ha : a < q) (hk : k < q) :
    (s0 + a) % q = k ↔ a = (k + q - s0) % q := by
  constructor
  · intro h
    have hlt2 : s0 + a < q + q := by omega
    have hcases : s0 + a = k ∨ s0 + a = k + q := by
      by_cases hltq : s0 + a < q
      · left
        rw [Nat.mod_eq_of_lt hltq] at h
        omega
      · have hsub := Nat.mod_eq_sub_mod (by omega : s0 + a ≥ q)
        rw [hsub] at h
        have hltq2 : s0 + a - q < q := by omega
        rw [Nat.mod_eq_of_lt hltq2] at h
        right
        omega
    rcases hcases with hlt | hge
    · have hs0k : s0 ≤ k := by omega
      have hr : (k + q - s0) % q = k - s0 := by
        rw [show k + q - s0 = q + (k - s0) by omega]
        rw [Nat.add_mod, Nat.mod_self, Nat.zero_add, Nat.mod_mod]
        exact Nat.mod_eq_of_lt (by omega)
      rw [hr]
      omega
    · by_cases hs0k : s0 ≤ k
      · exfalso
        omega
      · have hr : (k + q - s0) % q = k + q - s0 := Nat.mod_eq_of_lt (by omega)
        rw [hr]
        omega
  · intro har
    by_cases hs0k : s0 ≤ k
    · have hr : (k + q - s0) % q = k - s0 := by
        rw [show k + q - s0 = q + (k - s0) by omega]
        rw [Nat.add_mod, Nat.mod_self, Nat.zero_add, Nat.mod_mod]
        exact Nat.mod_eq_of_lt (by omega)
      rw [har, hr]
      have : s0 + (k - s0) = k := by omega
      rw [this, Nat.mod_eq_of_lt hk]
    · have hr : (k + q - s0) % q = k + q - s0 := Nat.mod_eq_of_lt (by omega)
      rw [har, hr]
      have : s0 + (k + q - s0) = k + q := by omega
      rw [this]
      rw [Nat.mod_eq_sub_mod (by omega : k + q ≥ q)]
      rw [show k + q - q = k by omega, Nat.mod_eq_of_lt hk]

private theorem succ_mod (n q : Nat) (hq : 0 < q) :
    (n+1) % q = if n % q + 1 < q then n % q + 1 else 0 := by
  have hmod : (n+1) % q = (n % q + 1) % q := by
    rw [show n + 1 = 1 + n by omega, ← Nat.add_mod_mod, show 1 + n % q = n % q + 1 by omega]
  rw [hmod]
  by_cases h : n % q + 1 < q
  · simp [h, Nat.mod_eq_of_lt h]
  · have heq : n % q + 1 = q := by
      have hnq : n % q < q := Nat.mod_lt n hq
      omega
    simp [heq, Nat.mod_self]

private theorem succ_div_eq (n q : Nat) (_hq : 0 < q) :
    (n+1) / q = n / q + if (n+1) % q = 0 then 1 else 0 := by
  rw [Nat.succ_div]
  by_cases h : q ∣ n + 1
  · have hm : (n+1) % q = 0 := Nat.mod_eq_zero_of_dvd h
    simp [h, hm]
  · have hm : (n+1) % q ≠ 0 := by intro h'; exact h (Nat.dvd_of_mod_eq_zero h')
    simp [h, hm]

private theorem key_iff (n m s k : Nat) (hk : k ≤ m) :
    (s + n) % (m+1) = k ↔ n % (m+1) = (k + (m+1) - s % (m+1)) % (m+1) := by
  have hq : 0 < m+1 := by omega
  rw [Nat.add_mod]
  exact mod_add_eq_key_iff (s % (m+1)) (n % (m+1)) k (m+1) hq
    (Nat.mod_lt s hq) (Nat.mod_lt n hq) (by omega)

private theorem mass_succ (n m s k : Nat) :
    bag.mass (n+1, m, s) k = bag.mass (n, m, s) k + (decide ((s+n) % (m+1) == k)).toNat := by
  unfold bag
  simp only
  by_cases hk : k ≤ m
  · have hq : 0 < m+1 := by omega
    let q := m+1
    let r := (k + q - s % q) % q
    have hrq : r < q := Nat.mod_lt _ hq
    have haq : n % q < q := Nat.mod_lt n hq
    have hkey := key_iff n m s k hk
    have hsmod := succ_mod n q hq
    have hsdiv := succ_div_eq n q hq
    change (if k ≤ m then (n+1)/q + (decide (r < (n+1)%q)).toNat else 0) =
      (if k ≤ m then n/q + (decide (r < n%q)).toNat else 0) +
        (decide ((s+n)%q == k)).toNat
    simp [hk]
    have hbool : (decide ((s+n)%q = k)).toNat = (decide (n%q = r)).toNat := by
      by_cases hsn : (s+n)%q = k
      · have hnr : n%q = r := hkey.mp hsn
        simp [hsn, hnr]
      · have hnr : n%q ≠ r := by intro h; exact hsn (hkey.mpr h)
        simp [hsn, hnr]
    rw [hbool]
    by_cases hlt : n % q + 1 < q
    · have hsm : (n+1)%q = n%q+1 := by simpa [hlt] using hsmod
      have hsd : (n+1)/q = n/q := by
        have hz : (n+1)%q ≠ 0 := by rw [hsm]; omega
        simpa [hz] using hsdiv
      rw [hsm, hsd]
      by_cases hra : r < n%q
      · have hralt : r < n%q+1 := by omega
        have hneq : n%q ≠ r := by omega
        simp [hra, hralt, hneq]
      · by_cases hreq : r = n%q
        · have hreq' : n%q = r := hreq.symm
          simp [hreq']
        · have hrnlt : ¬ r < n%q+1 := by
            intro hrlt
            have : r ≤ n%q := by omega
            omega
          have hreq' : n%q ≠ r := by omega
          simp [hra, hrnlt, hreq']
    · have hnq1 : n % q + 1 = q := by
        have hnq : n%q < q := Nat.mod_lt n hq
        omega
      have hsm : (n+1)%q = 0 := by simpa [hnq1] using hsmod
      have hsd : (n+1)/q = n/q+1 := by
        simpa [hsm] using hsdiv
      rw [hsm, hsd]
      by_cases hra : r < n%q
      · have hneq : n%q ≠ r := by omega
        simp [hra, hneq]
      · have hreq : n%q = r := by
          have hnq : n%q < q := Nat.mod_lt n hq
          omega
        simp [hreq]
  · have hkm : m < k := by omega
    have hqle : m+1 ≤ k := by omega
    have hlt : (s+n) % (m+1) < m+1 := Nat.mod_lt _ (by omega)
    have hne : (s+n) % (m+1) ≠ k := by omega
    have hbeq : ((s+n) % (m+1) == k) = false :=
      Bool.eq_false_of_ne_true (by intro h; exact hne (beq_iff_eq.mp h))
    simp [hk, hbeq]

/-! ## Generic list lemmas -/










private theorem prop_toNat_decide (P : Prop) [Decidable P] : (if P then 1 else 0) = (decide P).toNat := by
  by_cases h : P <;> simp [h]

private theorem count_expand_eq_mass (n m s k : Nat) :
    (bag.expand (n,m,s)).count k = bag.mass (n,m,s) k := by
  induction n with
  | zero => simp [bag]
  | succ n ih =>
      have hexp : bag.expand (n+1, m, s) = bag.expand (n, m, s) ++ [(s+n) % (m+1)] := by
        simp [bag, List.range_succ]
      rw [hexp]
      simp only [List.count_append, List.count_cons, List.count_nil]
      rw [ih, mass_succ]
      simp [prop_toNat_decide]

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro p lo hi
  rcases p with ⟨n, m, s⟩
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let pr : Nat → Bool := fun x => lo ≤ x && x < hi
  unfold weighted
  change ((bag.keys (n, m, s)).eraseDups.map (fun k => bag.mass (n, m, s) k * f k)).sum =
    (((bag.expand (n, m, s)).filter pr).map hsq).sum

  have hR1 : (((bag.expand (n, m, s)).filter pr).map hsq).sum =
      ((bag.expand (n, m, s)).map f).sum := by
    rw [sum_map_ite_filter pr hsq]

  have hR2 : ((bag.expand (n, m, s)).map f).sum =
      (((bag.expand (n, m, s)).eraseDups.map fun k => bag.mass (n, m, s) k * f k).sum) := by
    rw [← dedup_weight_sum f]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((bag.keys (n, m, s)).eraseDups.map (fun k => bag.mass (n, m, s) k * f k)).sum =
      ((bag.expand (n, m, s)).eraseDups.map (fun k => bag.mass (n, m, s) k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ bag.expand (n, m, s) := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm : bag.mass (n, m, s) d = 0 := by
        rw [← count_expand_eq_mass]
        exact List.count_eq_zero.mpr hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ bag.expand (n, m, s) := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      change d ∈ List.range (m+1)
      rw [List.mem_range]
      change d ∈ (List.range n).map (fun i => (s+i) % (m+1)) at hde
      rw [List.mem_map] at hde
      rcases hde with ⟨i, hi, hval⟩
      rw [← hval]
      exact Nat.mod_lt _ (by omega)

  calc
    ((bag.keys (n, m, s)).eraseDups.map (fun k => bag.mass (n, m, s) k * f k)).sum
        = ((bag.expand (n, m, s)).eraseDups.map (fun k => bag.mass (n, m, s) k * f k)).sum := hL
    _ = ((bag.expand (n, m, s)).map f).sum := hR2.symm
    _ = (((bag.expand (n, m, s)).filter pr).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_FilteredMoment
