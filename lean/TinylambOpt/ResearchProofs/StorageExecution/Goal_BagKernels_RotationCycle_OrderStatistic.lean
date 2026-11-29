import TinylambOpt.ResearchProofs.SharedPairs.Pair_dc459a1cb0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8139b7f0ce

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RotationCycle.OrderStatistic` — Find an order statistic with ties by cumulative
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_OrderStatistic
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8139b7f0ce.V1 (beq_comm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dc459a1cb0.V1 (countP_le_of_imp eraseDups_range find?_sorted leNat leNat_total leNat_trans quantile_aux rank_bounds sort_pairwise sort_perm_eq sum_map_add_nat sum_map_zero sum_range_count sum_range_eq_single)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle















/-! Modular counting lemmas for the repeated residue cycle. -/

private theorem residue_shift (q r k t : Nat) (_hq : 0 < q) (hr : r < q) (hk : k < q) (ht : t < q) :
    ((r + t) % q == k) = (((k + q - r) % q) == t) := by
  by_cases hrk : r ≤ k
  · have hd : (k + q - r) % q = k - r := by
      rw [Nat.mod_eq_sub_mod (by omega : q ≤ k + q - r)]
      have : k + q - r - q = k - r := by omega
      rw [this]
      exact Nat.mod_eq_of_lt (by omega)
    rw [hd]
    by_cases htkr : t = k - r
    · subst t
      have h1 : (r + (k - r)) % q = k := by
        rw [Nat.mod_eq_of_lt]
        · omega
        · omega
      simp [h1]
    · have hne : k - r ≠ t := by omega
      have h2 : (r + t) % q ≠ k := by
        intro h
        have hlt2 : r + t < 2 * q := by omega
        by_cases hqt : r + t < q
        · have heq : r + t = k := by
            rw [Nat.mod_eq_of_lt hqt] at h
            exact h
          omega
        · have heq : r + t - q = k := by
            rw [Nat.mod_eq_sub_mod (by omega : q ≤ r + t)] at h
            rw [Nat.mod_eq_of_lt (by omega : r + t - q < q)] at h
            exact h
          omega
      have hb1 : ((r + t) % q == k) = false := by simp [h2]
      have hb2 : ((k - r) == t) = false := by simp [hne]
      rw [hb1, hb2]
  · have hrk' : k < r := by omega
    have hd : (k + q - r) % q = k + q - r := by
      exact Nat.mod_eq_of_lt (by omega)
    rw [hd]
    by_cases htd : t = k + q - r
    · subst t
      have hsum : r + (k + q - r) = q + k := by omega
      have h1 : (r + (k + q - r)) % q = k := by
        rw [hsum, Nat.mod_eq_sub_mod (by omega : q ≤ q + k)]
        simp [Nat.mod_eq_of_lt hk]
      simp [h1]
    · have h2 : (r + t) % q ≠ k := by
        intro h
        have hlt2 : r + t < 2 * q := by omega
        by_cases hqt : r + t < q
        · have heq : r + t = k := by
            rw [Nat.mod_eq_of_lt hqt] at h
            exact h
          omega
        · have heq : r + t - q = k := by
            rw [Nat.mod_eq_sub_mod (by omega : q ≤ r + t)] at h
            rw [Nat.mod_eq_of_lt (by omega : r + t - q < q)] at h
            exact h
          omega
      have hb1 : ((r + t) % q == k) = false := by simp [h2]
      have hne2 : k + q - r ≠ t := by omega
      have hb2 : ((k + q - r) == t) = false := by simp [hne2]
      rw [hb1, hb2]


private theorem mod_shift_eq (q s k i : Nat) (hq : 0 < q) (hk : k < q) :
    ((s + i) % q == k) = (i % q == (k + q - s % q) % q) := by
  have hr : s % q < q := Nat.mod_lt _ hq
  calc
    ((s + i) % q == k) = ((s % q + i % q) % q == k) := by rw [Nat.add_mod]
    _ = ((k + q - s % q) % q == i % q) :=
      residue_shift q (s % q) k (i % q) hq hr hk (Nat.mod_lt i hq)
    _ = (i % q == (k + q - s % q) % q) := beq_comm ((k + q - s % q) % q) (i % q)

private theorem count_map_mod_shift (l : List Nat) (q s k : Nat) (hq : 0 < q) (hk : k < q) :
    (l.map (fun i => (s + i) % q)).count k =
      l.countP (fun i => i % q == (k + q - s % q) % q) := by
  induction l with
  | nil => simp
  | cons a tl ih =>
      simp only [List.map_cons, List.count_cons, List.countP_cons]
      rw [ih]
      by_cases h : (s + a) % q == k
      · have h' := mod_shift_eq q s k a hq hk
        rw [h] at h'
        simp [h, h']
      · have h' := mod_shift_eq q s k a hq hk
        simp [h] at h'
        simp [h, h']

private theorem decomp (n q : Nat) : (n / q) * q + n % q = n := by
  simpa [Nat.mul_comm] using (Nat.div_add_mod n q)

private theorem mod_succ_of_lt (n q : Nat) (_hq : 0 < q) (h : n % q + 1 < q) : (n+1)%q = n%q+1 := by
  have hn : n + 1 = (n % q + 1) + (n / q) * q := by
    have hd := decomp n q
    omega
  rw [hn, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt h]

private theorem div_succ_of_lt (n q : Nat) (hq : 0 < q) (h : n % q + 1 < q) : (n+1)/q = n/q := by
  have hn : n + 1 = (n % q + 1) + (n / q) * q := by
    have hd := decomp n q
    omega
  rw [hn, Nat.add_mul_div_right _ _ hq]
  rw [Nat.div_eq_of_lt h]
  simp

private theorem mod_succ_of_wrap (n q : Nat) (hq : 0 < q) (h : ¬ n % q + 1 < q) : (n+1)%q = 0 := by
  have hn : n + 1 = q + (n / q) * q := by
    have hd := decomp n q
    have hlt : n % q < q := Nat.mod_lt _ hq
    omega
  rw [hn, Nat.add_mul_mod_self_right, Nat.mod_self]

private theorem div_succ_of_wrap (n q : Nat) (hq : 0 < q) (h : ¬ n % q + 1 < q) : (n+1)/q = n/q+1 := by
  have hn : n + 1 = q + (n / q) * q := by
    have hd := decomp n q
    have hlt : n % q < q := Nat.mod_lt _ hq
    omega
  rw [hn, Nat.add_mul_div_right _ _ hq]
  rw [Nat.div_self hq]
  omega

private theorem count_mod_eq (n q d : Nat) (hq : 0 < q) (hd : d < q) :
    (List.range n).countP (fun i => i % q == d) = n / q + (decide (d < n % q)).toNat := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.countP_append, ih]
      simp only [List.countP_singleton]
      have hltmod : n % q < q := Nat.mod_lt n hq
      by_cases h : n % q + 1 < q
      · rw [mod_succ_of_lt n q hq h, div_succ_of_lt n q hq h]
        by_cases hdn : n % q == d
        · have hdeq : n % q = d := by simpa using hdn
          have hold : ¬ d < n % q := by omega
          have hnew : d < n % q + 1 := by omega
          simp [hdn, hold, hnew]
        · have hdene : n % q ≠ d := by simpa using hdn
          by_cases hold : d < n % q
          · have hnew : d < n % q + 1 := by omega
            simp [hdn, hold, hnew]
          · have hnew : ¬ d < n % q + 1 := by omega
            simp [hdn, hold, hnew]
      · rw [mod_succ_of_wrap n q hq h, div_succ_of_wrap n q hq h]
        have hnq : n % q + 1 = q := by omega
        by_cases hdn : n % q == d
        · have hdeq : n % q = d := by simpa using hdn
          have hold : ¬ d < n % q := by omega
          simp [hdn, hold]
        · have hdene : n % q ≠ d := by simpa using hdn
          have hold : d < n % q := by omega
          simp [hdn, hold]

private theorem mass_count (n m s k : Nat) :
    bag.mass (n, m, s) k = (bag.expand (n, m, s)).count k := by
  unfold bag
  by_cases hkm : k ≤ m
  · simp only [hkm, ite_true]
    have hq : 0 < m + 1 := by omega
    have hkq : k < m + 1 := by omega
    have hdlt : (k + (m + 1) - s % (m + 1)) % (m + 1) < m + 1 := Nat.mod_lt _ hq
    have hcnt := count_mod_eq n (m + 1) ((k + (m + 1) - s % (m + 1)) % (m + 1)) hq hdlt
    rw [count_map_mod_shift (List.range n) (m + 1) s k hq hkq]
    exact hcnt.symm
  · have hz : ((List.range n).map (fun i => (s + i) % (m + 1))).count k = 0 := by
      apply List.count_eq_zero.mpr
      intro hx
      rcases List.mem_map.mp hx with ⟨i, hi, rfl⟩
      have hlt : (s + i) % (m + 1) < m + 1 := Nat.mod_lt _ (by omega)
      omega
    simp [hkm, hz]

private theorem expand_lt (n m s : Nat) {x : Nat} (hx : x ∈ bag.expand (n, m, s)) : x < m + 1 := by
  rcases List.mem_map.mp hx with ⟨i, hi, rfl⟩
  exact Nat.mod_lt _ (by omega)

private theorem expand_subset_live (n m s : Nat) {x : Nat} (hx : x ∈ bag.expand (n, m, s)) :
    x ∈ live bag (n, m, s) := by
  unfold live
  have hkeys : x ∈ bag.keys (n, m, s) := by
    change x ∈ List.range (m + 1)
    exact List.mem_range.mpr (expand_lt n m s hx)
  have hkeys2 : x ∈ (bag.keys (n, m, s)).eraseDups := by
    simpa [bag, eraseDups_range] using hkeys
  simp only [List.mem_filter]
  constructor
  · exact hkeys2
  · rw [mass_count]
    have hpos : 0 < (bag.expand (n, m, s)).count x := List.count_pos_iff.mpr hx
    simp [hpos]

private theorem below_eq_countP (n m s x : Nat) :
    below bag (n, m, s) x = ((bag.expand (n, m, s)).filter (fun y => y ≤ x)).length := by
  unfold below weighted
  change (((List.range (m + 1)).eraseDups.map
    (fun k => bag.mass (n, m, s) k * (decide (k ≤ x)).toNat)).sum) = _
  rw [eraseDups_range]
  simp only [mass_count]
  apply sum_range_count
  intro y hy
  exact expand_lt n m s hy

theorem sound_OrderStatistic : OrderStatistic.Goal := by
  intro p i
  rcases p with ⟨n, m, s⟩
  unfold quantile
  simpa [below_eq_countP] using
    (quantile_aux (bag.expand (n, m, s)) ((live bag (n, m, s)).mergeSort) i
      (sort_pairwise (live bag (n, m, s))) (by
        intro x hx
        exact List.mem_mergeSort.mpr (expand_subset_live n m s hx)))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_OrderStatistic
