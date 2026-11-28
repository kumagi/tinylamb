import TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `CoGroup.JoinFanout` — Evaluate band join count from the two weighted supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1.V1 (count_expand_eq_mass count_filter_beq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25.V1 (beq_comm_nat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326.V1 (bool_sum_filter length_pairs not_mem_erase_self_of_nodup perm_erase_of_mem perm_of_nodup_mem_iff sum_bool_toNat_filter sum_perm)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

private theorem nodup_eraseDups : ∀ l : List Nat, l.eraseDups.Nodup
  | [] => by rw [List.eraseDups, List.eraseDupsBy_nil]; exact .nil
  | a :: as => by
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro hm
        rw [List.mem_eraseDups] at hm
        rw [List.mem_filter] at hm
        have hbad : (!a == a) = true := hm.2
        simp at hbad
      · exact nodup_eraseDups (as.filter (fun b => !b == a))
termination_by l => l.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)





private theorem eraseDups_cons_mem_sum (ks : List Nat) (x : Nat) (hx : x ∈ ks) (G : Nat → Nat) :
    (ks.eraseDups.map G).sum =
      G x + (((ks.filter (fun b => !b == x)).eraseDups.map G).sum) := by
  have hp : ks.eraseDups.Perm (x :: (ks.filter (fun b => !b == x)).eraseDups) := by
    apply perm_of_nodup_mem_iff ks.eraseDups.length
    · omega
    · exact nodup_eraseDups ks
    · rw [List.nodup_cons]
      constructor
      · intro hm
        rw [List.mem_eraseDups] at hm
        rw [List.mem_filter] at hm
        have hbad : (!x == x) = true := hm.2
        simp at hbad
      · exact nodup_eraseDups _
    · intro k
      simp only [List.mem_cons, List.mem_eraseDups, List.mem_filter]
      constructor
      · intro hk
        by_cases hkx : k == x
        · exact Or.inl (eq_of_beq hkx)
        · exact Or.inr ⟨hk, by simpa using hkx⟩
      · intro hk
        rcases hk with hkx | hk
        · subst k
          exact hx
        · exact hk.1
  have hs := sum_perm (hp.map G)
  simpa using hs

-- A list can be re-summed over its distinct keys with the key multiplicity as coefficient.
private theorem sum_map_eq_eraseDups_count : ∀ (l : List Nat) (f : Nat → Nat),
    (l.map f).sum = ((l.eraseDups.map (fun k => l.count k * f k)).sum) := by
  intro l
  induction l with
  | nil => intro f; simp
  | cons a as ih =>
      intro f
      have hte : ∀ k ∈ as.filter (fun b => !b == a), (a :: as).count k = as.count k := by
        intro k hk
        rw [List.mem_filter] at hk
        have hka : k ≠ a := by
          intro h
          subst k
          simp at hk
        have hak : a ≠ k := fun h => hka h.symm
        simp [hak]
      have hrest :
          (((as.filter (fun b => !b == a)).eraseDups.map (fun k => (a :: as).count k * f k)).sum) =
            (((as.filter (fun b => !b == a)).eraseDups.map (fun k => as.count k * f k)).sum) := by
        congr 1
        apply List.map_congr_left
        intro k hk
        rw [List.mem_eraseDups] at hk
        rw [hte k hk]
      have hhead : (a :: as).count a * f a = f a + as.count a * f a := by
        simp [Nat.succ_mul, Nat.add_comm, Nat.add_left_comm, Nat.add_assoc]
      rw [List.eraseDups_cons]
      change f a + (as.map f).sum =
        (a :: as).count a * f a +
          (((as.filter (fun b => !b == a)).eraseDups.map (fun k => (a :: as).count k * f k)).sum)
      rw [hrest, hhead]
      by_cases ha : a ∈ as
      · have hsum := eraseDups_cons_mem_sum as a ha (fun k => as.count k * f k)
        have hsum' : as.count a * f a +
            (((as.filter (fun b => !b == a)).eraseDups.map (fun k => as.count k * f k)).sum) =
            (as.eraseDups.map (fun k => as.count k * f k)).sum := by
          simpa using hsum.symm
        rw [ih f]
        rw [Nat.add_assoc, hsum']
      · have hfilter : as.filter (fun b => !b == a) = as := by
          apply List.filter_eq_self.mpr
          intro b hb
          have hba : b ≠ a := by
            intro h
            subst b
            exact ha hb
          simp [hba]
        have hzero : as.count a * f a = 0 := by
          simp [List.count_eq_zero_of_not_mem ha]
        rw [ih f, hfilter, hzero]
        simp [Nat.add_assoc]




private theorem mem_expand_subset (xs ys : List Nat) {k : Nat}
    (h : k ∈ bag.expand (xs, ys)) : k ∈ xs := by
  induction xs with
  | nil => simp [bag] at h
  | cons x xs ih =>
      change k ∈ (ys.filter (fun y : Nat => y == x)) ++
          xs.flatMap (fun x => ys.filter (fun y : Nat => y == x)) at h
      rw [List.mem_append] at h
      rcases h with h | h
      · have hx : k = x := eq_of_beq ((List.mem_filter.mp h).2)
        simp [hx]
      · exact List.mem_cons_of_mem x (ih h)

private theorem sum_filter_mem (ks : List Nat) (l : List Nat) (f : Nat → Nat) :
    (ks.map (fun k => l.count k * f k)).sum =
      ((ks.filter (fun k => k ∈ l)).map (fun k => l.count k * f k)).sum := by
  induction ks with
  | nil => simp
  | cons a as ih =>
      by_cases h : a ∈ l
      · simp [h, ih]
      · have h0 : l.count a = 0 := List.count_eq_zero_of_not_mem h
        simp [h, h0, ih]

private theorem perm_support (ks l : List Nat) (hks : ks.Nodup)
    (hsub : ∀ k, k ∈ l → k ∈ ks) :
    (ks.filter (fun k => k ∈ l)).Perm l.eraseDups := by
  apply perm_of_nodup_mem_iff ks.length
  · have hle : (ks.filter (fun k => k ∈ l)).length ≤ ks.length :=
      List.length_filter_le _ _
    omega
  · exact hks.filter _
  · exact nodup_eraseDups l
  · intro k
    rw [List.mem_filter, List.mem_eraseDups]
    constructor
    · intro hk
      simpa using (hk.2 : decide (k ∈ l) = true)
    · intro hk
      exact ⟨hsub k hk, by simp [hk]⟩

-- The histogram of distinct keys agrees with summing the function over the expanded bag.
private theorem weighted_flat (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨xs, ys⟩
  unfold weighted
  change ((xs.eraseDups.map (fun k => bag.mass (xs, ys) k * f k)).sum) =
    ((bag.expand (xs, ys)).map f).sum
  have hmass : ∀ k, bag.mass (xs, ys) k = (bag.expand (xs, ys)).count k := by
    intro k
    exact (count_expand_eq_mass xs ys k).symm
  simp only [hmass]
  rw [sum_map_eq_eraseDups_count (bag.expand (xs, ys)) f]
  rw [sum_filter_mem xs.eraseDups (bag.expand (xs, ys)) f]
  have hper : (xs.eraseDups.filter (fun k => k ∈ bag.expand (xs, ys))).Perm
      (bag.expand (xs, ys)).eraseDups := by
    apply perm_support
    · exact nodup_eraseDups xs
    · intro k hk
      rw [List.mem_eraseDups]
      exact mem_expand_subset xs ys hk
  exact sum_perm (hper.map (fun k => (bag.expand (xs, ys)).count k * f k))




theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c s
  let P : Nat → Nat → Bool := fun x y => x ≤ y && y ≤ x + s
  have hleft :
      weighted bag a (fun x => weighted bag c (fun y => (decide (x ≤ y ∧ y ≤ x + s)).toNat)) =
        ((bag.expand a).map (fun x =>
          (((bag.expand c).filter (P x)).map (fun y => (P x y).toNat)).sum)).sum := by
    rw [weighted_flat]
    congr 1
    apply List.map_congr_left
    intro x hx
    rw [weighted_flat]
    have hinner :
        ((bag.expand c).map (fun y => (decide (x ≤ y ∧ y ≤ x + s)).toNat)).sum =
          ((bag.expand c).map (fun y => (P x y).toNat)).sum := by
      simp [P]
    rw [hinner]
    exact sum_bool_toNat_filter (bag.expand c) (P x)
  rw [hleft, length_pairs]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_JoinFanout
