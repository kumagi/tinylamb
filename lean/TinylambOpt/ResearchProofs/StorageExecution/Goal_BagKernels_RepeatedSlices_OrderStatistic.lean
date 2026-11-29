import TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd
import TinylambOpt.ResearchProofs.SharedPairs.Pair_343d7d5dc7
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_3644dd898b
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f197c93076
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9fa9199849
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5d816736b1

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RepeatedSlices.OrderStatistic` — Find an order statistic with ties by cumulative
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_OrderStatistic
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5d816736b1.V1 (quantile_aux)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9fa9199849.V1 (find?_sorted leNat leNat_total leNat_trans rank_bounds sort_pairwise)
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (countP_eq_sum_toNat countP_le_of_imp)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f197c93076.V1 (B)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_3644dd898b.V1 (sum_filter_eq_count sum_map_eraseDups_count)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6ad5c2cfbd.V1 (sum_filter_partition)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_343d7d5dc7.V1 (perm_sum)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices













private theorem nodup_eraseDups (l : List Nat) : l.eraseDups.Nodup := by
  induction hl : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
      cases l with
      | nil => simp
      | cons a as =>
          have hlen : as.length + 1 = n := by simpa using hl
          rw [List.eraseDups_cons]
          apply List.Pairwise.cons
          · intro b hb
            have hbmem : b ∈ as.filter (fun c => ! c == a) := by
              simpa using hb
            have hne : !(b == a) = true := (List.mem_filter.mp hbmem).2
            have hba : b ≠ a := by
              intro heq
              subst heq
              simp at hne
            exact hba.symm
          · apply ih (as.filter (fun c => ! c == a)).length
            · have hle := List.length_filter_le (fun c => ! c == a) as
              omega
            · rfl

private theorem count_eraseDups (l : List Nat) (k : Nat) :
    l.eraseDups.count k = if k ∈ l then 1 else 0 := by
  rw [List.nodup_iff_count_eq_ite.mp (nodup_eraseDups l)]
  simp [List.mem_eraseDups]

private theorem eraseDups_perm_of_same_mem {l₁ l₂ : List Nat}
    (h : ∀ k, k ∈ l₁ ↔ k ∈ l₂) : l₁.eraseDups.Perm l₂.eraseDups := by
  rw [List.perm_iff_count]
  intro k
  rw [count_eraseDups, count_eraseDups]
  simp [h k]



private theorem range_succ_eq_cons_map (n : Nat) :
    List.range (n+1) = 0 :: (List.range n).map (fun i => i+1) := by
  induction n with
  | zero => simp
  | succ n ih =>
      calc
        List.range (n+2) = List.range (n+1) ++ [n+1] := by rw [List.range_succ]
        _ = (0 :: (List.range n).map (fun i => i+1)) ++ [n+1] := by rw [ih]
        _ = 0 :: ((List.range n).map (fun i => i+1) ++ [n+1]) := rfl
        _ = 0 :: (List.range (n+1)).map (fun i => i+1) := by simp [List.range_succ]

private theorem flatMap_map_succ (l : List Nat) (xs : List Nat) (a : Nat) :
    (l.map (fun i => i+1)).flatMap (fun i => (a::xs).drop i) =
      l.flatMap (fun i => xs.drop i) := by
  induction l with
  | nil => simp
  | cons i is ih =>
      simp only [List.map_cons, List.flatMap_cons, List.drop_succ_cons, ih]

private theorem expand_cons (a : Nat) (xs : List Nat) :
    B.expand (a::xs) = (a::xs) ++ B.expand xs := by
  unfold B bag
  simp only
  rw [List.length_cons, range_succ_eq_cons_map]
  simp only [List.flatMap_cons, List.drop_zero]
  rw [flatMap_map_succ]

private theorem zipIdx_succ (xs : List Nat) (n : Nat) :
    xs.zipIdx (n+1) = (xs.zipIdx n).map (fun e => (e.1, e.2+1)) := by
  induction xs generalizing n with
  | nil => simp
  | cons a as ih =>
      rw [List.zipIdx_cons, List.zipIdx_cons]
      simp only [List.map_cons]
      congr 1
      exact ih (n+1)

private theorem zipIdx_filter_count (xs : List Nat) (n : Nat) (k : Nat) :
    ((xs.zipIdx n).filter (fun e => e.1 == k)).length = xs.count k := by
  induction xs generalizing n with
  | nil => simp
  | cons a as ih =>
      simp only [List.zipIdx_cons, List.filter_cons, List.count_cons]
      by_cases h : a == k <;> simp [h, ih]

private theorem sum_map_add_const {α : Type} (l : List α) (f : α → Nat) (c : Nat) :
    (l.map (fun x => f x + c)).sum = (l.map f).sum + l.length * c := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [ih, Nat.succ_mul]
      omega

private theorem filter_map_snd_add (l : List (Nat × Nat)) (k c d : Nat) :
    ((l.map (fun e => (e.1, e.2 + c))).filter (fun e => e.1 == k)).map (fun e => e.2 + d) =
      ((l.filter (fun e => e.1 == k)).map (fun e => e.2 + (c+d))) := by
  induction l with
  | nil => simp
  | cons e es ih =>
      simp only [List.map_cons, List.filter_cons]
      by_cases h : e.1 == k
      · simp [h, ih, Nat.add_assoc]
      · simp [h, ih]

private theorem mass_cons (a : Nat) (xs : List Nat) (k : Nat) :
    B.mass (a::xs) k = (if a == k then 1 else 0) + xs.count k + B.mass xs k := by
  unfold B bag
  simp only
  rw [List.zipIdx_cons, zipIdx_succ xs 0]
  by_cases h : a == k
  · simp [h]
    rw [filter_map_snd_add]
    have hs := sum_map_add_const (xs.zipIdx.filter (fun e => e.1 == k)) (fun e => e.2 + 1) 1
    have hc := zipIdx_filter_count xs 0 k
    simp [Nat.add_assoc] at hs ⊢
    rw [hs, hc]
    omega
  · simp [h]
    rw [filter_map_snd_add]
    have hs := sum_map_add_const (xs.zipIdx.filter (fun e => e.1 == k)) (fun e => e.2 + 1) 1
    have hc := zipIdx_filter_count xs 0 k
    simp [Nat.add_assoc] at hs ⊢
    rw [hs, hc]
    omega

private theorem count_expand_eq_mass (xs : List Nat) (k : Nat) :
    (B.expand xs).count k = B.mass xs k := by
  induction xs with
  | nil => simp [B, bag]
  | cons a as ih =>
      rw [expand_cons, List.count_append, mass_cons, ih]
      simp [List.count_cons, Nat.add_comm]

private theorem expand_subset_xs (xs : List Nat) {x : Nat} (hx : x ∈ B.expand xs) : x ∈ xs := by
  induction xs with
  | nil => simp [B, bag] at hx
  | cons a as ih =>
      rw [expand_cons] at hx
      simp only [List.mem_append, List.mem_cons] at hx ⊢
      cases hx with
      | inl h => exact h
      | inr h => exact Or.inr (ih h)

private theorem xs_subset_expand (xs : List Nat) {x : Nat} (hx : x ∈ xs) : x ∈ B.expand xs := by
  induction xs with
  | nil => simp at hx
  | cons a as ih =>
      rw [expand_cons]
      simp only [List.mem_append, List.mem_cons] at hx ⊢
      cases hx with
      | inl h => exact Or.inl (Or.inl h)
      | inr h => exact Or.inr (ih h)

private theorem count_pos_of_mem {l : List Nat} {x : Nat} (h : x ∈ l) : 0 < l.count x := by
  induction l with
  | nil => simp at h
  | cons a as ih =>
      simp only [List.count_cons, List.mem_cons] at h ⊢
      cases h with
      | inl hx =>
          subst hx
          simp
      | inr hx =>
          have hi := ih hx
          omega

private theorem live_eq_eraseDups (xs : List Nat) : live B xs = xs.eraseDups := by
  unfold live
  simp only [bag]
  apply List.filter_eq_self.mpr
  intro k hk
  have hkx : k ∈ xs := List.mem_eraseDups.mp hk
  have hcnt : 0 < (B.expand xs).count k := count_pos_of_mem (xs_subset_expand xs hkx)
  rw [count_expand_eq_mass] at hcnt
  simpa [B, bag] using hcnt

private theorem expand_subset_live (xs : List Nat) {x : Nat} (hx : x ∈ B.expand xs) :
    x ∈ live B xs := by
  rw [live_eq_eraseDups]
  exact List.mem_eraseDups.mpr (expand_subset_xs xs hx)

private theorem below_eq (xs : List Nat) (v : Nat) :
    below B xs v = (B.expand xs).countP (fun y => decide (y ≤ v)) := by
  unfold below weighted
  change (xs.eraseDups.map (fun k => B.mass xs k * (decide (k ≤ v)).toNat)).sum =
    (B.expand xs).countP (fun y => decide (y ≤ v))
  rw [countP_eq_sum_toNat]
  rw [sum_map_eraseDups_count (B.expand xs) (fun k => (decide (k ≤ v)).toNat)]
  have hperm : xs.eraseDups.Perm (B.expand xs).eraseDups := by
    apply eraseDups_perm_of_same_mem
    intro k
    constructor
    · intro hk
      exact xs_subset_expand xs hk
    · intro hk
      exact expand_subset_xs xs hk
  calc
    (xs.eraseDups.map (fun k => B.mass xs k * (decide (k ≤ v)).toNat)).sum =
        (xs.eraseDups.map (fun k => (B.expand xs).count k * (decide (k ≤ v)).toNat)).sum := by
          congr 1
          apply List.map_congr_left
          intro k hk
          rw [count_expand_eq_mass]
    _ = ((B.expand xs).eraseDups.map
          (fun k => (B.expand xs).count k * (decide (k ≤ v)).toNat)).sum := by
          exact perm_sum (hperm.map _)

theorem sound_OrderStatistic : OrderStatistic.Goal := by
  intro xs i
  unfold quantile
  simpa [below_eq, List.countP_eq_length_filter] using
    (quantile_aux (B.expand xs) ((live B xs).mergeSort) i
      (sort_pairwise (live B xs)) (by
        intro x hx
        exact List.mem_mergeSort.mpr (expand_subset_live xs hx)))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_OrderStatistic
