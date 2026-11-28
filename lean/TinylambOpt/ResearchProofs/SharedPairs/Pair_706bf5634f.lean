import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b.V1 (Cut array_mono cut_unique filter_count_cut filter_lt_prefix_filter_lt searchBound_cut)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn0 : n = 0 := by simpa using h
    subst n
    simp
  · simp [h]
    have hn : n ≠ 0 := by simpa using h
    have hlt : n < 2 ^ (n.log2 + 1) :=
      (Nat.log2_lt (n := n) (k := n.log2 + 1) hn).mp (by omega)
    exact Nat.lt_of_lt_of_le hlt
      (Nat.pow_le_pow_right (by decide : 0 < 2) (by omega : n.log2 + 1 ≤ n.log2 + 1 + 1))

theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) := by
  unfold lower
  have hsize : ys.toArray.size = ys.length := by simp
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    have := width_pow_bound ys.length
    omega
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by omega) hf
    (by intro j hj; omega)
    (by intro j hj hjlen; omega)
    (by simpa using hs)
  simpa [List.getD, Array.getElem?_toList] using h.1

theorem lower_le_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v ≤ ys.length := (lower_cut hs v).1

theorem lower_lt_of_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : i < lower ys v) : ys.getD i 0 < v := (lower_cut hs v).2.1 i hi

theorem lower_le_of_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : lower ys v ≤ i) (hj : i < ys.length) : v ≤ ys.getD i 0 :=
  (lower_cut hs v).2.2 i hi hj

theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hb := lower_lt_of_lt hs a h
  have hla := lower_le_length hs a
  have ha := lower_le_of_ge hs b (Nat.le_refl _) (by omega)
  omega

theorem lower_eq_filter_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun y => decide (y < v))).length :=
  cut_unique (lower_cut hs v) (filter_count_cut hs v)

theorem lower_sub_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    (a b : Nat) :
    lower ys b - lower ys a = (ys.filter (fun y => decide (a ≤ y && y < b))).length := by
  rw [lower_eq_filter_length hs b, lower_eq_filter_length hs a]
  by_cases hab : a ≤ b
  · have hsplit := filter_lt_prefix_filter_lt hs hab
    rw [hsplit, List.length_append]
    omega
  · have hb : b ≤ a := by omega
    have hsub : (ys.filter (fun y => decide (y < b))).length ≤
        (ys.filter (fun y => decide (y < a))).length := by
      have hsname : (ys.filter (fun y => decide (y < b))).length =
          lower ys b := (lower_eq_filter_length hs b).symm
      have hsname2 : (ys.filter (fun y => decide (y < a))).length =
          lower ys a := (lower_eq_filter_length hs a).symm
      rw [hsname, hsname2]
      exact lower_mono hs hb
    rw [Nat.sub_eq_zero_of_le hsub]
    have hnil : ys.filter (fun y => decide (a ≤ y && y < b)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      simp only [decide_eq_true_eq, Bool.and_eq_true]
      intro hay
      omega
    rw [hnil]
    rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f
