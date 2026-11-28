import TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_822744bd3a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0.V1 (d max?_none_iff_nil peak_append_singleton peak_cons peak_le_of_all_le run step suf suf_eq_length_iff_all suf_le_length takeWhile_length_le tw_len_eq_iff_all z)
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem peak_mem_le (l : List Nat) (x : Nat) (hx : x ∈ l) : x ≤ peak l := by
  unfold peak
  cases hm : l.max? with
  | none =>
      have hnil : l = [] := (max?_none_iff_nil l).mp hm
      simp [hnil] at hx
  | some m =>
      have hall : ∀ b ∈ l, b ≤ m := (List.max?_le_iff hm (x := m)).mp (by omega)
      simpa [hm] using hall x hx

theorem peak_map_le (n : Nat) (f g : Nat → Nat)
    (h : ∀ i, i ∈ List.range n → f i ≤ g i) :
    peak ((List.range n).map f) ≤ peak ((List.range n).map g) := by
  induction n with
  | zero => simp [peak]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.map_append]
      simp only [List.map_singleton]
      rw [peak_append_singleton, peak_append_singleton]
      exact Nat.max_le.mpr ⟨Nat.le_trans (ih (by intro i hi; exact h i (by simp [List.mem_range] at hi ⊢; omega))) (Nat.le_max_left _ _),
        Nat.le_trans (h n (by simp)) (Nat.le_max_right _ _)⟩

theorem suf_cons_ge (y : Nat) (ys : List Nat) : suf ys ≤ suf (y :: ys) := by
  unfold suf
  rw [List.reverse_cons, List.takeWhile_append]
  by_cases h : (ys.reverse.takeWhile z).length = ys.reverse.length
  · rw [if_pos h, h]
    by_cases hy : z y <;> simp [hy, List.takeWhile_cons]
  · rw [if_neg h]
    simp

theorem suf_drop_le (xs : List Nat) (i : Nat) : suf (xs.drop i) ≤ suf xs := by
  induction xs generalizing i with
  | nil => simp [suf]
  | cons y ys ih =>
      cases i with
      | zero => simpa using (suf_cons_ge y ys)
      | succ j => simpa using (Nat.le_trans (ih j) (suf_cons_ge y ys))

theorem len_sub_le_suf (a : List Nat) (i : Nat) (hi : i ≤ a.length)
    (hall : (a.drop i).all z = true) : a.length - i ≤ suf a := by
  have hs : suf (a.drop i) = (a.drop i).length := (suf_eq_length_iff_all _).mpr hall
  have hle := suf_drop_le a i
  rw [List.length_drop] at hs
  omega

theorem run_append_singleton (a : List Nat) (x : Nat) (i : Nat) (hi : i ≤ a.length) :
    run (a ++ [x]) i = run a i + (if (a.drop i).all z then d x else 0) := by
  unfold run
  rw [List.drop_append_of_le_length hi]
  rw [List.takeWhile_append]
  by_cases h : (a.drop i).all z = true
  · have hc : ((a.drop i).takeWhile z).length = (a.drop i).length :=
      (tw_len_eq_iff_all z (a.drop i)).mpr h
    rw [if_pos hc]
    by_cases hx : z x <;> simp [h, hx, d, List.takeWhile_cons, hc]
  · have hc : ((a.drop i).takeWhile z).length ≠ (a.drop i).length := by
      intro hc
      exact h ((tw_len_eq_iff_all z (a.drop i)).mp hc)
    rw [if_neg hc]
    simp [h]

theorem suf_snoc (a : List Nat) (x : Nat) :
    suf (a ++ [x]) = if z x then suf a + 1 else 0 := by
  unfold suf
  rw [List.reverse_append]
  cases h : z x <;> simp [h, List.takeWhile_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_822744bd3a
