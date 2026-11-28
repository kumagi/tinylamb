import TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_822744bd3a

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `LongestHole.Stitch` — Compute a page boundary correction using only the two
  serialized states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_LongestHole_Stitch
open TinylambOpt.ResearchProofs.SharedPairs.Sig_822744bd3a.V1 (len_sub_le_suf peak_map_le peak_mem_le run_append_singleton suf_cons_ge suf_drop_le suf_snoc)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0.V1 (d max?_none_iff_nil peak_append_singleton peak_cons peak_le_of_all_le run step suf suf_eq_length_iff_all suf_le_length takeWhile_length_le tw_len_eq_iff_all z)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole
open TinylambOpt.ResearchGoals.Compression.Wire













private theorem rev_tw_rev (xs : List Nat) :
    (xs.reverse.takeWhile z).reverse = xs.drop (xs.length - suf xs) := by
  induction xs with
  | nil => simp [suf]
  | cons y ys ih =>
      rw [List.reverse_cons, List.takeWhile_append]
      by_cases h : (ys.reverse.takeWhile z).length = ys.reverse.length
      · rw [if_pos h]
        simp only [List.takeWhile_cons, List.length_reverse]
        rw [List.reverse_append, List.reverse_reverse]
        have hsuf : suf (y :: ys) = ys.length + d y := by
          unfold suf
          rw [List.reverse_cons, List.takeWhile_append, if_pos h]
          by_cases hy : z y <;> simp [hy, d, List.length_reverse, List.takeWhile_cons]
        rw [hsuf]
        by_cases hy : z y <;> simp [hy, d, List.takeWhile_cons]
      · rw [if_neg h]
        rw [ih]
        have hsuf : suf (y :: ys) = suf ys := by
          unfold suf
          rw [List.reverse_cons, List.takeWhile_append, if_neg h]
        rw [hsuf]
        have hle : suf ys ≤ ys.length := suf_le_length ys
        have hidx : (y :: ys).length - suf ys = (ys.length - suf ys) + 1 := by
          simp
          omega
        rw [hidx]
        simp

private theorem all_drop_sub_suf (xs : List Nat) : (xs.drop (xs.length - suf xs)).all z = true := by
  rw [← rev_tw_rev xs]
  rw [List.all_reverse]
  exact List.all_takeWhile

private theorem run_suffix (xs : List Nat) : run xs (xs.length - suf xs) = suf xs := by
  unfold run
  have h := (tw_len_eq_iff_all z (xs.drop (xs.length - suf xs))).mpr (all_drop_sub_suf xs)
  rw [List.length_drop] at h
  have hle := suf_le_length xs
  omega




private theorem suf_le_lz (xs : List Nat) : suf xs ≤ longestZero xs := by
  change suf xs ≤ peak ((List.range (xs.length + 1)).map (run xs))
  apply peak_mem_le
  rw [List.mem_map]
  refine ⟨xs.length - suf xs, ?_, ?_⟩
  · simp [List.mem_range]
    omega
  · exact run_suffix xs



private theorem lz_snoc (a : List Nat) (x : Nat) :
    longestZero (a ++ [x]) = max (longestZero a) (if z x then suf a + 1 else 0) := by
  change peak ((List.range ((a ++ [x]).length + 1)).map (run (a ++ [x]))) =
    max (longestZero a) (if z x then suf a + 1 else 0)
  have hlen : (a ++ [x]).length + 1 = (a.length + 1) + 1 := by simp
  rw [hlen, List.range_succ, List.map_append]
  simp only [List.map_singleton]
  rw [peak_append_singleton]
  have hlast : run (a ++ [x]) (a.length + 1) = 0 := by
    unfold run
    simp
  rw [hlast]
  simp
  apply Nat.le_antisymm
  · apply peak_le_of_all_le
    intro v hv
    rw [List.mem_map] at hv
    obtain ⟨i, hi, rfl⟩ := hv
    rw [List.mem_range] at hi
    have hi' : i ≤ a.length := by omega
    rw [run_append_singleton a x i hi']
    by_cases hall : (a.drop i).all z = true
    · simp [hall]
      have hrun_eq : run a i = a.length - i := by
        unfold run
        have hc := (tw_len_eq_iff_all z (a.drop i)).mpr hall
        rw [hc]
        simp [List.length_drop]
      have hle : a.length - i ≤ suf a := len_sub_le_suf a i hi' hall
      have hslz : suf a ≤ longestZero a := suf_le_lz a
      by_cases hx : z x <;> simp [hx, d] <;> omega
    · simp [hall]
      have hmem : run a i ∈ (List.range (a.length + 1)).map (run a) := by
        rw [List.mem_map]
        exact ⟨i, by simp [List.mem_range, hi], rfl⟩
      have hle : run a i ≤ longestZero a := by
        unfold longestZero
        exact peak_mem_le _ _ hmem
      omega
  · apply Nat.max_le.mpr
    constructor
    · unfold longestZero
      apply peak_map_le
      intro i hi
      rw [List.mem_range] at hi
      have hi' : i ≤ a.length := by omega
      rw [run_append_singleton a x i hi']
      unfold run
      change (List.takeWhile z (List.drop i a)).length ≤
        (List.takeWhile z (List.drop i a)).length + (if (a.drop i).all z then d x else 0)
      by_cases hall : (a.drop i).all z = true
      · simp [hall]
      · simp [hall]
    · by_cases hx : z x
      · have hi : a.length - suf a < a.length + 1 := by omega
        have hmem : suf a + 1 ∈ (List.range (a.length + 1)).map (run (a ++ [x])) := by
          rw [List.mem_map]
          refine ⟨a.length - suf a, by simpa [List.mem_range] using hi, ?_⟩
          rw [run_append_singleton a x (a.length - suf a) (by omega), run_suffix]
          have hall := all_drop_sub_suf a
          simp [hall, hx, d]
        simpa [hx] using (peak_mem_le _ _ hmem)
      · simp [hx]

private theorem ref_snoc (a : List Nat) (x : Nat) :
    agg.reference (a ++ [x]) = step (agg.reference a) x := by
  simp only [agg, step]
  apply Prod.ext
  · simp
  apply Prod.ext
  · change ((a ++ [x]).takeWhile z).length =
      (if (a.takeWhile z).length == a.length then a.length + d x else (a.takeWhile z).length)
    rw [List.takeWhile_append]
    by_cases hp : (a.takeWhile z).length = a.length
    · rw [if_pos hp]
      by_cases hx : z x <;> simp [hp, hx, d, List.takeWhile_cons]
    · rw [if_neg hp]
      simp [hp]
  apply Prod.ext
  · change suf (a ++ [x]) = if z x then suf a + 1 else 0
    exact suf_snoc a x
  · change longestZero (a ++ [x]) = max (longestZero a) (if z x then suf a + 1 else 0)
    exact lz_snoc a x

private theorem join_step_aux (n p l s m q t w : Nat) (hp : p ≤ n) (ht : t ≤ m)
    (hqt : q = m ↔ t = m) (x : Nat) :
    agg.join (n, p, l, s) (step (m, q, t, w) x) =
      step (agg.join (n, p, l, s) (m, q, t, w)) x := by
  by_cases hpEq : p = n
  · by_cases htEq : t = m
    · have hqEq : q = m := hqt.mpr htEq
      by_cases hx : z x <;> simp [agg, step, d, hpEq, htEq, hqEq, hx] <;> omega
    · have hqNe : q ≠ m := by intro hq; exact htEq (hqt.mp hq)
      by_cases hx : z x <;> simp [agg, step, d, hpEq, htEq, hqNe, hx] <;> omega
  · by_cases htEq : t = m
    · have hqEq : q = m := hqt.mpr htEq
      by_cases hx : z x <;> simp [agg, step, d, hpEq, htEq, hqEq, hx] <;> omega
    · have hqNe : q ≠ m := by intro hq; exact htEq (hqt.mp hq)
      by_cases hx : z x <;> simp [agg, step, d, hpEq, htEq, hqNe, hx] <;> omega

private theorem join_step (a b : List Nat) (x : Nat) :
    agg.join (agg.reference a) (step (agg.reference b) x) =
      step (agg.join (agg.reference a) (agg.reference b)) x := by
  have hp : (agg.reference a).2.1 ≤ (agg.reference a).1 := by
    change (a.takeWhile z).length ≤ a.length
    exact takeWhile_length_le z a
  have ht : (agg.reference b).2.2.1 ≤ (agg.reference b).1 := by
    change suf b ≤ b.length
    exact suf_le_length b
  have hqt : (agg.reference b).2.1 = (agg.reference b).1 ↔
      (agg.reference b).2.2.1 = (agg.reference b).1 := by
    change (b.takeWhile z).length = b.length ↔ suf b = b.length
    rw [tw_len_eq_iff_all, suf_eq_length_iff_all]
  exact join_step_aux (agg.reference a).1 (agg.reference a).2.1
    (agg.reference a).2.2.1 (agg.reference a).2.2.2
    (agg.reference b).1 (agg.reference b).2.1 (agg.reference b).2.2.1
    (agg.reference b).2.2.2 hp ht hqt x

private theorem snoc_induction {P : List Nat → Prop} (h0 : P [])
    (hstep : ∀ xs x, P xs → P (xs ++ [x])) : ∀ xs, P xs := by
  intro xs
  have hQ : ∀ ys : List Nat, P ys.reverse := by
    intro ys
    induction ys with
    | nil => exact h0
    | cons y ys ih =>
        rw [List.reverse_cons]
        exact hstep ys.reverse y ih
  simpa using hQ xs.reverse

theorem sound_Stitch : LongestHole.Stitch.Goal := by
  intro a b
  revert a
  apply snoc_induction (P := fun bs =>
    ∀ a, agg.join (agg.reference a) (agg.reference bs) = agg.reference (a ++ bs))
  · intro a
    simp [agg]
    constructor
    · intro h
      omega
    · have hs0 : suf a ≤ longestZero a := suf_le_lz a
      have hs : (a.reverse.takeWhile (fun x => x == 0)).length ≤ longestZero a := by
        change suf a ≤ longestZero a
        exact hs0
      have h0 : longestZero [] = 0 := by simp [longestZero, peak]
      omega
  · intro bs x ih a
    rw [ref_snoc bs x]
    rw [show a ++ (bs ++ [x]) = (a ++ bs) ++ [x] by simp [List.append_assoc]]
    rw [ref_snoc (a ++ bs) x]
    rw [join_step a bs x]
    rw [ih a]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_LongestHole_Stitch
