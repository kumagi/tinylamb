import TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.OuterWeight` — LEFT JOIN contributes one unmatched right placeholder
  or the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (length_filter_eq_sum max_one_eq sum_map_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (contains_eraseDups_eq countP_and_not countP_or_disjoint countP_zipIdx_single count_eq_one_of_mem_nodup count_eraseDups_le_one count_map_fst_eq_countP_fst dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals


/-! ## Generic list lemmas -/












/-! ## DeletedOrdinals bag facts -/






private theorem countP_zipIdx_memD (xs D : List Nat) (k : Nat) (hD : D.Nodup) :
    xs.zipIdx.countP (fun e => (e.1 == k) && D.contains e.2) =
      D.countP (fun i => xs[i]? == some k) := by
  induction D with
  | nil => simp
  | cons i D ih =>
      obtain ⟨hi_not, hDtail⟩ := List.nodup_cons.mp hD
      rw [List.countP_cons]
      rw [show xs.zipIdx.countP (fun e => (e.1 == k) && (i :: D).contains e.2) =
              xs.zipIdx.countP (fun e => (e.1 == k) && (decide (e.2 = i) || D.contains e.2)) by
              apply congrArg (List.countP · xs.zipIdx)
              funext e
              simp]
      rw [countP_or_disjoint xs.zipIdx (fun e => e.1 == k)
          (fun e => decide (e.2 = i)) (fun e => D.contains e.2) (by
            intro e he hboth
            rcases hboth with ⟨h1, h2⟩
            have heqi : e.2 = i := of_decide_eq_true h1
            apply hi_not
            have : e.2 ∈ D := by simpa using h2
            simpa [heqi] using this)]
      rw [countP_zipIdx_single]
      rw [ih hDtail]
      simp
      omega

private theorem count_expand_eq_mass (xs ds : List Nat) (k : Nat) :
    (B.expand (xs, ds)).count k = B.mass (xs, ds) k := by
  change List.count k ((xs.zipIdx.filter (fun e => !(ds.contains e.2))).map Prod.fst) =
    xs.count k - ds.eraseDups.countP (fun i => xs[i]? == some k)
  have hcontains : (xs.zipIdx.filter (fun e => !(ds.contains e.2))) =
      (xs.zipIdx.filter (fun e => !(ds.eraseDups.contains e.2))) := by
    apply List.filter_congr
    intro e he
    rw [contains_eraseDups_eq]
  rw [hcontains]
  rw [count_map_fst_eq_countP_fst]
  rw [List.countP_filter]
  have htotal : xs.count k = xs.zipIdx.countP (fun e => e.1 == k) := by
    calc
      xs.count k = (xs.zipIdx.map Prod.fst).count k := by rw [List.zipIdx_map_fst 0 xs]
      _ = xs.zipIdx.countP (fun e => e.1 == k) := count_map_fst_eq_countP_fst xs.zipIdx k
  have hpart := countP_and_not xs.zipIdx (fun e => e.1 == k)
      (fun e => ds.eraseDups.contains e.2)
  have hB : xs.zipIdx.countP (fun e => (e.1 == k) && ds.eraseDups.contains e.2) =
      ds.eraseDups.countP (fun i => xs[i]? == some k) :=
    countP_zipIdx_memD xs ds.eraseDups k (eraseDups_nodup ds)
  rw [hB, ← htotal] at hpart
  omega

private theorem mass_eq_count (xs ds : List Nat) (k : Nat) :
    B.mass (xs, ds) k = (B.expand (xs, ds)).count k := by
  exact (count_expand_eq_mass xs ds k).symm

private theorem mass_eq_count_pair (p : List Nat × List Nat) (k : Nat) :
    B.mass p k = (B.expand p).count k := by
  rcases p with ⟨xs, ds⟩
  exact mass_eq_count xs ds k


private theorem mass_zero_of_not_mem_expand (xs ds : List Nat) (k : Nat)
    (h : k ∉ B.expand (xs, ds)) : B.mass (xs, ds) k = 0 := by
  rw [mass_eq_count]
  exact List.count_eq_zero.mpr h

private theorem weighted_eq_expand_sum (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted B p f = ((B.expand p).map f).sum := by
  rcases p with ⟨xs, ds⟩
  let m : Nat → Nat := fun k => B.mass (xs, ds) k
  change ((B.keys (xs, ds)).eraseDups.map fun k => m k * f k).sum =
    ((B.expand (xs, ds)).map f).sum
  have hL : ((B.keys (xs, ds)).eraseDups.map fun k => m k * f k).sum =
      ((B.expand (xs, ds)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro x hx hxnot
      have hxnot' : x ∉ B.expand (xs, ds) := by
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
  have hR : ((B.expand (xs, ds)).eraseDups.map fun k => m k * f k).sum =
      ((B.expand (xs, ds)).map f).sum := by
    rw [← dedup_weight_sum f (B.expand (xs, ds))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [mass_eq_count]
  exact hL.trans hR

/-! ## Goal -/

theorem sound_OuterWeight : DeletedOrdinals.OuterWeight.Goal := by
  change outerWeight B
  intro a c
  let xs := B.expand a
  let ys := B.expand c
  have hleft : weighted B a (fun x => max 1 (B.mass c x)) =
      ((xs.map fun x => max 1 (ys.count x)).sum) := by
    rw [weighted_eq_expand_sum]
    change ((xs.map fun x => max 1 (B.mass c x)).sum) =
      ((xs.map fun x => max 1 (ys.count x)).sum)
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [mass_eq_count_pair]
  have hpairs : (pairs xs ys (· == ·)).length = (xs.map fun x => ys.count x).sum := by
    unfold pairs
    rw [List.length_flatMap]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [List.length_map]
    simpa [BEq.comm] using (List.count_eq_length_filter (a := x) (l := ys)).symm
  have hunmatched : (xs.filter fun x => !(ys.contains x)).length =
      (xs.map fun x => if ys.count x = 0 then 1 else 0).sum := by
    rw [length_filter_eq_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    by_cases h : ys.contains x = true
    · have hmem : x ∈ ys := List.contains_iff_mem.mp h
      have hnzero : ys.count x ≠ 0 := by
        intro hz
        exact (List.count_eq_zero.mp hz) hmem
      simp [hnzero, hmem]
    · have hnotmem : x ∉ ys := by
        intro hmem
        exact h (List.contains_iff_mem.mpr hmem)
      have hz : ys.count x = 0 := List.count_eq_zero.mpr hnotmem
      simp [hz, hnotmem]
  have hdecomp : (xs.map fun x => max 1 (ys.count x)).sum =
      (xs.map fun x => ys.count x + if ys.count x = 0 then 1 else 0).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    exact max_one_eq (ys.count x)
  rw [hleft, hdecomp, sum_map_add, ← hpairs, ← hunmatched]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_OuterWeight
