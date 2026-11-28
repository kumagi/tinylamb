import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d1368a15d3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5e805c5e56

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `ExceptionOverlay.SelfPairs` — Count unordered equal-key pairs without materializing
  a self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_ExceptionOverlay_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5e805c5e56.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3.V1 (left_cons pairs_generic sum_eq_of_mem_or_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d1368a15d3.V1 (countP_split count_map_eq_countP_map lookup_isSome_iff_mem_fst nodup_filter_bool)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (count_eraseDups_le_one)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (comb_succ comb_zero count_eq_one_of_mem_nodup eraseDups_nodup pairCount pairCount_cons sum_eq_of_nodup_mem sum_map_congr sum_map_eq_update sum_map_filter_eq zipIdx_offset)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay


/-! ## Generic list lemmas -/









/-! ## Arithmetic on `comb` -/



/-! ## The generic pair-count identity -/






/-! ## ExceptionOverlay bag facts -/



private theorem option_getD_beq_some_of_isSome (o : Option Nat) (d k : Nat)
    (ho : o.isSome = true) : (o.getD d == k) = true ↔ (o == some k) = true := by
  cases o with
  | none => simp at ho
  | some v => simp

private theorem option_getD_beq_default_of_not_isSome (o : Option Nat) (d k : Nat)
    (ho : o.isSome = false) : (o.getD d == k) = true ↔ (d == k) = true := by
  cases o with
  | none => simp
  | some v => simp at ho



private theorem good_perm_ps (n : Nat) (es : List (Nat × Nat)) :
    ((List.range n).filter (fun i => (es.lookup i).isSome)).Perm
      (((es.map Prod.fst).eraseDups.filter (fun i => i < n))) := by
  let good := (List.range n).filter (fun i => (es.lookup i).isSome)
  let ps := (es.map Prod.fst).eraseDups.filter (fun i => i < n)
  have hgoodnd : good.Nodup := nodup_filter_bool _ _ List.nodup_range
  have hpsnd : ps.Nodup := nodup_filter_bool _ _ (eraseDups_nodup _)
  have hmem : ∀ i, i ∈ good ↔ i ∈ ps := by
    intro i
    simp only [good, ps, List.mem_filter, List.mem_range, List.mem_eraseDups]
    rw [lookup_isSome_iff_mem_fst]
    constructor
    · rintro ⟨hi, him⟩
      exact ⟨him, by simpa using hi⟩
    · rintro ⟨him, hi⟩
      exact ⟨by simpa using hi, him⟩
  apply List.perm_iff_count.mpr
  intro i
  by_cases hi : i ∈ good
  · have hips : i ∈ ps := (hmem i).mp hi
    rw [count_eq_one_of_mem_nodup hgoodnd hi, count_eq_one_of_mem_nodup hpsnd hips]
  · have hips : i ∉ ps := by intro h; exact hi ((hmem i).mpr h)
    rw [List.count_eq_zero.mpr hi, List.count_eq_zero.mpr hips]

private theorem mass_eq_count (n d : Nat) (es : List (Nat × Nat)) (k : Nat) :
    B.mass (n, d, es) k = (B.expand (n, d, es)).count k := by
  unfold B bag
  dsimp only
  rw [count_map_eq_countP_map]
  let ps := (es.map Prod.fst).eraseDups.filter (fun i => i < n)
  let good := (List.range n).filter (fun i => (es.lookup i).isSome)
  let bad := (List.range n).filter (fun i => !(es.lookup i).isSome)
  have hperm : good.Perm ps := good_perm_ps n es
  have hsplit := countP_split (List.range n) (fun i => (es.lookup i).getD d == k)
      (fun i => (es.lookup i).isSome)
  have hgood : good.countP (fun i => (es.lookup i).getD d == k) =
      ps.countP (fun i => es.lookup i == some k) := by
    rw [List.Perm.countP_eq (fun i => (es.lookup i).getD d == k) hperm]
    apply List.countP_congr
    intro i hi
    have himap : i ∈ es.map Prod.fst := by
      have hi' : i ∈ (es.map Prod.fst).eraseDups := (List.mem_filter.mp hi).1
      exact (List.mem_eraseDups.mp hi')
    have hisome : (es.lookup i).isSome = true := (lookup_isSome_iff_mem_fst es i).mpr himap
    exact option_getD_beq_some_of_isSome (es.lookup i) d k hisome
  have hbad : bad.countP (fun i => (es.lookup i).getD d == k) =
      (if k == d then bad.length else 0) := by
    have hcong : bad.countP (fun i => (es.lookup i).getD d == k) =
        bad.countP (fun i => d == k) := by
      apply List.countP_congr
      intro i hi
      have hnot : (es.lookup i).isSome = false := by
        have ht := (List.mem_filter.mp hi).2
        revert ht
        cases (es.lookup i).isSome <;> simp
      exact option_getD_beq_default_of_not_isSome (es.lookup i) d k hnot
    rw [hcong]
    by_cases hkd : k == d
    · have hkdeq : k = d := beq_iff_eq.mp hkd
      subst k
      simp
    · have hdkfalse : (d == k) = false := by
        apply Bool.eq_false_of_ne_true
        intro h
        exact hkd (beq_iff_eq.mpr (beq_iff_eq.mp h).symm)
      simp [hdkfalse, hkd]
  have hlen_split := countP_split (List.range n) (fun _ : Nat => true)
      (fun i => (es.lookup i).isSome)
  have hlen_eq : n = good.length + bad.length := by
    simpa [good, bad] using hlen_split
  have hbadlen : bad.length = n - ps.length := by
    have hlenp := hperm.length_eq
    omega
  rw [hsplit, hgood, hbad]
  by_cases hkd : k == d
  · have hkdeq : k = d := beq_iff_eq.mp hkd
    subst k
    simp [ps, hbadlen]
    omega
  · simp [ps, hkd]


/-! ## Goal -/

theorem sound_SelfPairs : SelfPairs.Goal := by
  intro p
  rcases p with ⟨n, d, es⟩
  have hmass : ∀ k, B.mass (n, d, es) k = (B.expand (n, d, es)).count k := by
    intro k
    exact mass_eq_count n d es k
  have hgeneric := pairs_generic (B.expand (n, d, es))
  have hlive : (((live B (n, d, es)).map fun k => comb (B.mass (n, d, es) k)).sum) =
      (((B.keys (n, d, es)).eraseDups.map fun k => comb (B.mass (n, d, es) k)).sum) := by
    unfold live
    symm
    apply sum_map_filter_eq
    intro k hk hp
    have hzero : B.mass (n, d, es) k = 0 := by
      by_cases hpos : 0 < B.mass (n, d, es) k
      · have ht : decide (0 < B.mass (n, d, es) k) = true := by simp [hpos]
        simp [ht] at hp
      · omega
    rw [hzero, comb_zero]
  have hkeys : (((B.keys (n, d, es)).eraseDups.map fun k => comb (B.mass (n, d, es) k)).sum) =
      (((B.expand (n, d, es)).eraseDups.map fun k => comb ((B.expand (n, d, es)).count k)).sum) := by
    have hm : (((B.keys (n, d, es)).eraseDups.map fun k => comb (B.mass (n, d, es) k)).sum) =
        (((B.keys (n, d, es)).eraseDups.map fun k => comb ((B.expand (n, d, es)).count k)).sum) := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro k hk
      rw [hmass]
    rw [hm]
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro q hq hqnot
      have hqnot' : q ∉ B.expand (n, d, es) := by
        intro hqe
        exact hqnot (by rw [List.mem_eraseDups]; exact hqe)
      simp [List.count_eq_zero.mpr hqnot', comb_zero]
    · intro q hq hqnot
      exfalso
      apply hqnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand n d es q (List.mem_eraseDups.mp hq)
  change ((live B (n, d, es)).map (fun k => comb (B.mass (n, d, es) k))).sum =
    pairCount (B.expand (n, d, es))
  rw [hlive, hkeys, hgeneric]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_ExceptionOverlay_SelfPairs
