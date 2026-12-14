import TinylambOpt.Algebra.KeyGrouping
import TinylambOpt.Algebra.NullableSum

/-! Single-key ROLLUP with COUNT(*) and nullable exact SUM. Distinguish a
detail group whose SQL key is NULL from the synthetic NULL on a subtotal.
The group-level tag is preserved until GROUPING and HAVING have run. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchGoals.QueryRewrites (nsum forKey)

abbrev Key := Option Nat
abbrev Input := List (Key × Option Int)
structure Out where
  rolled : Bool
  key : Key
  count : Nat
  total : Option Int
  deriving DecidableEq, Repr
def detail (rs : Input) (k : Key) : Out :=
  let vs := forKey rs k
  ⟨false,k,vs.length,nsum vs⟩
def grand (rs : Input) : Out := ⟨true,none,rs.length,nsum (rs.map Prod.snd)⟩
def rollup (rs : Input) := (rs.map Prod.fst).eraseDups.map (detail rs) ++ [grand rs]

/-- An empty completed join still emits one row for the empty grouping set; HAVING runs on that row. -/
def EmptyJoinRollupHaving.Goal : Prop := ∀ (having : Out → Bool),
  (rollup []).filter having = if having ⟨true,none,0,none⟩ then [⟨true,none,0,none⟩] else []

/-- Projected NULLs from real input and from rollup may occur twice; GROUPING must distinguish them. -/
def NullDetailAndSubtotalDistinct.Goal : Prop := ∀ rs, none ∈ rs.map Prod.fst →
  ((rollup rs).filter (fun r => r.key.isNone)).map Out.rolled = [false,true]

/-- All-NULL measures give a nonzero COUNT(*) and a NULL SUM; empty partials cannot be counted as rows. -/
def AllNullMeasuresRetainGroupMultiplicity.Goal : Prop := ∀ rs k, (forKey rs k).all Option.isNone →
  (detail rs k).total = none ∧ (detail rs k).count = (rs.map Prod.fst).count k

/-- Combining partial grand totals handles empty and all-NULL partitions without synthesizing a zero SUM. -/
def GrandTotalAcrossSpillPartitions.Goal : Prop := ∀ (parts : List Input),
  grand parts.flatten = ⟨true,none,(parts.map (fun p => (grand p).count)).sum,
    nsum (parts.map (fun p => (grand p).total))⟩

/-- The full set of detail groups accounts for the exact bag counted by the subtotal, including NULL keys. -/
def DetailCountsAgreeWithSubtotal.Goal : Prop := ∀ rs,
  (((rollup rs).filter (fun r => !r.rolled)).map Out.count).sum = (grand rs).count

/-- Applying a HAVING predicate to the final aggregate preserves each qualifying grouping set separately. -/
def HavingDoesNotCoalesceNullGroups.Goal : Prop := ∀ rs (pass : Out → Bool),
  (((rollup rs).filter pass).countP (fun r => r.key.isNone)) =
    (if none ∈ rs.map Prod.fst ∧ pass (detail rs none) then 1 else 0) + (if pass (grand rs) then 1 else 0)

end TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutputCommon
open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping (nodup_eraseDups)

theorem detail_key_isNone (rs : Input) (k : Key) :
    (detail rs k).key.isNone = true ↔ k = none := by
  cases k <;> simp [detail]

theorem filter_detail_keys_none (rs : Input) (keys : List Key)
    (hnd : keys.Nodup) (hmem : none ∈ keys) :
    (keys.map (fun k => detail rs k)).filter (fun r => r.key.isNone) = [detail rs none] := by
  induction keys with
  | nil => simp at hmem
  | cons k ks ih =>
      cases hnd with
      | cons hnot hndks =>
        by_cases hk : k = none
        · subst k
          have hnotmem : ∀ k' ∈ ks, k' ≠ none := by
            intro k' hk' hk'eq
            exact hnot k' hk' hk'eq.symm
          have htail : (ks.map (fun k => detail rs k)).filter (fun r => r.key.isNone) = [] := by
            apply List.eq_nil_iff_forall_not_mem.mpr
            intro r hr
            rcases List.mem_filter.mp hr with ⟨hr1, hr2⟩
            rcases List.mem_map.mp hr1 with ⟨k', hk'mem, rfl⟩
            have hk'eq : k' = none := (detail_key_isNone rs k').mp hr2
            exact (hnotmem k' hk'mem) hk'eq
          simp [detail]
          exact hnotmem
        · have hmemks : none ∈ ks := by
            rcases List.mem_cons.mp hmem with h | h
            · exact (hk h.symm).elim
            · exact h
          have hhead : (detail rs k).key.isNone = false := by
            cases k with
            | none => exact (hk rfl).elim
            | some n => simp [detail]
          simp [hhead, ih hndks hmemks]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutputCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_AllNullMeasuresRetainGroupMultiplicity

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchGoals.QueryRewrites (nsum forKey)

private theorem nsum_all_none (xs : List (Option Int)) (h : xs.all Option.isNone = true) :
    nsum xs = none := by
  induction xs with
  | nil => simp [nsum]
  | cons x xs ih =>
      have hx : x = none := by
        have := (List.all_eq_true.mp h) x (by simp)
        simpa using this
      have hxs : xs.all Option.isNone = true := by
        apply List.all_eq_true.mpr
        intro y hy
        have hy' := (List.all_eq_true.mp h) y (by simp [hy])
        simpa using hy'
      rw [show nsum (x :: xs) = nsum xs by simp [nsum, hx]]
      exact ih hxs

private theorem forKey_length_eq_count (rs : Input) (k : Key) :
    (forKey rs k).length = (rs.map Prod.fst).count k := by
  rw [List.count_eq_length_filter]
  induction rs with
  | nil => rfl
  | cons r rs ih =>
      simp [forKey] at ih
      by_cases h : r.fst == k <;> simp [forKey, h, ih]

theorem sound : AllNullMeasuresRetainGroupMultiplicity.Goal := by
  intro rs k h
  constructor
  · simpa [detail] using nsum_all_none (forKey rs k) h
  · simp [detail, forKey_length_eq_count]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_AllNullMeasuresRetainGroupMultiplicity

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_DetailCountsAgreeWithSubtotal

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchGoals.QueryRewrites (forKey)
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping (forKey_filter_perm)

private theorem filter_true {α : Type} : ∀ l : List α, l.filter (fun _ => true) = l
  | [] => rfl
  | a :: l => by simp [filter_true l]

theorem sound : DetailCountsAgreeWithSubtotal.Goal := by
  intro rs
  have hperm := forKey_filter_perm (p := fun _ : Key => true) rs
  rw [filter_true, filter_true] at hperm
  have hlen := hperm.length_eq
  simp only [List.length_map] at hlen
  have hsum : ((rs.map Prod.fst).eraseDups.map (fun k => (forKey rs k).length)).sum = rs.length := by
    simpa [List.length_flatMap] using hlen.symm
  have hfilt : (List.map (detail rs) (rs.map Prod.fst).eraseDups).filter
      (fun r => !r.rolled) = List.map (detail rs) (rs.map Prod.fst).eraseDups := by
    induction (rs.map Prod.fst).eraseDups with
    | nil => rfl
    | cons k ks ih => cases k <;> simp [detail, ih]
  have hcomp : List.map (Out.count ∘ detail rs) (rs.map Prod.fst).eraseDups =
      List.map (fun k => (forKey rs k).length) (rs.map Prod.fst).eraseDups := by
    induction (rs.map Prod.fst).eraseDups with
    | nil => rfl
    | cons k ks ih => simp [detail, ih]
  simp [rollup, hfilt, grand, hcomp, hsum]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_DetailCountsAgreeWithSubtotal

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_EmptyJoinRollupHaving

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchGoals.QueryRewrites (nsum)

theorem sound : EmptyJoinRollupHaving.Goal := by
  intro having
  by_cases h : having ⟨true, none, 0, none⟩ <;> simp [rollup, grand, nsum, h]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_EmptyJoinRollupHaving

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_GrandTotalAcrossSpillPartitions

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchGoals.QueryRewrites (nsum)
open TinylambOpt.ResearchProofs.QueryRewrites.NullableSum (nsum_map_nsum)

theorem sound : GrandTotalAcrossSpillPartitions.Goal := by
  intro parts
  have hmap : (parts.flatten.map Prod.snd) = (parts.map (fun p => p.map Prod.snd)).flatten := by
    induction parts with
    | nil => rfl
    | cons p ps ih => simp [ih]
  simp [grand, List.length_flatten, hmap]
  rw [← nsum_map_nsum]
  have hcomp : List.map nsum (List.map (fun p => p.map Prod.snd) parts) =
      List.map (fun p => nsum (p.map Prod.snd)) parts := by
    rw [List.map_map]
    rfl
  rw [hcomp]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_GrandTotalAcrossSpillPartitions

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_HavingDoesNotCoalesceNullGroups
open TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutputCommon (detail_key_isNone filter_detail_keys_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping (nodup_eraseDups)



private theorem filter_comm (rs : Input) (pass : Out → Bool) :
    ((rollup rs).filter pass).filter (fun r => r.key.isNone) =
        ((rollup rs).filter (fun r => r.key.isNone)).filter pass := by
  rw [List.filter_filter, List.filter_filter]
  congr 1
  funext r
  cases pass r <;> simp

theorem sound : HavingDoesNotCoalesceNullGroups.Goal := by
  intro rs pass
  by_cases hmem : none ∈ rs.map Prod.fst
  · have hkeysmem : none ∈ (rs.map Prod.fst).eraseDups := by simpa using hmem
    have hfilt := filter_detail_keys_none rs ((rs.map Prod.fst).eraseDups)
        (nodup_eraseDups _) hkeysmem
    have hfiltered : (rollup rs).filter (fun r => r.key.isNone) = [detail rs none, grand rs] := by
      simp [rollup, hfilt, grand, detail]
    rw [List.countP_eq_length_filter, filter_comm, hfiltered]
    by_cases hd : pass (detail rs none) <;> by_cases hg : pass (grand rs) <;> simp [hd, hg, hmem]
  · have hkeysmem : none ∉ (rs.map Prod.fst).eraseDups := by simpa using hmem
    have hfilt : ((rs.map Prod.fst).eraseDups.map (fun k => detail rs k)).filter
        (fun r => r.key.isNone) = [] := by
      apply List.eq_nil_iff_forall_not_mem.mpr
      intro r hr
      rcases List.mem_filter.mp hr with ⟨hr1, hr2⟩
      rcases List.mem_map.mp hr1 with ⟨k', hk'mem, rfl⟩
      have hk'eq : k' = none := (detail_key_isNone rs k').mp hr2
      exact hkeysmem (by simpa [hk'eq] using hk'mem)
    have hfiltered : (rollup rs).filter (fun r => r.key.isNone) = [grand rs] := by
      simp [rollup, hfilt, grand]
    rw [List.countP_eq_length_filter, filter_comm, hfiltered]
    by_cases hg : pass (grand rs) <;> simp [hg, hmem]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_HavingDoesNotCoalesceNullGroups

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_NullDetailAndSubtotalDistinct
open TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutputCommon (detail_key_isNone filter_detail_keys_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping (nodup_eraseDups)



theorem sound : NullDetailAndSubtotalDistinct.Goal := by
  intro rs hmem
  have hkeysmem : none ∈ (rs.map Prod.fst).eraseDups := by simpa using hmem
  have hfilt := filter_detail_keys_none rs ((rs.map Prod.fst).eraseDups)
      (nodup_eraseDups _) hkeysmem
  simp [rollup, hfilt, grand, detail]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_NullDetailAndSubtotalDistinct
