import TinylambOpt.ResearchProofs.SharedPairs.Pair_56e1cc96cf
import TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation

/-!
# NameDayBitmapTriplePopulation

Within a canonical name group and a bounded date dictionary, counting
dictionary positions that are present in all three day masks equals the
distinct intersection cardinality of the corresponding membership lists.
This justifies replacing repeated membership tests over a bounded
dictionary with a single bitmap/popcount-style intersection.
-/

namespace Nov26.Proof_SparseSetAndWindowEvaluation_NameDayBitmapTriplePopulation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_56e1cc96cf.V1 (eraseDups_filter_eq)

open TinylambOpt.ResearchGoals.QueryRewrites
open TinylambOpt.ResearchGoals.QueryRewrites.SparseSetAndWindowEvaluation.NameDayBitmapTriplePopulation

private theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) : l.eraseDups.Nodup := by
  match l with
  | [] => simp [List.eraseDups_nil]
  | a :: as =>
      rw [List.eraseDups_cons]
      simp only [List.nodup_cons]
      refine ⟨?_, nodup_eraseDups _⟩
      intro ha
      have hmem : a ∈ List.filter (fun b => !b == a) as := List.mem_eraseDups.mp ha
      have hb := (List.mem_filter.mp hmem).2
      simp at hb
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)


private theorem members_members {s c w : List Nat} :
    members (members s c) w = s.eraseDups.filter (fun d => c.contains d && w.contains d) := by
  unfold members
  rw [eraseDups_filter_eq _ _ (nodup_eraseDups s), List.filter_filter]
  congr 1
  funext d
  cases c.contains d <;> cases w.contains d <;> simp

theorem sound : Goal := by
  intro s c w n hs
  rw [members_members]
  unfold countWhere
  apply List.Perm.length_eq
  refine (List.perm_ext_iff_of_nodup ?_ ?_).mpr ?_
  · exact (List.nodup_range).filter _
  · exact (nodup_eraseDups s).filter _
  · intro d
    simp only [List.mem_filter, List.mem_range, List.mem_eraseDups, Bool.and_eq_true, List.contains_iff_mem]
    constructor
    · rintro ⟨hdr, ⟨hsd, hcd⟩, hwd⟩
      exact ⟨hsd, hcd, hwd⟩
    · rintro ⟨hds, hcd, hwd⟩
      exact ⟨hs d hds, ⟨hds, hcd⟩, hwd⟩

#print axioms sound

end Nov26.Proof_SparseSetAndWindowEvaluation_NameDayBitmapTriplePopulation
