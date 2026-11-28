import TinylambOpt.ResearchProofs.SharedPairs.Pair_40a5199780
import Std
import TinylambOpt.ProposedGoals.DistinctOnTop1

/-!
Proved

- `Goal` — The one-pass top-1 state equals sorting and dropping duplicates, for every
  key including NULL and for tied ORDER BY values.

The reference model is defined in `TinylambOpt.ProposedGoals.DistinctOnTop1`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DistinctOnTop1
open TinylambOpt.ResearchProofs.SharedPairs.Pair_40a5199780.V1 (AccOk IsBest beforeRow_asymm beforeRow_cmp beforeRow_iff beforeRow_irrefl beforeRow_trans foldl_ok leB leB_of_beforeRow leB_total leB_trans pairwise_merge_beforeRow step step_ok zipIdx_index_unique)

open TinylambOpt.ProposedGoals.DistinctOnTop1












private theorem pairwise_ms (rows : List Row) : ∀ l : List (Row × Nat),
    (∀ x ∈ l, x ∈ rows.zipIdx) →
    (l.mergeSort beforeRow).Pairwise (fun a b => leB a b = true)
  | [], hmem => by simp
  | [a], hmem => by simp
  | a :: b :: xs, hmem => by
      rw [List.mergeSort]
      let f := (List.MergeSort.Internal.splitInTwo ⟨a :: b :: xs, rfl⟩).1.1
      let g := (List.MergeSort.Internal.splitInTwo ⟨a :: b :: xs, rfl⟩).2.1
      change ((f.mergeSort beforeRow).merge (g.mergeSort beforeRow) beforeRow).Pairwise
        (fun x y => leB x y = true)
      have hcat : f ++ g = a :: b :: xs := by
        simpa [f, g] using
          (List.MergeSort.Internal.splitInTwo_fst_append_splitInTwo_snd
            (l := ⟨a :: b :: xs, rfl⟩))
      apply pairwise_merge_beforeRow rows
      · intro x hx
        have hx' : x ∈ f := (List.mergeSort_perm f beforeRow).mem_iff.mp hx
        exact hmem x (by rw [← hcat]; simp [hx'])
      · intro x hx
        have hx' : x ∈ g := (List.mergeSort_perm g beforeRow).mem_iff.mp hx
        exact hmem x (by rw [← hcat]; simp [hx'])
      · exact pairwise_ms rows f (by
          intro x hx
          exact hmem x (by rw [← hcat]; simp [hx]))
      · exact pairwise_ms rows g (by
          intro x hx
          exact hmem x (by rw [← hcat]; simp [hx]))
termination_by l => l.length
decreasing_by
  · simp [f]; omega
  · simp [g]; omega






theorem sound_DistinctOnTop1 : TinylambOpt.ProposedGoals.DistinctOnTop1.Goal := by
  intro rows k
  unfold top1Fold sortDedup
  change ((rows.zipIdx.foldl (step k) none).map Prod.fst) =
    (((rows.zipIdx.mergeSort beforeRow).find? (fun ir => keyOf ir.1 == k)).map Prod.fst)
  let sorted := rows.zipIdx.mergeSort beforeRow
  have hperm : sorted.Perm rows.zipIdx := by
    simpa [sorted] using (List.mergeSort_perm rows.zipIdx beforeRow)
  have hsorted : sorted.Pairwise (fun a b => leB a b = true) := by
    simpa [sorted] using (pairwise_ms rows rows.zipIdx (by intro x hx; exact hx))
  have hpref : ∃ t, ([] ++ rows.zipIdx) ++ t = rows.zipIdx := ⟨[], by simp⟩
  have hacc0 : AccOk rows k [] none := by
    left
    constructor
    · rfl
    · intro x hx; simp at hx
  have hres := foldl_ok rows k [] rows.zipIdx none hpref hacc0
  simp only [List.nil_append] at hres
  rcases hres with ⟨hnoneAcc, hnokey⟩ | ⟨m, hmSome, hbest, hmZip⟩
  · have hfind : sorted.find? (fun ir => keyOf ir.1 == k) = none := by
      apply List.find?_eq_none.mpr
      intro x hx hpx
      exact hnokey x (hperm.mem_iff.mp hx) hpx
    simp [sorted, hfind, hnoneAcc]
  · have hmSorted : m ∈ sorted := hperm.mem_iff.mpr hmZip
    have hfind : sorted.find? (fun ir => keyOf ir.1 == k) = some m := by
      cases hfind : sorted.find? (fun ir => keyOf ir.1 == k) with
      | none =>
          have hn := List.find?_eq_none.mp hfind
          exact False.elim (hn m hmSorted hbest.1)
      | some y =>
          rcases List.find?_eq_some_iff_getElem.mp hfind with ⟨hpy, j, hj, hsy, hprior⟩
          rcases List.mem_iff_getElem.mp hmSorted with ⟨i, hi, hsi⟩
          by_cases hij : i = j
          · subst j
            have hyEq : y = m := by rw [← hsy, hsi]
            simpa [hyEq]
          · by_cases hlt : i < j
            · have hpri := hprior i hlt
              rw [hsi] at hpri
              simp [hbest.1] at hpri
            · have hjlt : j < i := by omega
              have hle := hsorted.rel_getElem_of_lt hj hi hjlt
              have hle' : leB y m = true := by simpa [hsy, hsi] using hle
              have hySorted : y ∈ sorted := List.mem_iff_getElem.mpr ⟨j, hj, hsy⟩
              have hyZip : y ∈ rows.zipIdx := hperm.mem_iff.mp hySorted
              rcases hbest.2.2 y hyZip hpy with hmy | hyEq
              · unfold leB at hle'
                simp [hmy] at hle'
              · simpa [hyEq]
    simp [sorted, hfind, hmSome]

end TinylambOpt.ResearchProofs.Atlas.Goal_DistinctOnTop1
