import TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8
import TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory

/-!
Index reads across version changes must still observe the keys appropriate to the SQL
snapshot.

Proved

- `SplitRange` — Split a scan into half-open intervals with no blind spot at the pivot.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_SplitRange
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8ea025a5f8.V1 (impossibleTouch le_maxList_of_mem le_max_of_mem maxList maxList_append maxList_eq noTouch ts_le_latest)

open TinylambOpt.ResearchGoals.EngineBoundaries.IndexHistory









theorem sound : SplitRange.Goal := by
  intro q mid cs hlo hhi
  have hc : ∀ c, touches q c =
      (touches {q with hi := mid} c || touches {q with lo := mid} c) := by
    intro c
    apply Bool.eq_iff_iff.mpr
    constructor
    · intro ht
      simp only [touches, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at ht ⊢
      by_cases hm : c.key < mid
      · exact Or.inl ⟨⟨⟨ht.1.1.1, by omega⟩, hm⟩, ht.2⟩
      · exact Or.inr ⟨⟨⟨ht.1.1.1, by omega⟩, by omega⟩, ht.2⟩
    · intro ht
      simp only [touches, Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq] at ht ⊢
      rcases ht with ht | ht
      · exact ⟨⟨⟨ht.1.1.1, by omega⟩, by omega⟩, ht.2⟩
      · exact ⟨⟨⟨ht.1.1.1, by omega⟩, by omega⟩, ht.2⟩
  induction cs with
  | nil => rfl
  | cons c cs ih =>
      change (touches q c || cs.any (touches q)) =
        (touches {q with hi := mid} c || cs.any (touches {q with hi := mid}) ||
          (touches {q with lo := mid} c || cs.any (touches {q with lo := mid})))
      change cs.any (touches q) = _ at ih
      simp only [exact, hc c, ih, List.any_cons]
      apply Bool.eq_iff_iff.mpr
      constructor
      · intro h
        simp only [Bool.or_eq_true] at h ⊢
        rcases h with (hA | hB) | (hC | hD)
        · exact Or.inl (Or.inl hA)
        · exact Or.inr (Or.inl hB)
        · exact Or.inl (Or.inr hC)
        · exact Or.inr (Or.inr hD)
      · intro h
        simp only [Bool.or_eq_true] at h ⊢
        rcases h with (hA | hC) | (hB | hD)
        · exact Or.inl (Or.inl hA)
        · exact Or.inr (Or.inl hC)
        · exact Or.inl (Or.inr hB)
        · exact Or.inr (Or.inr hD)

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_IndexHistory_SplitRange
