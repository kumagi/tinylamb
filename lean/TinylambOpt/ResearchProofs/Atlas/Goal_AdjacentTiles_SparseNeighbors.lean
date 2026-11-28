import TinylambOpt.ResearchProofs.SharedPairs.Pair_0a812b3806
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AdjacentTiles.SparseNeighbors` — `∀ p rs, let freq := fun q => ((rs.filter (fun r =>
  r.1 == q)).map Prod.snd).sum scan shape p rs = freq ⟨p.x-1,p.y⟩ + freq ⟨p.x+1,p.y⟩
  + freq ⟨p.x,p.y-1⟩ + freq ⟨p.x,p.y+1⟩`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_SparseNeighbors
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0a812b3806.V1 (natAbs_add_one_iff neighbor_ne point_beq_eq point_beq_false_of_ne point_beq_true_iff qualifies_iff sum_filter_map_cons)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles







private theorem row_sparse (p : Point) (r : Point × Int) :
    (if shape.qualifies p r.1 then r.2 else 0) =
      (if r.1 == ⟨p.x - 1, p.y⟩ then r.2 else 0) +
      (if r.1 == ⟨p.x + 1, p.y⟩ then r.2 else 0) +
      (if r.1 == ⟨p.x, p.y - 1⟩ then r.2 else 0) +
      (if r.1 == ⟨p.x, p.y + 1⟩ then r.2 else 0) := by
  rcases r with ⟨v, w⟩
  rcases neighbor_ne p with ⟨n12, n13, n14, n23, n24, n34⟩
  by_cases h1 : v = ⟨p.x - 1, p.y⟩
  · subst v
    have hq : shape.qualifies p ⟨p.x - 1, p.y⟩ = true :=
      (qualifies_iff p _).mpr (Or.inl rfl)
    simp [point_beq_eq, hq, point_beq_false_of_ne n12,
      point_beq_false_of_ne n13, point_beq_false_of_ne n14]
  · have h1f := point_beq_false_of_ne h1
    by_cases h2 : v = ⟨p.x + 1, p.y⟩
    · subst v
      have hq : shape.qualifies p ⟨p.x + 1, p.y⟩ = true :=
        (qualifies_iff p _).mpr (Or.inr (Or.inl rfl))
      simp [point_beq_eq, hq, h1f, point_beq_false_of_ne n23,
        point_beq_false_of_ne n24]
    · have h2f := point_beq_false_of_ne h2
      by_cases h3 : v = ⟨p.x, p.y - 1⟩
      · subst v
        have hq : shape.qualifies p ⟨p.x, p.y - 1⟩ = true :=
          (qualifies_iff p _).mpr (Or.inr (Or.inr (Or.inl rfl)))
        simp [point_beq_eq, hq, h1f, h2f, point_beq_false_of_ne n34]
      · have h3f := point_beq_false_of_ne h3
        by_cases h4 : v = ⟨p.x, p.y + 1⟩
        · subst v
          have hq : shape.qualifies p ⟨p.x, p.y + 1⟩ = true :=
            (qualifies_iff p _).mpr (Or.inr (Or.inr (Or.inr rfl)))
          simp [point_beq_eq, hq, h1f, h2f, h3f]
        · have h4f := point_beq_false_of_ne h4
          have hq : shape.qualifies p v = false := by
            apply Bool.eq_false_of_ne_true
            intro ht
            rcases (qualifies_iff p v).mp ht with h | h | h | h
            · exact h1 h
            · exact h2 h
            · exact h3 h
            · exact h4 h
          simp [hq, h1f, h2f, h3f, h4f]


theorem sound_AdjacentTiles_SparseNeighbors :
    TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles.SparseNeighbors.Goal := by
  intro p rs
  dsimp only
  induction rs with
  | nil => simp [scan]
  | cons r rs ih =>
      simp only [scan] at ih ⊢
      rw [sum_filter_map_cons, sum_filter_map_cons, sum_filter_map_cons,
        sum_filter_map_cons, sum_filter_map_cons, row_sparse]
      omega

-- Alias matching the short `sound_<leaf>` naming convention.
theorem sound_SparseNeighbors : SparseNeighbors.Goal :=
  sound_AdjacentTiles_SparseNeighbors

end TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_SparseNeighbors
