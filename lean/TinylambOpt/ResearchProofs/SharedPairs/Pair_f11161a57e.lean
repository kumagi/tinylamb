import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e
open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles

namespace V1
theorem natAbs_eq_one_iff (d : Int) : d.natAbs = 1 ↔ d = 1 ∨ d = -1 := by
  rw [Int.natAbs_eq_iff]
  constructor <;> intro h <;> omega

theorem natAbs_eq_zero_iff (d : Int) : d.natAbs = 0 ↔ d = 0 := by
  rw [Int.natAbs_eq_iff]
  omega

theorem qual_iff (p v : Point) :
    shape.qualifies p v = true ↔
      (v.x = p.x - 1 ∧ v.y = p.y) ∨
      (v.x = p.x + 1 ∧ v.y = p.y) ∨
      (v.x = p.x ∧ v.y = p.y - 1) ∨
      (v.x = p.x ∧ v.y = p.y + 1) := by
  unfold shape
  constructor
  · intro h
    have hs : (v.x - p.x).natAbs + (v.y - p.y).natAbs = 1 := by
      simpa using h
    have hsplit :
        ((v.x - p.x).natAbs = 0 ∧ (v.y - p.y).natAbs = 1) ∨
        ((v.x - p.x).natAbs = 1 ∧ (v.y - p.y).natAbs = 0) := by
      omega
    rcases hsplit with ⟨hx0, hy1⟩ | ⟨hx1, hy0⟩
    · have hx : v.x = p.x := by
        have hx' : v.x - p.x = 0 := (natAbs_eq_zero_iff (v.x - p.x)).mp hx0
        omega
      have hy : v.y = p.y - 1 ∨ v.y = p.y + 1 := by
        have hy' : v.y - p.y = 1 ∨ v.y - p.y = -1 :=
          (natAbs_eq_one_iff (v.y - p.y)).mp hy1
        omega
      rcases hy with hy | hy
      · exact Or.inr (Or.inr (Or.inl ⟨hx, hy⟩))
      · exact Or.inr (Or.inr (Or.inr ⟨hx, hy⟩))
    · have hy : v.y = p.y := by
        have hy' : v.y - p.y = 0 := (natAbs_eq_zero_iff (v.y - p.y)).mp hy0
        omega
      have hx : v.x = p.x - 1 ∨ v.x = p.x + 1 := by
        have hx' : v.x - p.x = 1 ∨ v.x - p.x = -1 :=
          (natAbs_eq_one_iff (v.x - p.x)).mp hx1
        omega
      rcases hx with hx | hx
      · exact Or.inl ⟨hx, hy⟩
      · exact Or.inr (Or.inl ⟨hx, hy⟩)
  · intro h
    rcases h with ⟨hx, hy⟩ | ⟨hx, hy⟩ | ⟨hx, hy⟩ | ⟨hx, hy⟩ <;>
      simp [hx, hy] <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e
