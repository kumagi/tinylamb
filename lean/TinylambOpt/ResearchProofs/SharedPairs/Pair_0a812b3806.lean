import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0a812b3806
open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles

namespace V1
theorem natAbs_add_one_iff (a b : Int) :
    a.natAbs + b.natAbs = 1 ↔
      (a = 0 ∧ b = 1) ∨ (a = 0 ∧ b = -1) ∨
        (a = 1 ∧ b = 0) ∨ (a = -1 ∧ b = 0) := by
  constructor
  · intro h
    have ha : a.natAbs = 0 ∨ a.natAbs = 1 := by omega
    have hb : b.natAbs = 0 ∨ b.natAbs = 1 := by omega
    rcases ha with ha | ha <;> rcases hb with hb | hb
    · simp [Int.natAbs_eq_zero.mp ha, Int.natAbs_eq_zero.mp hb] at h
    · have hb' : b = 1 ∨ b = -1 := by simpa using Int.natAbs_eq_iff.mp hb
      rcases hb' with rfl | rfl <;> simp [Int.natAbs_eq_zero.mp ha] <;> omega
    · have ha' : a = 1 ∨ a = -1 := by simpa using Int.natAbs_eq_iff.mp ha
      rcases ha' with rfl | rfl <;> simp [Int.natAbs_eq_zero.mp hb] <;> omega
    · have ha' : a = 1 ∨ a = -1 := by simpa using Int.natAbs_eq_iff.mp ha
      have hb' : b = 1 ∨ b = -1 := by simpa using Int.natAbs_eq_iff.mp hb
      omega
  · rintro (⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩ | ⟨rfl, rfl⟩) <;> decide

theorem qualifies_iff (p v : Point) :
    shape.qualifies p v = true ↔
      v = ⟨p.x - 1, p.y⟩ ∨ v = ⟨p.x + 1, p.y⟩ ∨
        v = ⟨p.x, p.y - 1⟩ ∨ v = ⟨p.x, p.y + 1⟩ := by
  simp only [shape, beq_iff_eq, natAbs_add_one_iff]
  constructor
  · cases v with
    | mk vx vy =>
      rintro (⟨hx, hy⟩ | ⟨hx, hy⟩ | ⟨hx, hy⟩ | ⟨hx, hy⟩)
      all_goals dsimp at hx hy
      · right; right; right
        simp only [Point.mk.injEq]
        constructor <;> omega
      · right; right; left
        simp only [Point.mk.injEq]
        constructor <;> omega
      · right; left
        simp only [Point.mk.injEq]
        constructor <;> omega
      · left
        simp only [Point.mk.injEq]
        constructor <;> omega
  · rintro (rfl | rfl | rfl | rfl) <;> grind

theorem point_beq_eq (a b : Point) :
    (a == b) = decide (a.x = b.x ∧ a.y = b.y) := by
  cases a
  cases b
  rfl

theorem point_beq_true_iff (a b : Point) : (a == b) = true ↔ a = b := by
  rw [point_beq_eq, decide_eq_true_eq]
  cases a
  cases b
  simp only [Point.mk.injEq]

theorem point_beq_false_of_ne {a b : Point} (h : a ≠ b) : (a == b) = false := by
  apply Bool.eq_false_of_ne_true
  intro hb
  exact h (point_beq_true_iff a b |>.mp hb)

theorem neighbor_ne (p : Point) :
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x + 1, p.y⟩ ∧
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x, p.y - 1⟩ ∧
    (⟨p.x - 1, p.y⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ ∧
    (⟨p.x + 1, p.y⟩ : Point) ≠ ⟨p.x, p.y - 1⟩ ∧
    (⟨p.x + 1, p.y⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ ∧
    (⟨p.x, p.y - 1⟩ : Point) ≠ ⟨p.x, p.y + 1⟩ := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> intro h <;>
    simp only [Point.mk.injEq] at h <;> omega

theorem sum_filter_map_cons (r : Point × Int) (rs : Rows)
    (f : Point × Int → Bool) (g : Point × Int → Int) :
    (((r :: rs).filter f).map g).sum =
      (if f r then g r else 0) + ((rs.filter f).map g).sum := by
  by_cases h : f r = true <;> simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0a812b3806
