import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AlignedWeek.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b p
  (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73.V1 (cornerMass cornerMass_box corners_cons inBox indexed_cons prefixIndex_of_weight prefixMass_cons scan_cons stencilWeight sum_map_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AlignedWeek











/-- The single aligned-week box covers exactly the rows with the same floor buckets. -/
private theorem inBox_aligned (p v : Point) :
    inBox (box (7*(p.x/7)) (7*(p.x/7)+7) (10*(p.y/10)) (10*(p.y/10)+10)) v =
      shape.qualifies p v := by
  apply Bool.eq_iff_iff.mpr
  simp only [inBox, box, shape]
  constructor
  · intro h
    simp only [Bool.and_eq_true] at h
    rcases h with ⟨⟨⟨hx1, hx2⟩, hy1⟩, hy2⟩
    have hx1' : 7 * (p.x / 7) ≤ v.x := of_decide_eq_true hx1
    have hx2' : v.x < 7 * (p.x / 7) + 7 := of_decide_eq_true hx2
    have hy1' : 10 * (p.y / 10) ≤ v.y := of_decide_eq_true hy1
    have hy2' : v.y < 10 * (p.y / 10) + 10 := of_decide_eq_true hy2
    simp
    constructor
    · rw [Int.ediv_eq_iff_of_pos (by decide : (0 : Int) < 7)]
      omega
    · rw [Int.ediv_eq_iff_of_pos (by decide : (0 : Int) < 10)]
      omega
  · intro h
    simp at h
    rcases h with ⟨hx, hy⟩
    rw [Int.ediv_eq_iff_of_pos (by decide : (0 : Int) < 7)] at hx
    rw [Int.ediv_eq_iff_of_pos (by decide : (0 : Int) < 10)] at hy
    have hx1 : 7 * (p.x / 7) ≤ v.x := by omega
    have hx2 : v.x < 7 * (p.x / 7) + 7 := by omega
    have hy1 : 10 * (p.y / 10) ≤ v.y := by omega
    have hy2 : v.y < 10 * (p.y / 10) + 10 := by omega
    simp [hx1, hx2, hy1, hy2]

private theorem stencil_id (b : Int) (p v : Point) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  unfold stencilWeight
  rw [show shape.stencil b p =
      [box (7*(p.x/7)) (7*(p.x/7)+7) (10*(p.y/10)) (10*(p.y/10)+10)] by rfl]
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  rw [inBox_aligned]
  simp [box]

theorem sound_AlignedWeek_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  exact prefixIndex_of_weight shape b p rs (fun r hr => stencil_id b p r.1)

end TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_PrefixIndex
