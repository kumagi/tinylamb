import TinylambOpt.ResearchProofs.SharedPairs.Pair_1709cb9b95
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `StaggeredHandoff.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape
  b p (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_StaggeredHandoff_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1709cb9b95.V1 (prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (prefixMass_cons sum_filter_eq_sum_if)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (boxIn)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.StaggeredHandoff





private theorem filter_nil_of_forall_not {α : Type} (l : List α) (f : α → Bool)
    (h : ∀ a ∈ l, ¬ f a = true) : l.filter f = [] := by
  induction l with
  | nil => rfl
  | cons a as ih =>
    have ha : ¬ f a = true := h a List.mem_cons_self
    have has : ∀ b ∈ as, ¬ f b = true := fun b hb => h b (List.mem_cons_of_mem a hb)
    simp [ha, ih has]

theorem sound_StaggeredHandoff_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  unfold indexed scan
  rw [show shape.stencil b p = [box (p.x + 1) p.y (p.y + 1) (b + 1)] by rfl]
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  change corners (box (p.x + 1) p.y (p.y + 1) (b + 1)) (prefixMass rs) =
    ((rs.filter (fun r => shape.qualifies p r.1)).map Prod.snd).sum
  unfold corners
  split
  · rename_i hcond
    have hcbool := hcond
    simp only [Bool.and_eq_true] at hcbool
    have hc : (box (p.x + 1) p.y (p.y + 1) (b + 1)).x0 <
          (box (p.x + 1) p.y (p.y + 1) (b + 1)).x1 ∧
        (box (p.x + 1) p.y (p.y + 1) (b + 1)).y0 <
          (box (p.x + 1) p.y (p.y + 1) (b + 1)).y1 :=
      ⟨of_decide_eq_true hcbool.1, of_decide_eq_true hcbool.2⟩
    have hv' : p.x + 1 < p.y ∧ p.y + 1 < b + 1 := by
      simpa only [box] using hc
    simp only [box, Int.one_mul]
    rw [prefixMass_box rs (p.x + 1) p.y (p.y + 1) (b + 1) hv'.1 hv'.2]
    congr 1
    apply congrArg (List.map Prod.snd)
    apply List.filter_congr
    intro r hr
    have hbr := hb r hr
    simp [bounded] at hbr
    apply Bool.eq_iff_iff.mpr
    simp [boxIn, box, shape]
    constructor
    · intro h
      have hp := of_decide_eq_true h
      omega
    · intro h
      apply decide_eq_true
      omega
  · rename_i hcond
    have hv' : ¬ (p.x + 1 < p.y ∧ p.y + 1 < b + 1) := by
      intro hh
      apply hcond
      simp only [box, Bool.and_eq_true]
      exact ⟨decide_eq_true hh.1, decide_eq_true hh.2⟩
    have hn : (rs.filter (fun r => shape.qualifies p r.1)) = [] := by
      apply filter_nil_of_forall_not
      intro r hr
      intro hq
      have hbr := hb r hr
      simp [shape, bounded] at hq hbr
      omega
    simp [hn]

end TinylambOpt.ResearchProofs.Atlas.Goal_StaggeredHandoff_PrefixIndex
