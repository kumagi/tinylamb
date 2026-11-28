import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b2e76f052e
open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.CrossChannel

namespace V1
theorem prefixMass_cons (r : Point × Int) (rs : Rows) (x y : Int) :
    prefixMass (r :: rs) x y =
      (if (r.1.x < x && r.1.y < y) = true then r.2 else 0) + prefixMass rs x y := by
  unfold prefixMass
  simp only [List.filter_cons]
  by_cases h : (r.1.x < x && r.1.y < y) = true
  · rw [if_pos h]
    simp [h]
  · rw [if_neg h]
    simp [h]

theorem prefixMass_append (es₁ es₂ : Rows) (x y : Int) :
    prefixMass (es₁ ++ es₂) x y = prefixMass es₁ x y + prefixMass es₂ x y := by
  induction es₁ with
  | nil => simp [prefixMass]
  | cons e es ih =>
      rw [List.cons_append, prefixMass_cons, prefixMass_cons, ih]
      omega

theorem sum_map_mul_left {β : Type} (bs : List β) (f : β → Int) (w : Int) :
    (bs.map (fun b => w * f b)).sum = w * (bs.map f).sum := by
  induction bs with
  | nil => simp
  | cons b bs ih => simp [ih, Int.mul_add]

theorem atPoint_append (es₁ es₂ : Rows) (r : Point) :
    atPoint (es₁ ++ es₂) r = atPoint es₁ r + atPoint es₂ r := by
  simp [atPoint, prefixMass_append]

theorem compile_cons (s : Shape) (b : Int) (p : Point) (w : Int)
    (ps : Rows) :
    compile s b ((p, w) :: ps) =
      (s.stencil b p).flatMap (events · w) ++ compile s b ps := by
  simp [compile]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b2e76f052e
