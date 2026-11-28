import TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AdjacentTiles.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c.V1 (atPoint_append atPoint_compile atPoint_events atPoint_flatMap_events inBox inBox_iff prefixMass_append prefixMass_cons stencilWeight stencilWeight_scale sum_indicator_any_zero sum_indicator_nonneg unionAnti_sound)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles

/-! Scratch exhaustive check on small inputs: build rows bounded by b = 2,
    probes (including ones outside the bound) drawn from a small grid. -/
private def coord : List Int := (List.range 7).map (fun i => Int.ofNat i - 3)
private def pts : List Point := coord.flatMap (fun x => coord.map (fun y => ⟨x, y⟩))
private def rows1 : List (Point × Int) :=
  pts.flatMap (fun p => [(p, -1), (p, 0), (p, 1)])
private def probeSets : List (List Point) :=
  [[]] ++ pts.map (fun p => [p]) ++
    (pts.take 12).flatMap (fun p => (pts.take 12).map (fun q => [p, q]))
private def okRow (b : Int) (r : Point × Int) : Bool :=
  -b ≤ r.1.x && r.1.x ≤ b && -b ≤ r.1.y && r.1.y ≤ b
private def goalHolds (b : Int) (ps : List Point) (rs : Rows) : Bool :=
  rs.all (okRow b) →
    let es := compile shape b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered shape ps r.1) == rs.filter (fun r => atPoint es r.1 == 0)

#eval probeSets.all (fun ps => rows1.all (fun r => goalHolds 2 ps [r]))














/-! AdjacentTiles: the four stencil boxes are disjoint unit boxes around the
    probe, and the Manhattan-distance-1 test is exactly their union. -/
private theorem qual_iff (p v : Point) :
    shape.qualifies p v = true ↔
      (v.x = p.x - 1 ∧ v.y = p.y) ∨
      (v.x = p.x + 1 ∧ v.y = p.y) ∨
      (v.x = p.x ∧ v.y = p.y - 1) ∨
      (v.x = p.x ∧ v.y = p.y + 1) := by
  constructor
  · intro h
    have hs : (v.x - p.x).natAbs + (v.y - p.y).natAbs = 1 := by
      simpa [shape] using h
    have hsplit : ((v.x - p.x).natAbs = 0 ∧ (v.y - p.y).natAbs = 1) ∨
        ((v.x - p.x).natAbs = 1 ∧ (v.y - p.y).natAbs = 0) := by
      omega
    rcases hsplit with hA | hB
    · have hx : v.x - p.x = 0 := Int.natAbs_eq_zero.mp hA.1
      have hy : v.y - p.y = (1 : Int) ∨ v.y - p.y = -(1 : Int) := by
        have ht := Int.natAbs_eq_iff.mp hA.2
        simpa using ht
      rcases hy with hy | hy
      · right; right; right; constructor <;> omega
      · right; right; left; constructor <;> omega
    · have hx : v.x - p.x = (1 : Int) ∨ v.x - p.x = -(1 : Int) := by
        have ht := Int.natAbs_eq_iff.mp hB.1
        simpa using ht
      have hy : v.y - p.y = 0 := Int.natAbs_eq_zero.mp hB.2
      rcases hx with hx | hx
      · right; left; constructor <;> omega
      · left; constructor <;> omega
  · intro h
    rcases h with h | h | h | h
    · have hx : v.x - p.x = -1 := by omega
      have hy : v.y - p.y = 0 := by omega
      simp [shape, hx, hy]
    · have hx : v.x - p.x = 1 := by omega
      have hy : v.y - p.y = 0 := by omega
      simp [shape, hx, hy]
    · have hx : v.x - p.x = 0 := by omega
      have hy : v.y - p.y = -1 := by omega
      simp [shape, hx, hy]
    · have hx : v.x - p.x = 0 := by omega
      have hy : v.y - p.y = 1 := by omega
      simp [shape, hx, hy]

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  have h1 : inBox (box (p.x - 1) p.x p.y (p.y + 1)) v = true ↔ v.x = p.x - 1 ∧ v.y = p.y := by
    rw [inBox_iff]; simp only [box]; constructor <;> intro h <;> omega
  have h2 : inBox (box (p.x + 1) (p.x + 2) p.y (p.y + 1)) v = true ↔ v.x = p.x + 1 ∧ v.y = p.y := by
    rw [inBox_iff]; simp only [box]; constructor <;> intro h <;> omega
  have h3 : inBox (box p.x (p.x + 1) (p.y - 1) p.y) v = true ↔ v.x = p.x ∧ v.y = p.y - 1 := by
    rw [inBox_iff]; simp only [box]; constructor <;> intro h <;> omega
  have h4 : inBox (box p.x (p.x + 1) (p.y + 1) (p.y + 2)) v = true ↔ v.x = p.x ∧ v.y = p.y + 1 := by
    rw [inBox_iff]; simp only [box]; constructor <;> intro h <;> omega
  have c1 : (box (p.x - 1) p.x p.y (p.y + 1)).coeff = 1 := rfl
  have c2 : (box (p.x + 1) (p.x + 2) p.y (p.y + 1)).coeff = 1 := rfl
  have c3 : (box p.x (p.x + 1) (p.y - 1) p.y).coeff = 1 := rfl
  have c4 : (box p.x (p.x + 1) (p.y + 1) (p.y + 2)).coeff = 1 := rfl
  have hq : shape.qualifies p v = true ↔
      (v.x = p.x - 1 ∧ v.y = p.y) ∨ (v.x = p.x + 1 ∧ v.y = p.y) ∨
      (v.x = p.x ∧ v.y = p.y - 1) ∨ (v.x = p.x ∧ v.y = p.y + 1) := qual_iff p v
  have hst : shape.stencil b p =
      [box (p.x - 1) p.x p.y (p.y + 1), box (p.x + 1) (p.x + 2) p.y (p.y + 1),
       box p.x (p.x + 1) (p.y - 1) p.y, box p.x (p.x + 1) (p.y + 1) (p.y + 2)] := by
    rfl
  rw [hst]
  by_cases b1 : inBox (box (p.x - 1) p.x p.y (p.y + 1)) v = true <;>
  by_cases b2 : inBox (box (p.x + 1) (p.x + 2) p.y (p.y + 1)) v = true <;>
  by_cases b3 : inBox (box p.x (p.x + 1) (p.y - 1) p.y) v = true <;>
  by_cases b4 : inBox (box p.x (p.x + 1) (p.y + 1) (p.y + 2)) v = true <;>
    (simp [b1] at h1; simp [b2] at h2; simp [b3] at h3; simp [b4] at h4;
     simp [b1, b2, b3, b4, h1, h2, h3, h4, hq, c1, c2, c3, c4]) <;> omega

theorem sound_AdjacentTiles_UnionAnti : AdjacentTiles.UnionAnti.Goal := by
  intro b ps rs hb
  exact unionAnti_sound shape b ps rs hb (fun p v hv => stencil_id b p v hv)

end TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_UnionAnti
