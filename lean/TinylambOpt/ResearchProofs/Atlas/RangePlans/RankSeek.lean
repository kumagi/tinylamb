import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (all_some_of_mapM_eq_some beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mapM_eq_some_map mul_sum_if pageScan_eq_scan prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil scan_eq_sum_weight_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap uniform_cases)

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved (15 claims, including the following)

- `AdjacentTiles.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
- `AlignedWeek.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
- `CrossChannel.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.RangePlans.RankSeek

open TinylambOpt.ResearchGoals.Atlas.RangePlans

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]





















/-! Page headers are exact whenever every stencil rectangle has a uniform verdict. -/







/-! Event transposition and unit-weight anti-join coverage. -/


private theorem atPoint_events (q : Box) (w : Int) (r : Point) :
    atPoint (events q w) r = if boxIn q r then w * q.coeff else 0 := by
  unfold events
  by_cases hb : q.x0 < q.x1 && q.y0 < q.y1
  · have hbox : q.x0 < q.x1 ∧ q.y0 < q.y1 := by simpa using hb
    simp [hb, atPoint, prefixMass]
    by_cases hm : q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1
    · have hmd : decide (q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1) = true := by
        simp [hm]
      simp only [boxIn, hmd, if_true]
      by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
        by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
        simp [hx0, hx1, hy0, hy1] <;> omega
    · have hmd : decide (q.x0 ≤ r.x ∧ r.x < q.x1 ∧ q.y0 ≤ r.y ∧ r.y < q.y1) = false := by
        simp [hm]
      simp only [boxIn, hmd, if_false]
      have hout : r.x < q.x0 ∨ q.x1 ≤ r.x ∨ r.y < q.y0 ∨ q.y1 ≤ r.y := by omega
      rcases hout with hout | hout | hout | hout
      · by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
          by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
          simp [hx0, hx1, hy0, hy1] <;> omega
      · by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
          by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
          simp [hx0, hx1, hy0, hy1] <;> omega
      · by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
          by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
          simp [hx0, hx1, hy0, hy1] <;> omega
      · by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
          by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
          simp [hx0, hx1, hy0, hy1] <;> omega
  · have hb' : ¬ (q.x0 < q.x1 ∧ q.y0 < q.y1) := by simpa using hb
    simp [hb, atPoint, prefixMass]
    simp only [boxIn, decide_eq_true_eq]
    omega

private theorem atPoint_flatMap_events (ss : List Box) (w : Int) (r : Point) :
    atPoint (ss.flatMap (events · w)) r =
      (ss.map (fun q => if boxIn q r then w * q.coeff else 0)).sum := by
  induction ss with
  | nil => simp [atPoint, prefixMass]
  | cons q qs ih =>
    simp only [List.flatMap_cons]
    rw [atPoint_append, atPoint_events, ih]
    simp

private theorem atPoint_compile (s : Shape) (b : Int) (ps : Rows) (r : Point) :
    atPoint (compile s b ps) r =
      (ps.map (fun pr => pr.2 * stencilWeight s b pr.1 r)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons pr ps ih =>
    simp only [List.flatMap_cons]
    rw [atPoint_append, ih]
    simp only [List.map_cons, List.sum_cons]
    have hw : ((s.stencil b pr.1).map
        (fun q => if boxIn q r then pr.2 * q.coeff else 0)).sum =
        pr.2 * stencilWeight s b pr.1 r := by
      unfold stencilWeight
      induction s.stencil b pr.1 with
      | nil => simp
      | cons q qs ihq =>
        by_cases h : boxIn q r = true
        · simp [h, ihq, Int.mul_add]
        · simp [h, ihq]
    rw [atPoint_flatMap_events, hw]

private theorem probeTransposition (s : Shape) (b : Int) (ps rs : Rows)
    (hst : ∀ p v, bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hb : ∀ r ∈ rs, bounded b r.1) :
    (ps.map (fun (p, w) => w * scan s p rs)).sum =
      (rs.map (fun (r, w) => w * atPoint (compile s b ps) r)).sum := by
  have hleft : ps.map (fun (p, w) => w * scan s p rs) =
      ps.map (fun pr => pr.2 * (rs.map (fun rr => stencilWeight s b pr.1 rr.1 * rr.2)).sum) := by
    apply List.map_congr_left
    rintro ⟨p, w⟩ _
    dsimp only
    rw [scan_eq_sum_weight_of_stencil s b p rs (hst p) hb]
  have hright : rs.map (fun (r, w) => w * atPoint (compile s b ps) r) =
      rs.map (fun rr => rr.2 * (ps.map (fun pr => pr.2 * stencilWeight s b pr.1 rr.1)).sum) := by
    apply List.map_congr_left
    rintro ⟨r, w⟩ _
    dsimp only
    rw [atPoint_compile]
  rw [hleft, hright]
  change (ps.map (fun pr => pr.2 *
      (rs.map (fun rr => stencilWeight s b pr.1 rr.1 * rr.2)).sum)).sum =
    (rs.map (fun rr => rr.2 *
      (ps.map (fun pr => pr.2 * stencilWeight s b pr.1 rr.1)).sum)).sum
  have hs1 : (ps.map (fun pr => pr.2 *
      (rs.map (fun rr => stencilWeight s b pr.1 rr.1 * rr.2)).sum)).sum =
      (ps.map (fun pr => (rs.map (fun rr => pr.2 * (stencilWeight s b pr.1 rr.1 * rr.2))).sum)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro pr _
    symm
    exact sum_map_mul_const rs (fun rr => stencilWeight s b pr.1 rr.1 * rr.2) pr.2
  have hs2 : (ps.map (fun pr => (rs.map (fun rr => pr.2 * (stencilWeight s b pr.1 rr.1 * rr.2))).sum)).sum =
      (rs.map (fun rr => (ps.map (fun pr => pr.2 * (stencilWeight s b pr.1 rr.1 * rr.2))).sum)).sum := by
    simpa only using sum_swap ps rs (fun pr rr => pr.2 * (stencilWeight s b pr.1 rr.1 * rr.2))
  rw [hs1, hs2]
  apply sum_congr
  intro rr _
  have hmul : (ps.map (fun pr => pr.2 * (stencilWeight s b pr.1 rr.1 * rr.2))).sum =
      (ps.map (fun pr => (pr.2 * stencilWeight s b pr.1 rr.1) * rr.2)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro pr _
    simp [Int.mul_assoc, Int.mul_comm, Int.mul_left_comm]
  rw [hmul, sum_map_mul_const']
  simp [Int.mul_comm]

private theorem atPoint_compile_units (s : Shape) (b : Int) (ps : List Point) (r : Point)
    (P : Point → Prop)
    (hst : ∀ p v, P v → bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hP : P r) (hr : bounded b r) :
    atPoint (compile s b (ps.map (fun p => (p, 1)))) r =
      (ps.countP (fun p => s.qualifies p r) : Int) := by
  rw [atPoint_compile]
  have hmap : (ps.map (fun p => (p, (1 : Int)))).map
      (fun pr => pr.2 * stencilWeight s b pr.1 r) =
      ps.map (fun p => if s.qualifies p r then (1 : Int) else 0) := by
    rw [List.map_map]
    apply List.map_congr_left
    intro p _
    simp [hst p r hP hr]
  rw [hmap, List.countP_eq_length_filter]
  exact sum_if_one ps (fun p => s.qualifies p r)

private theorem unionAnti_of_stencil (s : Shape) (b : Int) (ps : List Point) (rs : Rows)
    (P : Point → Prop)
    (hst : ∀ p v, P v → bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0)
    (hP : ∀ r ∈ rs, P r.1) (hb : ∀ r ∈ rs, bounded b r.1) :
    let es := compile s b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered s ps r.1) = rs.filter (fun r => atPoint es r.1 == 0) := by
  apply List.filter_congr
  intro r hr
  rw [atPoint_compile_units s b ps r.1 P hst (hP r hr) (hb r hr)]
  apply Bool.eq_iff_iff.mpr
  constructor
  · intro hnot
    have hcf : covered s ps r.1 = false := by simpa using hnot
    have hz : ps.countP (fun p => s.qualifies p r.1) = 0 := by
      apply List.countP_eq_zero.mpr
      intro p hp
      have hqual : ¬ (s.qualifies p r.1 = true) := by
        intro hq
        have hct : covered s ps r.1 = true :=
          List.any_eq_true.mpr ⟨p, hp, hq⟩
        exact Bool.noConfusion (hct.symm.trans hcf)
      exact hqual
    simp [hz]
  · intro hzero
    have hz : ps.countP (fun p => s.qualifies p r.1) = 0 := by
      exact_mod_cast (show (ps.countP (fun p => s.qualifies p r.1) : Int) = 0 by simpa using hzero)
    have hcf : covered s ps r.1 = false := by
      apply Bool.eq_false_of_ne_true
      intro hct
      have hp : 0 < ps.countP (fun p => s.qualifies p r.1) :=
        List.countP_pos_iff.mpr (by simpa [covered] using hct)
      omega
    simp [hcf]

/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/







namespace AdjacentTiles

open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end AdjacentTiles

namespace AlignedWeek

open TinylambOpt.ResearchGoals.Atlas.RangePlans.AlignedWeek

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end AlignedWeek

namespace CrossChannel

open TinylambOpt.ResearchGoals.Atlas.RangePlans.CrossChannel

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end CrossChannel

namespace EitherEndpointInside

open TinylambOpt.ResearchGoals.Atlas.RangePlans.EitherEndpointInside

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end EitherEndpointInside

namespace ExactlyOneKey

open TinylambOpt.ResearchGoals.Atlas.RangePlans.ExactlyOneKey

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, stencilWeight, boxIn, bounded] at hv ⊢
  by_cases hx : v.x = p.x <;> by_cases hy : v.y = p.y
  all_goals
    have hxb : (v.x == p.x) = decide (v.x = p.x) := by rfl
    have hyb : (v.y == p.y) = decide (v.y = p.y) := by rfl
    simp only [hxb, hyb, hx, hy, if_false, if_true]
    repeat' split <;> simp_all <;> omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end ExactlyOneKey

namespace GapSession

open TinylambOpt.ResearchGoals.Atlas.RangePlans.GapSession

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end GapSession

namespace LexSuccessor

open TinylambOpt.ResearchGoals.Atlas.RangePlans.LexSuccessor

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end LexSuccessor

namespace OutsideBand

open TinylambOpt.ResearchGoals.Atlas.RangePlans.OutsideBand

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end OutsideBand

namespace OverdueOrLost

open TinylambOpt.ResearchGoals.Atlas.RangePlans.OverdueOrLost

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end OverdueOrLost

namespace ParetoFront

open TinylambOpt.ResearchGoals.Atlas.RangePlans.ParetoFront

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end ParetoFront

namespace PriceCorridor

open TinylambOpt.ResearchGoals.Atlas.RangePlans.PriceCorridor

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end PriceCorridor

namespace PriorTradingDay

open TinylambOpt.ResearchGoals.Atlas.RangePlans.PriorTradingDay

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end PriorTradingDay

namespace ReversedRank

open TinylambOpt.ResearchGoals.Atlas.RangePlans.ReversedRank

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end ReversedRank

namespace RingNeighborhood

open TinylambOpt.ResearchGoals.Atlas.RangePlans.RingNeighborhood

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end RingNeighborhood

namespace VarianceBudget

open TinylambOpt.ResearchGoals.Atlas.RangePlans.VarianceBudget

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end VarianceBudget

end TinylambOpt.ResearchProofs.Atlas.RangePlans.RankSeek
