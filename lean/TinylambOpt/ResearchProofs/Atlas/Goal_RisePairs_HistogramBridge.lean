import TinylambOpt.ResearchProofs.SharedPairs.Pair_817e265078
import TinylambOpt.ResearchProofs.SharedPairs.Pair_f44ea45728
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5cd133bbba
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `RisePairs.HistogramBridge` — `∀ x y, measure (x++y) = measure x + measure y +
  ((x.eraseDups.map (fun a => x.count a * y.countP (a < ·))).sum:Nat)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_HistogramBridge
open TinylambOpt.ResearchProofs.SharedPairs.Pair_817e265078.V1 (pairs_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f44ea45728.V1 (countP_map_comp)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5cd133bbba.V1 (beq_comm cart_cons dedup_weight_sum sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.RisePairs




private theorem pairs_countP_append (P : Int × Int → Bool) (x y : Series) :
    (pairs (x ++ y)).countP P =
      (pairs x).countP P + (pairs y).countP P + (cart x y).countP P := by
  induction x with
  | nil => simp [pairs, cart]
  | cons a xs ih =>
      rw [List.cons_append, pairs_cons, pairs_cons, cart_cons]
      simp only [List.countP_append, List.map_append]
      rw [countP_map_comp, countP_map_comp]
      rw [ih]
      omega

private theorem cart_countP (P : Int × Int → Bool) (x y : Series) :
    (cart x y).countP P = (x.map (fun a => y.countP (fun b => P (a, b)))).sum := by
  induction x with
  | nil => simp [cart]
  | cons a xs ih =>
      rw [cart_cons]
      simp only [List.countP_append, List.map_cons, List.sum_cons]
      rw [countP_map_comp, ih]




theorem sound_RisePairs_HistogramBridge : RisePairs.HistogramBridge.Goal := by
  intro x y
  unfold RisePairs.measure
  rw [pairs_countP_append rising x y]
  have hcross : (cart x y).countP rising =
      (x.eraseDups.map (fun a => x.count a * y.countP (a < ·))).sum := by
    rw [cart_countP rising x y]
    rw [show (x.map (fun a => y.countP (fun b => rising (a, b)))).sum =
           (x.map (fun a => y.countP (a < ·))).sum by rfl]
    exact (dedup_weight_sum (fun a => y.countP (a < ·)) x).symm
  rw [hcross]
  simp only [Int.natCast_add]

end TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_HistogramBridge
