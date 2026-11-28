import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9fbd45fc0c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V2 (beq_comm_int countP_map_comp)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (count_range_takeWhile flatMap_map leadCount leadCount_le_count measure_nil pairs_cons tieCount windows_cons_prefix zipIdx_add)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.PlateauFrames

namespace V1
theorem measure_cons (a : Int) (xs : Series) :
    measure (a :: xs) = (1 : Int) + (leadCount a xs : Int) + measure xs := by
  unfold TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.PlateauFrames.measure
  rw [windows_cons_prefix]
  rw [List.countP_append, List.countP_append]
  have hsingle :
      ([[a]] : List (List Int)).countP (fun w => w.all (fun c => some c == w.head?)) = 1 := by
    simp
  rw [hsingle]
  have hmid :
      ((List.range xs.length).map (fun i => a :: xs.take (i + 1))).countP
          (fun w => w.all (fun c => some c == w.head?)) =
        (List.range xs.length).countP (fun i => (xs.take (i + 1)).all (fun b => b == a)) := by
    rw [countP_map_comp]
    congr 1
    funext i
    simp
  rw [hmid, count_range_takeWhile]
  simp

theorem tieCount_cons (a : Int) (xs : Series) :
    tieCount (a :: xs) = tieCount xs + xs.countP (fun b => b == a) := by
  unfold tieCount
  rw [pairs_cons, List.countP_append, countP_map_comp]
  have hbeq : (fun x : Int => a == x) = (fun x : Int => x == a) := by
    funext x
    exact beq_comm_int a x
  rw [hbeq]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9fbd45fc0c
