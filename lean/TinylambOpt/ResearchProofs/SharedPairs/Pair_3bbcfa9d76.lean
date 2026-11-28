import TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76
open TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7.V1 (foldl_or_eq_if foldl_or_pairs testBit_generic_fold)
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem image_fold (l : Layout) (w : Nat) (xs : List Nat) :
    image l w xs = xs.zipIdx.foldl (fun acc (x, i) => acc ||| rowBits l xs.length w i x) 0 := by
  unfold image
  unfold rowBits
  have hgen : ∀ (lxs : List (Nat × Nat)) (acc : Nat),
      lxs.foldl (fun acc xi => (lanes w).foldl
        (fun a b => if xi.1.testBit b then a ||| 2 ^ l.bit xs.length w xi.2 b else a) acc) acc =
      lxs.foldl (fun acc xi => acc ||| (lanes w).foldl
        (fun a b => if xi.1.testBit b then a ||| 2 ^ l.bit xs.length w xi.2 b else a) 0) acc := by
    intro lxs
    induction lxs with
    | nil => intro acc; simp
    | cons xi rest ih =>
        intro acc
        rw [List.foldl_cons, List.foldl_cons]
        have hrow := foldl_or_eq_if (fun b => l.bit xs.length w xi.2 b) (fun b => xi.1.testBit b) (lanes w) acc
        rw [hrow]
        exact ih (acc ||| (lanes w).foldl
          (fun a b => if xi.1.testBit b then a ||| 2 ^ l.bit xs.length w xi.2 b else a) 0)
  rw [hgen xs.zipIdx 0]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3bbcfa9d76
