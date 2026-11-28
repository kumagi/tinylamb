import TinylambOpt.ResearchProofs.SharedPairs.Pair_2127b47d97
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `BitOccupancy.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2127b47d97.V1 (repeatPower_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01.V1 (foldl_or stitch_agg)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

/-! ## Small-input truth checks -/

private def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := gen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 65 :: xs, 130 :: xs])

private def probe (n k : Nat) : Bool :=
  (gen n).all (fun xs =>
    repeatState agg (agg.reference xs) k == agg.reference (List.replicate k xs).flatten)

#eval probe 2 7
#eval probe 3 5
#guard probe 3 7

/-! ## The fold stitches -/

-- Folding `a ||| 2^(x%64)` accumulates an OR of all the observed bits, so an
-- arbitrary starting mask is simply OR-ed with the mask obtained from 0.


/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Goal -/

theorem sound_RepeatPower : BitOccupancy.RepeatPower.Goal :=
  repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_RepeatPower
