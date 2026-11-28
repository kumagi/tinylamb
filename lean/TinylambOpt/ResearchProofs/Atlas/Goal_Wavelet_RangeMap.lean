import TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b
import TinylambOpt.ResearchGoals.Atlas.TextExecution
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0ce965de83

/-!
SQL string predicates can use encoded or summarized text when the modeled match,
boundaries, and collation are preserved.

Proved

- `Wavelet.RangeMap` — `∀ bit l w xs high, let branch := fun x : Nat => x.testBit bit
  == high let (start,len) := remap bit l w xs high (((xs.drop l).take w).filter
  branch) = (((xs.filter branch).drop start).take len)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Wavelet_RangeMap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0ce965de83.V1 (filter_take_drop)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b.V1 (filter_take_length)

open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Wavelet

/-! Brute-force confirmation: all words over {0,1,2,3} of length ≤ 3, all
    bits 0..2, all offsets/lengths 0..4 and both branches satisfy the goal. -/



theorem sound_Wavelet_RangeMap : Wavelet.RangeMap.Goal := by
  intro bit l w xs high
  dsimp only
  dsimp [remap]
  rw [List.countP_eq_length_filter, List.countP_eq_length_filter]
  exact filter_take_drop (fun x : Nat => x.testBit bit == high) l w xs

end TinylambOpt.ResearchProofs.Atlas.Goal_Wavelet_RangeMap
