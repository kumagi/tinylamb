import TinylambOpt.ResearchProofs.SharedPairs.Pair_511c5df093
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d445468541

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `BitOccupancy.NegativeTest` — `∀ xs x, !(agg.reference xs).2.testBit (x%64) → x ∉ xs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_NegativeTest
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d445468541.V1 (mask_testBit testBit_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_511c5df093.V1 (mask)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

-- Small-input truth check: every sampled list has its residue bit set for
-- each of its members, so the claimed implication holds on all samples.

private def samples : List (List Nat) :=
  [[], [0], [1], [64], [63, 64, 65], [3, 67, 3], [0, 1, 2, 63, 64, 65]]

private def probe : Bool :=
  samples.all (fun xs => (List.range 130).all (fun x =>
    (mask xs).testBit (x % 64) || ! xs.contains x))

#eval probe



theorem sound_NegativeTest : BitOccupancy.NegativeTest.Goal := by
  intro xs x h hx
  simp [agg] at h
  change (mask xs).testBit (x % 64) = false at h
  have hbit : (mask xs).testBit (x % 64) = true := by
    rw [mask_testBit xs (x % 64)]
    exact List.any_eq_true.mpr ⟨x, hx, by simp⟩
  simp [hbit] at h

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_NegativeTest
