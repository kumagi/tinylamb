import TinylambOpt.ResearchProofs.SharedPairs.Pair_a97ba11cff
import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a3eaf7bdfa

/-!
A validity or selection mask plus its prefix rank can map logical row positions to
packed values for SQL scans.

Proved

- `PrefixOnes.CutCount` — `∀ n, count model n 0 = n+1`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_PrefixOnes_CutCount
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a3eaf7bdfa.V1 (count_formula step_true)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a97ba11cff.V1 (step_false)

open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks.PrefixOnes

-- Truth check on small inputs before attempting the proof.
private def check : Bool :=
  (List.range 12).all fun n => count model n 0 == n + 1

#eval check




theorem sound_CutCount : PrefixOnes.CutCount.Goal := by
  intro n
  rw [count_formula]
  simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_RankedMasks_PrefixOnes_CutCount
