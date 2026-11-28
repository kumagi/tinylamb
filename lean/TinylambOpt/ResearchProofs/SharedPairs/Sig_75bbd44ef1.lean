import TinylambOpt.ResearchProofs.SharedPairs.Pair_d76d530118
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_75bbd44ef1
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d76d530118.V1 (power_length)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (chain_length)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem applyT_chain_len2 (a b : Table) (ha : a.length = 2) (_hb : b.length = 2)
    (q : Nat) (hq : q < 2) : applyT (chain a b) q = applyT b (applyT a q) := by
  have hq' : q < (chain a b).length := by simpa [chain_length, ha] using hq
  have hqa : q < a.length := by simpa [ha] using hq
  simp [applyT, chain, List.getElem?_eq_getElem hqa]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_75bbd44ef1
