import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a008fd33f0
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem ed_applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  simp [applyT, chain, List.getElem?_map, List.getElem?_eq_getElem hq]

theorem replicate_add (m n : Nat) (xs : Bytes) :
    List.replicate (m + n) xs = List.replicate m xs ++ List.replicate n xs := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [Nat.succ_add, List.replicate_succ, ih]
      simp [List.replicate_succ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a008fd33f0
