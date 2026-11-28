import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_80ff2dbd9a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (getD_eq_map mem_lanes testBit_or_iff testBit_two_pow)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem word_congr_mod (w : Nat) (xs ys : List Nat)
    (h : List.map (· % 2 ^ w) xs = List.map (· % 2 ^ w) ys) :
    word w xs = word w ys := by
  induction xs generalizing ys with
  | nil =>
      cases ys with
      | nil => rfl
      | cons y ys => simp at h
  | cons x xs ih =>
      cases ys with
      | nil => simp at h
      | cons y ys =>
          simp only [List.map_cons, List.cons.injEq] at h
          simp [word, h.1, ih ys h.2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_80ff2dbd9a
