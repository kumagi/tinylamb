import TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9fecc35fd1
open TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74.V1 (raw_len ubytes_mono uleb_len_eq_ubytes)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294.V1 (pageLimit_succ_chunk pageLimit_zero parts_flatten parts_prepend)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem single_part_mem (xs : List Nat) (hxs : xs ≠ []) : [xs] ∈ parts xs := by
  induction xs with
  | nil => simp at hxs
  | cons x xs ih =>
      cases xs with
      | nil =>
          simp [parts]
      | cons y ys =>
          rw [parts]
          exact List.mem_flatMap.mpr ⟨[y :: ys], ih (by simp), by simp⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9fecc35fd1
