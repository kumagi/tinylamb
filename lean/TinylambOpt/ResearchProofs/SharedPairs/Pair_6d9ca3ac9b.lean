import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6d9ca3ac9b
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem eraseDups_replicate_succ (x : Nat) (n : Nat) :
    (List.replicate (n + 1) x).eraseDups = [x] := by
  induction n with
  | zero => simp [List.eraseDups_cons]
  | succ n ih => simp [List.replicate, List.eraseDups_cons]

theorem runs_replicate_succ (v : Nat) (n : Nat) :
    runs (List.replicate (n + 1) v) = [(v, n + 1)] := by
  induction n with
  | zero => simp [runs, List.replicate]
  | succ n ih =>
      change runs (v :: List.replicate (n + 1) v) = [(v, Nat.succ n + 1)]
      unfold runs
      rw [ih]
      simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6d9ca3ac9b
