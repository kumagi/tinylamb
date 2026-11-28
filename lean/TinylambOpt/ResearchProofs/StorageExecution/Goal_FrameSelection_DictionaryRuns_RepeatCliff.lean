import TinylambOpt.ResearchProofs.SharedPairs.Pair_9cdb699bb5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6d9ca3ac9b
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `DictionaryRuns.RepeatCliff` — `∀ x n, 0<n → (write (List.replicate n x)).length =
  6+ubytes n`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_DictionaryRuns_RepeatCliff
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9cdb699bb5.V1 (little_length uleb_len_eq_ubytes)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6d9ca3ac9b.V1 (eraseDups_replicate_succ runs_replicate_succ)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.DictionaryRuns

-- Truth check on small inputs (including a large value and ULEB length boundaries).
#guard (write (List.replicate 1 0)).length == 6 + ubytes 1
#guard (write (List.replicate 3 123456)).length == 6 + ubytes 3
#guard (write (List.replicate 200 7)).length == 6 + ubytes 200
#guard (write (List.replicate 20000 (2^40 : Nat))).length == 6 + ubytes 20000





theorem sound_RepeatCliff : RepeatCliff.Goal := by
  intro x n hn
  cases n with
  | zero => omega
  | succ n =>
      have hd : (List.replicate (n + 1) x).eraseDups = [x] := eraseDups_replicate_succ x n
      have hr : runs (List.replicate (n + 1) 0) = [(0, n + 1)] := runs_replicate_succ 0 n
      simp [DictionaryRuns.write, hd, hr, uleb_len_eq_ubytes, fixed, little_length]
      simp [ubytes, width]
      omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_DictionaryRuns_RepeatCliff
