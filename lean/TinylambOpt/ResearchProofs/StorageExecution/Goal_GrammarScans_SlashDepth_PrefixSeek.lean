import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4b5343eaa
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5d73ebdfeb
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `SlashDepth.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4b5343eaa.V2 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5d73ebdfeb.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.SlashDepth

/-! ## Truth check on small inputs (all with q < reader.states = 3). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, n := 0 }
  , { rope := .lit [47, 47, 47, 65], q := 0, n := 4 }
  , { rope := .lit [47, 65, 47], q := 2, n := 3 }
  , { rope := .lit [47, 65, 47], q := 2, n := 2 }
  , { rope := .cat (.lit [47]) (.lit [47, 65, 47]), q := 0, n := 4 }
  , { rope := .cat (.lit [47, 47]) (.lit [65, 47]), q := 1, n := 1 }
  , { rope := .cat (.lit [65]) (.lit [47, 47]), q := 2, n := 3 }
  , { rope := .rep 3 (.lit [65, 47]), q := 0, n := 4 }
  , { rope := .rep 3 (.lit [47, 47]), q := 1, n := 5 }
  , { rope := .rep 2 (.lit [65]), q := 2, n := 100 }
  , { rope := .rep 4 (.lit []), q := 2, n := 3 }
  , { rope := .cat (.rep 2 (.lit [65, 47])) (.lit [47, 47]), q := 0, n := 5 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (partialScan reader s.rope s.n s.q =
    ((expand s.rope).take s.n).foldl reader.step s.q)

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














private theorem gc_slashdepth_closed : GcClosed reader := by
  intro q b hq
  have hq3 : q < 3 := by simpa [reader] using hq
  change (if b == 47 then min 2 (q + 1) else q) < 3
  split
  · have hle : min 2 (q + 1) ≤ 2 := Nat.min_le_left _ _
    omega
  · omega

/-! ## The goal. -/

theorem sound_PrefixSeek : SlashDepth.PrefixSeek.Goal := by
  exact gc_prefixSeek_of_closed reader gc_slashdepth_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_PrefixSeek
