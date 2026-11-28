import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `LineBoundary.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_LineBoundary_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2.V1 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.LineBoundary

/-! ## Truth check on small inputs (all with q < reader.states = 3). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, n := 0 }
  , { rope := .lit [13], q := 0, n := 1 }
  , { rope := .lit [13, 10], q := 0, n := 2 }
  , { rope := .lit [13, 10], q := 1, n := 1 }
  , { rope := .lit [13, 10, 13, 10], q := 2, n := 4 }
  , { rope := .cat (.lit [65, 13]) (.lit [10]), q := 0, n := 3 }
  , { rope := .cat (.lit [13]) (.lit [10, 65]), q := 0, n := 1 }
  , { rope := .rep 3 (.lit [13, 10]), q := 0, n := 5 }
  , { rope := .rep 2 (.lit [65]), q := 0, n := 100 }
  , { rope := .rep 4 (.lit []), q := 1, n := 3 }
  , { rope := .cat (.rep 2 (.lit [13, 10])) (.lit [13]), q := 0, n := 5 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (partialScan reader s.rope s.n s.q =
    ((expand s.rope).take s.n).foldl reader.step s.q)

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














/-! ## The step function of `LineBoundary.reader` stays inside the three states. -/

private theorem gc_line_closed : GcClosed reader := by
  intro q b hq
  change (if b == 13 then 1 else if q == 1 && b == 10 then 2 else 0) < 3
  split
  · omega
  · split
    · omega
    · omega

/-! ## The goal. -/

theorem sound_PrefixSeek : LineBoundary.PrefixSeek.Goal := by
  exact gc_prefixSeek_of_closed reader gc_line_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_LineBoundary_PrefixSeek
