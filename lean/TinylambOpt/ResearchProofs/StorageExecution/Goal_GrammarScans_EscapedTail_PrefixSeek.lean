import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_10cd1f8763

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `EscapedTail.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2.V1 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_10cd1f8763.V1 (gc_escaped_tail_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail

/-! ## Truth check on small inputs (all with q < reader.states = 2). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, n := 0 }
  , { rope := .lit [92], q := 0, n := 1 }
  , { rope := .lit [92, 92], q := 0, n := 2 }
  , { rope := .lit [47, 92], q := 1, n := 2 }
  , { rope := .cat (.lit [92]) (.lit [92, 65]), q := 0, n := 3 }
  , { rope := .cat (.lit [65]) (.lit [92]), q := 1, n := 2 }
  , { rope := .rep 3 (.lit [92]), q := 0, n := 5 }
  , { rope := .rep 3 (.lit [92, 47]), q := 1, n := 7 }
  , { rope := .rep 2 (.lit []), q := 1, n := 3 }
  , { rope := .cat (.rep 2 (.lit [92])) (.lit [65, 92]), q := 0, n := 4 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (s.q < reader.states && partialScan reader s.rope s.n s.q =
    ((expand s.rope).take s.n).foldl reader.step s.q)

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














/-! ## The step function of `EscapedTail.reader` stays inside the two states. -/


/-! ## The goal. -/

theorem sound_PrefixSeek : EscapedTail.PrefixSeek.Goal := by
  exact gc_prefixSeek_of_closed reader gc_escaped_tail_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_PrefixSeek
