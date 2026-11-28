import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `PercentEscape.PrefixSeek` — Only a partial final phrase needs to be interpreted to
  obtain the state at an offset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_PrefixSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2.V1 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_66d3737085.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

/-! ## Truth check on small inputs (all with q < reader.states = 4). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, n := 0 }
  , { rope := .lit [37, 52, 70], q := 0, n := 3 }
  , { rope := .lit [37, 52, 70, 65], q := 1, n := 3 }
  , { rope := .cat (.lit [37]) (.lit [52, 70]), q := 0, n := 3 }
  , { rope := .cat (.lit [37]) (.lit [52, 70]), q := 1, n := 1 }
  , { rope := .rep 3 (.lit [37, 52, 70]), q := 0, n := 7 }
  , { rope := .rep 3 (.lit [37, 52, 70]), q := 2, n := 8 }
  , { rope := .rep 2 (.lit [37]), q := 1, n := 100 }
  , { rope := .rep 4 (.lit []), q := 3, n := 3 }
  , { rope := .cat (.rep 2 (.lit [37, 52])) (.lit [70]), q := 0, n := 5 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (s.q < reader.states && partialScan reader s.rope s.n s.q =
    ((expand s.rope).take s.n).foldl reader.step s.q)

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














private theorem gc_percent_closed : GcClosed reader := by
  intro q b hq
  have hq4 : q < 4 := by simpa [reader] using hq
  change reader.step q b < 4
  have hq_cases : q = 0 ∨ q = 1 ∨ q = 2 ∨ q = 3 := by omega
  rcases hq_cases with rfl | rfl | rfl | rfl <;> simp [reader] <;> split <;> try split
  all_goals omega

/-! ## The goal. -/

theorem sound_PrefixSeek : PercentEscape.PrefixSeek.Goal := by
  exact gc_prefixSeek_of_closed reader gc_percent_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_PrefixSeek
