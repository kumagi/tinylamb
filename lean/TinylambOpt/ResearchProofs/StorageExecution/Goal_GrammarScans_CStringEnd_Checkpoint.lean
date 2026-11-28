import TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2
import TinylambOpt.ResearchProofs.SharedPairs.Pair_51ba920eb1
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `CStringEnd.Checkpoint` — A saved state at a prefix resumes scanning across further
  phrase boundaries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_Checkpoint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1635127ea2.V2 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_51ba920eb1.V1 (gc_checkpoint_of_closed gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_add_eq_append gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

/-! ## Truth check on small inputs (all with q < reader.states = 3). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, a := 0, b := 0 }
  , { rope := .lit [0], q := 0, a := 0, b := 1 }
  , { rope := .lit [0, 0], q := 0, a := 1, b := 1 }
  , { rope := .lit [0, 0], q := 1, a := 1, b := 1 }
  , { rope := .lit [65, 0, 66], q := 0, a := 1, b := 2 }
  , { rope := .lit [65, 66], q := 2, a := 1, b := 1 }
  , { rope := .cat (.lit [65]) (.lit [0, 66]), q := 0, a := 1, b := 2 }
  , { rope := .cat (.lit [65]) (.lit [0, 66]), q := 0, a := 2, b := 1 }
  , { rope := .rep 3 (.lit [65, 0]), q := 0, a := 3, b := 2 }
  , { rope := .rep 3 (.lit [65, 0]), q := 1, a := 1, b := 5 }
  , { rope := .rep 2 (.lit []), q := 0, a := 0, b := 0 }
  , { rope := .cat (.rep 2 (.lit [0])) (.lit [65]), q := 0, a := 1, b := 2 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (s.q < reader.states && partialScan reader s.rope (s.a + s.b) s.q =
    (((expand s.rope).drop s.a).take s.b).foldl reader.step (partialScan reader s.rope s.a s.q))

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














/-! ## From prefix seeking to checkpointing. -/



/-! ## The step function of `CStringEnd.reader` stays inside the three states. -/

private theorem gc_cstringEnd_closed : GcClosed reader := by
  intro q b hq
  have hq3 : q < 3 := by simpa [reader] using hq
  change (if q == 0 then (if b == 0 then 1 else 0) else 2) < 3
  by_cases hq0 : q == 0 <;> by_cases hb0 : b == 0 <;> simp [hq0, hb0] <;> omega

/-! ## The goal. -/

theorem sound_Checkpoint : CStringEnd.Checkpoint.Goal := by
  exact gc_checkpoint_of_closed reader gc_cstringEnd_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_Checkpoint
