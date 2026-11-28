import TinylambOpt.ResearchProofs.SharedPairs.Pair_51ba920eb1
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `EscapedTail.Checkpoint` — A saved state at a prefix resumes scanning across further
  phrase boundaries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_Checkpoint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_51ba920eb1.V1 (gc_checkpoint_of_closed gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_add_eq_append gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail

/-! ## Truth check on small inputs (all with q < reader.states = 2). -/

private structure Sample where
  rope : Rope
  q : Nat
  a : Nat
  b : Nat

private def samples : List Sample :=
  [ { rope := .lit [], q := 0, a := 0, b := 0 }
  , { rope := .lit [92], q := 0, a := 0, b := 1 }
  , { rope := .lit [92, 92], q := 0, a := 1, b := 1 }
  , { rope := .lit [92, 92], q := 1, a := 1, b := 1 }
  , { rope := .lit [92, 65, 92], q := 0, a := 1, b := 2 }
  , { rope := .cat (.lit [92]) (.lit [65, 92]), q := 0, a := 1, b := 2 }
  , { rope := .cat (.lit [92]) (.lit [65, 92]), q := 0, a := 2, b := 1 }
  , { rope := .rep 3 (.lit [92, 65]), q := 0, a := 3, b := 2 }
  , { rope := .rep 3 (.lit [92, 65]), q := 1, a := 1, b := 5 }
  , { rope := .rep 2 (.lit []), q := 0, a := 0, b := 0 }
  , { rope := .cat (.rep 2 (.lit [92])) (.lit [47]), q := 0, a := 1, b := 2 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (s.q < reader.states && partialScan reader s.rope (s.a + s.b) s.q =
    (((expand s.rope).drop s.a).take s.b).foldl reader.step (partialScan reader s.rope s.a s.q))

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/














/-! ## From prefix seeking to checkpointing. -/



/-! ## The step function of `EscapedTail.reader` stays inside the two states. -/

private theorem gc_escapedTail_closed : GcClosed reader := by
  intro q b hq
  have hq2 : q < 2 := by simpa [reader] using hq
  change (if b == 92 then 1 - q else 0) < 2
  split <;> omega

/-! ## The goal. -/

theorem sound_Checkpoint : EscapedTail.Checkpoint.Goal := by
  exact gc_checkpoint_of_closed reader gc_escapedTail_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_Checkpoint
