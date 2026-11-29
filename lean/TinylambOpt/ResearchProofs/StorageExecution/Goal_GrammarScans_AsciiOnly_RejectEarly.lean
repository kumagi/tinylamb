import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_fd3b9a69fb

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.RejectEarly` — `∀ a b, matched reader a 0=false → matched reader (.cat a
  b) 0=false`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_RejectEarly
open TinylambOpt.ResearchProofs.SharedPairs.Sig_fd3b9a69fb.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_power_length)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! ## Truth check on small inputs (all with q = 0 < reader.states = 2).

We list both ropes whose scan is rejected (hypothesis holds) and ropes whose
scan is accepted (hypothesis fails), together with the value of the claim. -/

private structure Sample where
  a : Rope
  b : Rope

private def samples : List Sample :=
  [ { a := .lit [], b := .lit [65] }
  , { a := .lit [65], b := .lit [200] }
  , { a := .lit [200], b := .lit [65] }
  , { a := .lit [65, 200], b := .lit [66, 255] }
  , { a := .cat (.lit [65]) (.lit [200]), b := .rep 3 (.lit [65]) }
  , { a := .cat (.lit [200]) (.lit [65]), b := .lit [] }
  , { a := .rep 0 (.lit [200]), b := .lit [65] }
  , { a := .rep 2 (.lit [65, 200]), b := .cat (.lit [66]) (.lit [128]) }
  , { a := .rep 4 (.lit []), b := .lit [200] }
  , { a := .cat (.rep 2 (.lit [65])) (.lit [200]), b := .lit [66] }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (matched reader s.a 0 = false → matched reader (.cat s.a s.b) 0 = false)

private def check : Bool := samples.all sampleOK

#eval samples.map (fun s => (matched reader s.a 0, matched reader (.cat s.a s.b) 0))
#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/









private theorem gc_ascii_closed : GcClosed reader := by
  intro q b hq
  have hq' : q < 2 := by simpa [reader] using hq
  change (if b < 128 then q else 1) < 2
  split <;> omega

/-! State 1 is absorbing: no byte can leave it. -/

private theorem step_absorb (b : Nat) : reader.step 1 b = 1 := by
  simp [reader]

private theorem absorb_foldl (s : Bytes) : s.foldl reader.step 1 = 1 := by
  induction s with
  | nil => rfl
  | cons b bs ih =>
      rw [List.foldl_cons, step_absorb, ih]

/-! ## The goal. -/

theorem sound_RejectEarly : RejectEarly.Goal := by
  intro a b h
  have hq0 : 0 < reader.states := by decide
  have hq1 : 1 < reader.states := by decide

  -- A rejection at state 0 means the compiled table sends 0 to 1.
  have hlt : applyT (compile reader a) 0 < 2 := by
    rw [gc_compile_apply reader gc_ascii_closed a 0 hq0]
    simpa [reader] using
      (gc_foldl_closed reader gc_ascii_closed (expand a) 0 hq0)
  have hne : applyT (compile reader a) 0 ≠ 0 := by
    simpa [matched, reader] using h
  have hval : applyT (compile reader a) 0 = 1 := by omega

  -- No suffix can escape the absorbing state 1.
  have hbval : applyT (compile reader b) 1 = 1 := by
    rw [gc_compile_apply reader gc_ascii_closed b 1 hq1]
    exact absorb_foldl (expand b)

  have hchain : applyT (compile reader (.cat a b)) 0 =
      applyT (compile reader b) (applyT (compile reader a) 0) := by
    change applyT (chain (compile reader a) (compile reader b)) 0 =
      applyT (compile reader b) (applyT (compile reader a) 0)
    exact gc_applyT_chain (compile reader a) (compile reader b) 0 (by
      rw [gc_compile_length]
      exact hq0)

  change reader.accept (applyT (compile reader (.cat a b)) 0) = false
  rw [hchain, hval, hbval]
  simp [reader]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_RejectEarly
