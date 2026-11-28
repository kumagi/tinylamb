import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `SlashDepth.TableBytes` — Every successor state fits the packed dictionary of state
  identifiers.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_TableBytes
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (Good applyT_of_good chain_good chain_length good_power)

open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.Compression.Wire



private theorem step_bounded {q b : Nat} (hq : q < SlashDepth.reader.states) :
    SlashDepth.reader.step q b < SlashDepth.reader.states := by
  simp only [SlashDepth.reader]
  split
  · have hle : min 2 (q + 1) ≤ 2 := Nat.min_le_left _ _
    omega
  · exact hq

private theorem foldl_step_bounded (xs : Bytes) {q : Nat}
    (hq : q < SlashDepth.reader.states) :
    xs.foldl SlashDepth.reader.step q < SlashDepth.reader.states := by
  induction xs generalizing q with
  | nil => exact hq
  | cons b bs ih => exact ih (step_bounded hq)




private theorem compile_good (x : Rope) : Good (compile SlashDepth.reader x) := by
  dsimp [Good]
  induction x with
  | lit s =>
      constructor
      · simp [compile, SlashDepth.reader]
      · intro v hv
        simp [compile] at hv
        rcases hv with ⟨q, hqmem, rfl⟩
        exact foldl_step_bounded s hqmem
  | cat a b ihA ihB =>
      simpa [Good, compile] using chain_good ihA ihB
  | rep n a ihA =>
      simpa [Good, compile] using good_power ihA n

theorem sound_TableBytes : SlashDepth.TableBytes.Goal := by
  change tableBytes SlashDepth.reader
  intro x
  let t := compile SlashDepth.reader x
  have htlen : t.length = SlashDepth.reader.states := by
    dsimp [t]
    exact (compile_good x).1
  have hbound : ∀ v ∈ t, v < 2 ^ width (SlashDepth.reader.states - 1) := by
    intro v hv
    have hv3 : v < 3 := (compile_good x).2 v (by simpa [t] using hv)
    have hw : width (SlashDepth.reader.states - 1) = 2 := by decide
    rw [hw]
    change v < 4
    omega
  have hpi := TinylambOpt.ResearchProofs.Compression.Wire.sound_PackedInverse
    (width (SlashDepth.reader.states - 1)) t hbound
  simpa [t, htlen] using hpi

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_SlashDepth_TableBytes
