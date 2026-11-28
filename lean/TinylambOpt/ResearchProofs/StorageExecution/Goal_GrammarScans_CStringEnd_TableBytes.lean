import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `CStringEnd.TableBytes` — Every successor state fits the packed dictionary of state
  identifiers.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_TableBytes
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (Good applyT_of_good chain_good chain_length good_power)

open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

/-- Small-input truth check: a three-state table packed at width 2
    (`width (states-1) = width 2 = 2`) must round-trip byte for byte. -/
private def samples : List Rope :=
  [ .lit [], .lit [0], .lit [1], .lit [0, 0], .lit [65, 0, 66],
    .cat (.lit [65]) (.lit [0]), .cat (.lit [0]) (.lit [65]),
    .rep 0 (.lit [0]), .rep 2 (.lit [0]), .rep 3 (.lit [65, 0]),
    .cat (.rep 2 (.lit [65])) (.lit [0]),
    .rep 5 (.cat (.lit [65]) (.lit [0, 66])) ]

private def check : Bool :=
  samples.all fun x =>
    let t := compile reader x
    (List.range reader.states).map
        (get (pack (width (reader.states - 1)) t) (width (reader.states - 1))) == t

#eval check

example : check := by native_decide



private theorem step_bounded {q b : Nat} (_hq : q < reader.states) :
    reader.step q b < reader.states := by
  dsimp [reader] at _hq ⊢
  by_cases hq0 : q == 0 <;> by_cases hb0 : b == 0 <;> simp [hq0, hb0] <;> omega

private theorem foldl_step_bounded (xs : Bytes) {q : Nat}
    (hq : q < reader.states) :
    xs.foldl reader.step q < reader.states := by
  induction xs generalizing q with
  | nil => exact hq
  | cons b bs ih => exact ih (step_bounded hq)




private theorem compile_good (x : Rope) : Good (compile reader x) := by
  dsimp [Good]
  induction x with
  | lit s =>
      constructor
      · simp [compile, reader]
      · intro v hv
        simp [compile] at hv
        rcases hv with ⟨q, hqmem, rfl⟩
        have hq : q < reader.states := by simpa using hqmem
        have hb : s.foldl reader.step q < reader.states := foldl_step_bounded s hq
        simpa [reader] using hb
  | cat a b ihA ihB =>
      simpa [Good, compile] using chain_good ihA ihB
  | rep n a ihA =>
      simpa [Good, compile] using good_power ihA n

theorem sound_TableBytes : CStringEnd.TableBytes.Goal := by
  change tableBytes reader
  intro x
  let t := compile reader x
  have htlen : t.length = reader.states := by
    dsimp [t]
    have h := (compile_good x).1
    simpa [reader] using h
  have hbound : ∀ v ∈ t, v < 2 ^ width (reader.states - 1) := by
    intro v hv
    have hv3 : v < 3 := by
      apply (compile_good x).2
      simpa [t] using hv
    have hw : width (reader.states - 1) = 2 := by decide
    rw [hw]
    change v < 4
    omega
  have hpi := TinylambOpt.ResearchProofs.Compression.Wire.sound_PackedInverse
    (width (reader.states - 1)) t hbound
  simpa [t, htlen] using hpi

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_CStringEnd_TableBytes
