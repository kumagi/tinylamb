import TinylambOpt.ResearchProofs.SharedPairs.Pair_2995d913c6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.DictionaryMask` — Cache acceptance once per phrase; a missing local
  dictionary code is rejected.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_DictionaryMask
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2995d913c6.V1 (gs_ascii_closed gs_compile_apply gs_flatten_replicate_add gs_foldl_closed gs_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_compile_length gs_power_length sampleIds)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! Small-input truth check: both valid states, plus out-of-range dictionary
    codes to exercise the `getD false` path. -/

private def samples : List Rope :=
  [ .lit [], .lit [65], .lit [200], .lit [65, 200], .lit [200, 65],
    .cat (.lit [65]) (.lit [200]), .cat (.lit [200]) (.lit [65]),
    .rep 0 (.lit [200]), .rep 2 (.lit [65]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 200]), .cat (.rep 2 (.lit [65])) (.lit [200]) ]


private def check : Bool :=
  (List.range reader.states).all fun q =>
    rows reader samples sampleIds q =
      sampleIds.map (fun i =>
        (samples[i]?.map (fun x => reader.accept ((expand x).foldl reader.step q))).getD false)

#eval check

example : check := by native_decide

/-! Generic correctness of `compile` for any reader whose step function stays
    inside the state set ("closed" readers).  The ASCII reader is closed. -/










private theorem matched_fold (x : Rope) (q : Nat) (hq : q < reader.states) :
    matched reader x q = reader.accept ((expand x).foldl reader.step q) := by
  unfold matched
  rw [gs_compile_apply reader gs_ascii_closed x q hq]

theorem sound_DictionaryMask : AsciiOnly.DictionaryMask.Goal := by
  intro d ids q hq
  unfold rows matched
  apply List.map_congr_left
  intro i hi
  simp only [List.getElem?_map]
  cases hd : d[i]? with
  | none => rfl
  | some x => simpa [hd, matched] using matched_fold x q hq

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_DictionaryMask
