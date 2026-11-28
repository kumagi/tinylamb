import TinylambOpt.ResearchProofs.SharedPairs.Pair_b80e293046
import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `DecimalMod.DictionaryMask` — Cache acceptance once per phrase; a missing local
  dictionary code is rejected.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_DictionaryMask
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b80e293046.V1 (gs_compile_apply gs_decimal_closed gs_flatten_replicate_add gs_foldl_closed gs_power_apply_of matched_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_compile_length gs_power_length sampleIds samples)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.DecimalMod

/-! Small-input truth check.  Every scanned state satisfies `q < reader.states`:
the eight states are the seven residues modulo 7 plus the absorbing invalid sink
7.  `sampleIds` also contains an out-of-range code to exercise `getD false`. -/



private def check : Bool :=
  (List.range reader.states).all fun q =>
    rows reader samples sampleIds q =
      sampleIds.map (fun i =>
        (samples[i]?.map (fun x => reader.accept ((expand x).foldl reader.step q))).getD false)

#eval check

example : check := by native_decide

/-! The compiled table is correct for any reader whose step function stays
inside the state set.  The decimal-modulo reader is closed in this sense. -/











theorem sound_DictionaryMask : DecimalMod.DictionaryMask.Goal := by
  intro d ids q hq
  unfold rows matched
  apply List.map_congr_left
  intro i hi
  simp only [List.getElem?_map]
  cases hd : d[i]? with
  | none => rfl
  | some x => simpa [hd, matched] using matched_fold x q hq

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_DecimalMod_DictionaryMask
