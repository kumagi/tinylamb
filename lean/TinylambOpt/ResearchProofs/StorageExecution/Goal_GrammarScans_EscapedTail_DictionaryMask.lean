import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_10cd1f8763
import TinylambOpt.ResearchProofs.SharedPairs.Sig_fd3b9a69fb

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `EscapedTail.DictionaryMask` — Cache acceptance once per phrase; a missing local
  dictionary code is rejected.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_DictionaryMask
open TinylambOpt.ResearchProofs.SharedPairs.Sig_fd3b9a69fb.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_10cd1f8763.V1 (gc_escaped_tail_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_compile_length gc_power_length sampleIds)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.EscapedTail

/-! ## Truth check on small dictionaries.

Every scanned state satisfies `q < reader.states = 2`; `sampleIds` also has
out-of-range codes so the `getD false` branch is exercised. -/

private def samples : List Rope :=
  [ .lit [], .lit [92], .lit [65], .lit [92, 65, 92],
    .cat (.lit [92]) (.lit [65, 92]), .rep 0 (.lit [92]),
    .rep 2 (.lit [92]), .rep 3 (.lit [92, 65]),
    .cat (.rep 2 (.lit [92])) (.lit [65]) ]


private def check : Bool :=
  (List.range reader.states).all fun q =>
    rows reader samples sampleIds q =
      sampleIds.map (fun i =>
        (samples[i]?.map (fun x => reader.accept ((expand x).foldl reader.step q))).getD false)

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/







/-! The compiled table really computes the fold of the expanded phrase.
This is the only fact needed to discharge the dictionary-mask goal. -/



/-! The backslash-parity step of `EscapedTail.reader` stays inside the two states. -/


/-! ## The goal. -/

theorem sound_DictionaryMask : EscapedTail.DictionaryMask.Goal := by
  intro d ids q hq
  unfold rows matched
  apply List.map_congr_left
  intro i hi
  simp only [List.getElem?_map]
  cases hd : d[i]? with
  | none => rfl
  | some x => simp [hd, gc_compile_apply reader gc_escaped_tail_closed x q hq]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_EscapedTail_DictionaryMask
