import TinylambOpt.ResearchProofs.SharedPairs.Pair_cd5ce8b941
import TinylambOpt.ResearchGoals.EngineDecisions.Executor

/-!
These models compare concrete implementation choices in planning, execution,
concurrency, or recovery against their stated observable contracts.

Proved

- `RunOffset` — Skip sorting entire runs covered by OFFSET and stop after the boundary
  run, preserving suffix ties only within their own prefix.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
namespace TinylambOpt.ResearchProofs.EngineDecisions.Exec_RunOffset
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cd5ce8b941.V1 (beq_false_of_ne fullOf fullOf_cons keyO len_map_ordered len_ordered main_lemma mem_of_mem_take nat_beq_self nodup_snd_zipIdx nodup_snd_zipIdx_go pair_beq_congr slice_cons takeTies_append_barrier takeTies_append_of_length_lt takeTies_key_nil takeTies_map_run takeTies_singleton takeTies_succ_cons takeTies_zero takeWhile_append_of_forall_not takeWhile_congr tie_eq_simp)

open TinylambOpt.ResearchGoals.EngineDecisions.Executor.RunOffset







-- Generic facts about takeTies










-- Interaction of the per-run output key with mapping a run by (p, ·)






-- Facts about group lists.



-- Main induction


theorem sound : Goal := by
  intro runs off n
  exact main_lemma runs.zipIdx (nodup_snd_zipIdx runs) off n

end TinylambOpt.ResearchProofs.EngineDecisions.Exec_RunOffset
