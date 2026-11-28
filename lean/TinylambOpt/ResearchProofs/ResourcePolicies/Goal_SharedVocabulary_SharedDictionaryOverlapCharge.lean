import TinylambOpt.ResearchProofs.SharedPairs.Pair_fcd146d96f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.SharedDictionaryOverlapCharge.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`SharedDictionaryOverlapCharge`: inclusion-exclusion for the dictionary payload.
The per-symbol bytes (length prefix plus payload) of the two local dictionaries sum
to the bytes of the merged shared dictionary plus the bytes of exactly the
overlapping symbols, so a compactor can predict the dictionary bytes saved before
rewriting both row groups.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_SharedDictionaryOverlapCharge
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fcd146d96f.V1 (wpay)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32.V1 (dictEq sum_map_le)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0c2a98c96e.V1 (mem_removeAll_iff nodup_eraseDups nodup_eraseDups_filter nodup_filter sum_map_partition)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91.V1 (sum_eq_of_perm)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire


/-! ## generic sum helpers -/









theorem sound : SharedDictionaryOverlapCharge.Goal := by
  intro a b
  show (a.eraseDups.map wpay).sum + (b.eraseDups.map wpay).sum
      = ((a ++ b).eraseDups.map wpay).sum
        + ((a.eraseDups.filter (fun s => List.contains b.eraseDups s)).map wpay).sum
  -- the fresh part of the merged dictionary is exactly `b`'s symbols absent from `a`
  have hC : ((List.eraseDups (List.removeAll b a)).map wpay).sum
          = ((b.eraseDups.filter (fun s => !List.contains a.eraseDups s)).map wpay).sum := by
    refine dictEq wpay (nodup_eraseDups _)
      (nodup_filter _ (nodup_eraseDups _)) ?_
    intro s
    rw [List.mem_eraseDups, mem_removeAll_iff]
    simp [List.mem_filter, List.mem_eraseDups]
  -- the overlap counted from either side agrees
  have hAB : ((a.eraseDups.filter (fun s => List.contains b.eraseDups s)).map wpay).sum
          = ((b.eraseDups.filter (fun s => List.contains a.eraseDups s)).map wpay).sum := by
    refine dictEq wpay (nodup_filter _ (nodup_eraseDups _))
      (nodup_filter _ (nodup_eraseDups _)) ?_
    intro s
    rw [List.mem_filter, List.mem_filter]
    simp [List.mem_eraseDups, And.comm]
  -- partition of `b`'s dictionary along membership in `a`
  have hpart : (b.eraseDups.map wpay).sum
            = ((b.eraseDups.filter (fun s => List.contains a.eraseDups s)).map wpay).sum
              + ((b.eraseDups.filter (fun s => !List.contains a.eraseDups s)).map wpay).sum :=
    (sum_map_partition wpay (fun s => List.contains a.eraseDups s) b.eraseDups).symm
  rw [List.eraseDups_append, List.map_append, List.sum_append, hC, hAB]
  omega

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_SharedDictionaryOverlapCharge
