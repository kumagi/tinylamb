import TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
import TinylambOpt.ResearchProofs.SharedPairs.Pair_15db675f5c
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.SharedWidthMergeAdmission.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`SharedWidthMergeAdmission`: if both row groups already pay the merged id width,
merging their dictionaries can only save bytes: the merged dictionary covers each
local dictionary, and `byteCount` of the combined id stream splits subadditively
over the two row counts.  Admission control may therefore approve the merge purely
from dictionary sizes without measuring the resulting frame.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_SharedWidthMergeAdmission
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a.V1 (byteCount_add wpay)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32.V1 (mem_removeAll_iff nodup_eraseDups nodup_eraseDups_filter sum_map_le)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_15db675f5c.V1 (sum_eq_of_perm)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire


/-! ## generic helpers -/







theorem sound : SharedWidthMergeAdmission.Goal := by
  intro a b m h1 h2
  dsimp only [charge, vocab, dictSize, idSize] at h1 h2 ⊢
  rw [show (fun s : Symbol => ubytes s.length + s.length) = wpay from rfl]
  have hm : width ((a ++ b).eraseDups.length - 1) = m := rfl
  rw [hm, h1, h2, List.length_append, Nat.add_mul]
  have hDict : ((a ++ b).eraseDups.map wpay).sum
      ≤ (a.eraseDups.map wpay).sum + (b.eraseDups.map wpay).sum := by
    rw [List.eraseDups_append, List.map_append, List.sum_append]
    apply Nat.add_le_add_left
    refine sum_map_le wpay b.eraseDups _ (nodup_eraseDups _) ?_
    intro s hs
    rw [List.mem_eraseDups] at hs ⊢
    exact (mem_removeAll_iff b a s).mp hs |>.1
  have hbc := byteCount_add (a.length * m) (b.length * m)
  omega

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_SharedWidthMergeAdmission
