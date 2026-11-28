import TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.FilteredDictionaryFootprint.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`FilteredDictionaryFootprint`: projecting a row group through an equality predicate
never grows the frame.  The surviving dictionary is a subset of the original one, so
both its payload sum and its entry count (hence the id width) shrink, and fewer rows
are left to reference.  A scan may therefore push a selective predicate below the
dictionary decode step without risking a larger footprint.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_FilteredDictionaryFootprint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a.V1 (byteCount_mono width_mono wpay)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32.V1 (length_le_of_subset nodup_eraseDups nodup_eraseDups_filter sum_eq_of_perm sum_map_le)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire


/-! ## generic helpers -/








theorem sound : FilteredDictionaryFootprint.Goal := by
  intro xs p
  dsimp only [charge, vocab, dictSize, idSize]
  rw [show (fun s : Symbol => ubytes s.length + s.length) = wpay from rfl]
  have hmem : ∀ s ∈ (xs.filter p).eraseDups, s ∈ xs.eraseDups := by
    intro s hs
    have h1 := List.mem_eraseDups.mp hs
    obtain ⟨hx, _⟩ := List.mem_filter.mp h1
    exact List.mem_eraseDups.mpr hx
  have hdict : ((xs.filter p).eraseDups.map wpay).sum ≤ (xs.eraseDups.map wpay).sum :=
    sum_map_le wpay xs.eraseDups _ (nodup_eraseDups _) hmem
  have hkeys : ((xs.filter p).eraseDups).length ≤ (xs.eraseDups).length :=
    length_le_of_subset xs.eraseDups (xs.filter p).eraseDups (nodup_eraseDups _) hmem
  have hrows : (xs.filter p).length ≤ xs.length := List.length_filter_le p xs
  have hw : width ((xs.filter p).eraseDups.length - 1) ≤ width (xs.eraseDups.length - 1) :=
    width_mono (by omega)
  have hid : byteCount ((xs.filter p).length * width ((xs.filter p).eraseDups.length - 1))
      ≤ byteCount (xs.length * width (xs.eraseDups.length - 1)) :=
    byteCount_mono (Nat.mul_le_mul hrows hw)
  omega

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_FilteredDictionaryFootprint
