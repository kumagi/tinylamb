import TinylambOpt.ResearchProofs.SharedPairs.Pair_853dfc7c37
import TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
/-!
Registers the checked result for `SharedVocabulary.RenumberedPackedIdWidth.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/

/-!
`RenumberedPackedIdWidth`: when every row references exactly one local dictionary
entry and the row stream covers the whole dictionary, the peak id is `|d| - 1`
regardless of numbering, so any permutation `e` of a duplicate-free dictionary `d`
packs the id stream to the same byte count.  A compactor may therefore renumber a
shared dictionary (e.g. to cluster hot symbols) without changing frame size.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_RenumberedPackedIdWidth
open TinylambOpt.ResearchProofs.SharedPairs.Pair_853dfc7c37.V1 (le_peak peak_cons peak_eq_foldl peak_ids peak_le peak_nil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179.V1 (foldl_max nodup_perm)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## helpers about `peak` -/







/-! ## helpers about dictionaries and `ids` -/



theorem sound : RenumberedPackedIdWidth.Goal := by
  intro d e xs hp hd hsd hxd
  have he : e.Nodup := nodup_perm hp hd
  have hse : ∀ x ∈ e, x ∈ xs := by
    intro x hx
    exact hsd x (hp.symm.mem_iff.mp hx)
  have hexd : ∀ x ∈ xs, x ∈ e := by
    intro x hx
    exact hp.mem_iff.mp (hxd x hx)
  have h1 : peak (ids d xs) = d.length - 1 := peak_ids d xs hd hsd hxd
  have h2 : peak (ids e xs) = e.length - 1 := peak_ids e xs he hse hexd
  have hl : (ids d xs).length = (ids e xs).length := by
    dsimp only [ids]
    rw [List.length_map, List.length_map]
  unfold packedSize
  rw [h1, h2, hp.length_eq, hl]

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SharedVocabulary_RenumberedPackedIdWidth
