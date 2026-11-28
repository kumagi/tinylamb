import TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum
/-!
Registers the checked result for `VersionVacuum.EvictedWriteConflictCertificate.Goal`.

The theorem below either proves the stated claim under its assumptions or
refutes it with an explicit counterexample; no `sorry` or new axioms are used.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_EvictedWriteConflictCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a.V1 (le_getD_max?_of_mem)
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum


theorem sound : EvictedWriteConflictCertificate.Goal := by
  intro evicted s k hmax t ht
  have hmem : t ∈ evicted.map Prod.snd := List.mem_map.mpr ⟨(k, t), ht, rfl⟩
  exact Nat.le_trans (le_getD_max?_of_mem hmem) hmax
end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_EvictedWriteConflictCertificate
