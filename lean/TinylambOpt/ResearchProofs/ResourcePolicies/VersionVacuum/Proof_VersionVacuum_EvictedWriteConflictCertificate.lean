import TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace Nov26.Proof_VersionVacuum_EvictedWriteConflictCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a.V1 (le_getD_max?_of_mem)
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum


theorem sound : EvictedWriteConflictCertificate.Goal := by
  intro evicted s k hmax t ht
  have hmem : t ∈ evicted.map Prod.snd := List.mem_map.mpr ⟨(k, t), ht, rfl⟩
  exact Nat.le_trans (le_getD_max?_of_mem hmem) hmax
end Nov26.Proof_VersionVacuum_EvictedWriteConflictCertificate
