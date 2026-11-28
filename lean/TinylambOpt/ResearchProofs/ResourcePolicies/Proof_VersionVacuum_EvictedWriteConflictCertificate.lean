import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_EvictedWriteConflictCertificate. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_EvictedWriteConflictCertificate

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.EvictedWriteConflictCertificate.Goal := by
  intro evicted s k hmax t ht
  let xs := evicted.map Prod.snd
  have htmem : t ∈ xs := by
    rw [List.mem_map]
    exact ⟨(k, t), ht, rfl⟩
  cases hm : xs.max? with
  | none =>
      have hnil : xs = [] := List.max?_eq_none_iff.mp hm
      have hempty : t ∈ ([] : List Nat) := by simpa [hnil] using htmem
      simp at hempty
  | some m =>
      have hget : xs.max?.getD 0 = m := by simp [hm]
      rw [hget] at hmax
      have hle : ∀ b ∈ xs, b ≤ m := (List.max?_le_iff hm).1 (Nat.le_refl m)
      exact Nat.le_trans (hle t htmem) hmax
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_EvictedWriteConflictCertificate
