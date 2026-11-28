import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_PinReleaseIncrementalPruning. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_PinReleaseIncrementalPruning

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.PinReleaseIncrementalPruning.Goal := by
  intro vs p q hpq
  unfold sparse
  let Pp : Version → Bool := fun v => p.any (fun s => winner vs s == some v)
  let Q : Version → Bool := fun v => q.any (fun s => winner vs s == some v)
  let Pp' : Version → Bool := fun v => p.any (fun s => winner vs s == some v)
  have hret : ∀ s ∈ q, winner (vs.filter Pp) s = winner vs s := by
    intro s hs
    change winner (vs.filter Pp) s = winner vs s
    exact sparse_winner (vs := vs) (pins := p) (s := s) (hpq s hs)
  have hany : ∀ v : Version,
      q.any (fun s => winner (vs.filter Pp) s == some v) = q.any (fun s => winner vs s == some v) := by
    intro v
    apply Bool.eq_iff_iff.mpr
    rw [List.any_eq_true, List.any_eq_true]
    constructor
    · rintro ⟨s, hs, heq⟩
      exact ⟨s, hs, by simpa [hret s hs] using heq⟩
    · rintro ⟨s, hs, heq⟩
      exact ⟨s, hs, by simpa [hret s hs] using heq⟩
  calc
    (vs.filter Pp).filter (fun v => q.any (fun s => winner (vs.filter Pp) s == some v))
        = (vs.filter Pp).filter Q := by
            apply List.filter_congr
            intro v hv
            exact hany v
    _ = vs.filter Q := by
            rw [List.filter_filter]
            symm
            apply List.filter_congr
            intro v hv
            by_cases hq : Q v
            · have hP : Pp v = true := by
                rw [List.any_eq_true] at hq ⊢
                rcases hq with ⟨s, hs, heq⟩
                exact ⟨s, hpq s hs, heq⟩
              simp [hq, hP]
            · simp [hq]
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_PinReleaseIncrementalPruning
