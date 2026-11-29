import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_VersionVacuum_AdvancingFloorComposition

/-!
Registers the existing checked result for `VersionVacuum.AdvancingFloorComposition.Goal`.

Claim: A second collection at a higher floor needs no copy of the original uncollected chain.

```lean
def AdvancingFloorComposition.Goal : Prop := ∀ vs a b, ordered vs → a ≤ b →
  dense (dense vs a) b = dense vs b
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_AdvancingFloorComposition` and re-exported here so that
`VersionVacuum_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_AdvancingFloorComposition

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.AdvancingFloorComposition.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_AdvancingFloorComposition.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_AdvancingFloorComposition
