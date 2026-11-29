import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_VersionVacuum_PinReleaseIncrementalPruning

/-!
Registers the existing checked result for `VersionVacuum.PinReleaseIncrementalPruning.Goal`.

Claim: Shrinking the pin set can compact an already pruned chain without resurrecting discarded versions.

```lean
def PinReleaseIncrementalPruning.Goal : Prop := ∀ vs (p q : List Nat), (∀ s ∈ q, s ∈ p) →
  sparse (sparse vs p) q = sparse vs q
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_PinReleaseIncrementalPruning` and re-exported here so that
`VersionVacuum_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_PinReleaseIncrementalPruning

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.PinReleaseIncrementalPruning.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_PinReleaseIncrementalPruning.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_PinReleaseIncrementalPruning
