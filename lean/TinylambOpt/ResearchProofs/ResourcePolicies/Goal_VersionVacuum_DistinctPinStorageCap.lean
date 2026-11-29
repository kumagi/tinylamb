import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_VersionVacuum_DistinctPinStorageCap

/-!
Registers the existing checked result for `VersionVacuum.DistinctPinStorageCap.Goal`.

Claim: At most one version per distinct pin is needed for pinned reads when commit stamps are unique.

```lean
def DistinctPinStorageCap.Goal : Prop := ∀ vs pins, ordered vs →
  (sparse vs pins).length ≤ pins.eraseDups.length
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_DistinctPinStorageCap` and re-exported here so that
`VersionVacuum_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_DistinctPinStorageCap

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.DistinctPinStorageCap.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_DistinctPinStorageCap.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_DistinctPinStorageCap
