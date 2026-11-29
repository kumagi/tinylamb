import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_VersionVacuum_FragmentLocalSnapshotFloor

/-!
Registers the existing checked result for `VersionVacuum.FragmentLocalSnapshotFloor.Goal`.

Claim: Vacuum of different physical fragments at the same floor may be performed independently before joining histories.

```lean
def FragmentLocalSnapshotFloor.Goal : Prop := ∀ a b f s, ordered (a++b) → f ≤ s →
  readAt (dense a f ++ dense b f) s = readAt (a++b) s
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_FragmentLocalSnapshotFloor` and re-exported here so that
`VersionVacuum_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_FragmentLocalSnapshotFloor

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.FragmentLocalSnapshotFloor.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_FragmentLocalSnapshotFloor.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_FragmentLocalSnapshotFloor
