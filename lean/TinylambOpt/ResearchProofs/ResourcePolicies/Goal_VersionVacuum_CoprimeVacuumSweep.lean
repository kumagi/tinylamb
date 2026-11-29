import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_VersionVacuum_CoprimeVacuumSweep

/-!
Registers the existing checked result for `VersionVacuum.CoprimeVacuumSweep.Goal`.

Claim: A rotating GC start covers every shard before repeating if the stride and shard count are coprime.

```lean
def CoprimeVacuumSweep.Goal : Prop := ∀ n stride start, 0 < n → Nat.gcd stride n = 1 →
  (visits n stride start n).Perm (List.range n)
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_CoprimeVacuumSweep` and re-exported here so that
`VersionVacuum_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_CoprimeVacuumSweep

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.CoprimeVacuumSweep.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.VersionVacuum.Goal_CoprimeVacuumSweep.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_VersionVacuum_CoprimeVacuumSweep
