import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_ScanCache_PrefetchPinAdmission

/-!
Registers the existing checked result for `ScanCache.PrefetchPinAdmission.Goal`.

Claim: The next probe after speculative prefetch must still hit if the prefetch and the entire old prefix fit together.

```lean
def PrefetchPinAdmission.Goal : Prop := ∀ bytes cap cache incoming k, k ∈ cache → cache.Nodup →
  (cache.map bytes).sum + (incoming.map bytes).sum ≤ cap → k ∈ run bytes cap cache incoming
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_PrefetchPinAdmission` and re-exported here so that
`ScanCache_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_PrefetchPinAdmission

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ScanCache.PrefetchPinAdmission.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_PrefetchPinAdmission.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_PrefetchPinAdmission
