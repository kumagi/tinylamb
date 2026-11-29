import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_ScanCache_WeightedCacheStackInclusion

/-!
Registers the existing checked result for `ScanCache.WeightedCacheStackInclusion.Goal`.

Claim: Increasing a byte cap never loses an LRU hit, even with blocks larger than the small cache.

```lean
def WeightedCacheStackInclusion.Goal : Prop := ∀ bytes a b trace, a ≤ b →
  (run bytes a [] trace).IsPrefix (run bytes b [] trace)
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_WeightedCacheStackInclusion` and re-exported here so that
`ScanCache_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_WeightedCacheStackInclusion

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ScanCache.WeightedCacheStackInclusion.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_WeightedCacheStackInclusion.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_WeightedCacheStackInclusion
