import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_ScanCache_OnlineCacheShrink

/-!
Registers the existing checked result for `ScanCache.OnlineCacheShrink.Goal`.

Claim: A cap reduction can trim the current prefix; a reduced cache from startup has the same resident ids.

```lean
def OnlineCacheShrink.Goal : Prop := ∀ bytes a b trace, a ≤ b →
  fit bytes a (run bytes b [] trace) = run bytes a [] trace
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_OnlineCacheShrink` and re-exported here so that
`ScanCache_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_OnlineCacheShrink

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ScanCache.OnlineCacheShrink.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_OnlineCacheShrink.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_OnlineCacheShrink
