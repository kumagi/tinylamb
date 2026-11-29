import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_ScanCache_DisjointScanPollution

/-!
Registers the existing checked result for `ScanCache.DisjointScanPollution.Goal`.

Claim: Bypass a disjoint one-pass scan before returning to the hot set; compare misses on the subsequent workload.

```lean
def DisjointScanPollution.Goal : Prop := ∀ bytes cap warm scan probes,
  (∀ k ∈ scan, ¬ k ∈ probes) →
  demandMisses bytes cap (run bytes cap [] warm) probes ≤
    demandMisses bytes cap (run bytes cap (run bytes cap [] warm) scan) probes
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_DisjointScanPollution` and re-exported here so that
`ScanCache_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_DisjointScanPollution

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ScanCache.DisjointScanPollution.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_DisjointScanPollution.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_DisjointScanPollution
