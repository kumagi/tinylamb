import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_ScanCache_OversizeReadBypass

/-!
Registers the existing checked result for `ScanCache.OversizeReadBypass.Goal`.

Claim: An oversized one-pass block can bypass insertion without losing any hits in the remainder of the trace.

```lean
def OversizeReadBypass.Goal : Prop := ∀ bytes cap cache k tail, cap < bytes k →
  demandMisses bytes cap cache tail ≤ demandMisses bytes cap (touch bytes cap cache k) tail
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_OversizeReadBypass` and re-exported here so that
`ScanCache_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_OversizeReadBypass

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.ScanCache.OversizeReadBypass.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.ScanCache.Goal_OversizeReadBypass.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_ScanCache_OversizeReadBypass
