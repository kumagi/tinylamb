import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_WaitQueue_CancelMonotoneWait

/-!
Registers the existing checked result for `WaitQueue.CancelMonotoneWait.Goal`.

Claim: Canceling older transactions can combine reader cohorts but cannot increase any surviving ticket's turn count.

```lean
def CancelMonotoneWait.Goal : Prop := ∀ q owner gen t, t ∈ cancel owner gen q →
  waitTurns (cancel owner gen q) t ≤ waitTurns q t
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WaitQueue.Goal_CancelMonotoneWait` and re-exported here so that
`WaitQueue_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_WaitQueue_CancelMonotoneWait

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.WaitQueue.CancelMonotoneWait.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WaitQueue.Goal_CancelMonotoneWait.Scratch.CancelMonotoneWait.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_WaitQueue_CancelMonotoneWait
