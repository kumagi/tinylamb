import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_WaitQueue_OldestReaderRetirementHorizon

/-!
Registers the existing checked result for `WaitQueue.OldestReaderRetirementHorizon.Goal`.

Claim: If the oldest reader remains pinned, the retirement horizon is unchanged even when younger readers complete.

```lean
def OldestReaderRetirementHorizon.Goal : Prop := ∀ q owner gen oldest,
  ((q.filter (fun t => !t.writer)).map Ticket.generation).min? = some oldest →
  (∃ t ∈ cancel owner gen q, t.writer = false ∧ t.generation = oldest) →
  (((cancel owner gen q).filter (fun t => !t.writer)).map Ticket.generation).min? = some oldest
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WaitQueue.Goal_OldestReaderRetirementHorizon` and re-exported here so that
`WaitQueue_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_WaitQueue_OldestReaderRetirementHorizon

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.WaitQueue.OldestReaderRetirementHorizon.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.WaitQueue.Goal_OldestReaderRetirementHorizon.Scratch.OldestReaderRetirementHorizon.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_WaitQueue_OldestReaderRetirementHorizon
