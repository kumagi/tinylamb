import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_SlabReuse_LargerArenaTraceMonotonicity

/-!
Registers the existing checked result for `SlabReuse.LargerArenaTraceMonotonicity.Goal`.

Claim: Growing individual holes preserves first-fit admission even if a request now lands in an earlier hole.

```lean
def LargerArenaTraceMonotonicity.Goal : Prop := ∀ (a b : List Nat) rs, a.length = b.length → (∀ p ∈ a.zip b, p.1 ≤ p.2) →
  (place a rs).isSome = true → (place b rs).isSome = true
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_LargerArenaTraceMonotonicity` and re-exported here so that
`SlabReuse_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_LargerArenaTraceMonotonicity

theorem refute : ¬ TinylambOpt.ResearchGoals.ResourcePolicies.SlabReuse.LargerArenaTraceMonotonicity.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_LargerArenaTraceMonotonicity.refute

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_LargerArenaTraceMonotonicity
