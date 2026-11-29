import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_SlabReuse_ClassInsertionMarginalSavings

/-!
Registers the existing checked result for `SlabReuse.ClassInsertionMarginalSavings.Goal`.

Claim: Evaluate class-table changes only on requests that cross the proposed class boundary.

```lean
def ClassInsertionMarginalSavings.Goal : Prop := ∀ cs rs x a b, charge cs rs = some a →
  charge (x::cs) rs = some b →
  a-b = (rs.map (fun n => if n ≤ x then (rounded cs n).getD x - x else 0)).sum
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_ClassInsertionMarginalSavings` and re-exported here so that
`SlabReuse_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_ClassInsertionMarginalSavings

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SlabReuse.ClassInsertionMarginalSavings.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_ClassInsertionMarginalSavings.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_ClassInsertionMarginalSavings
