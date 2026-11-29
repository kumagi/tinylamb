import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_SlabReuse_SizeClassRefinement

/-!
Registers the existing checked result for `SlabReuse.SizeClassRefinement.Goal`.

Claim: Adding an intermediate size class cannot increase reserved bytes for an already supported trace.

```lean
def SizeClassRefinement.Goal : Prop := ∀ cs rs extra old, charge cs rs = some old →
  ∃ fresh, charge (extra::cs) rs = some fresh ∧ fresh ≤ old
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_SizeClassRefinement` and re-exported here so that
`SlabReuse_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_SizeClassRefinement

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SlabReuse.SizeClassRefinement.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SlabReuse.Goal_SizeClassRefinement.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SlabReuse_SizeClassRefinement
