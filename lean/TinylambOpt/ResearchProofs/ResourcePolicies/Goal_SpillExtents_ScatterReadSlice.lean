import TinylambOpt.ResearchProofs.Batch5.Proof_ResourcePolicies_SpillExtents_ScatterReadSlice

/-!
Registers the existing checked result for `SpillExtents.ScatterReadSlice.Goal`.

Claim: Copying a live extent need only move the byte span overlapping a request, including the final partial block.

```lean
def ScatterReadSlice.Goal : Prop := ∀ (chunks : List (List Nat)) start len,
  let bases := (chunks.map List.length).scanl (·+·) 0
  let selected := (bases.zip chunks).flatMap (fun (p,bs) =>
    ((bs.drop (start-p)).take (start+len-max p start)))
  selected = (chunks.flatten.drop start).take len
```

The theorem is contributed by `TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ScatterReadSlice` and re-exported here so that
`SpillExtents_All.lean` registers the goal. SQL execution may rely on the
modeled result only under the assumptions stated above.
-/

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SpillExtents_ScatterReadSlice

theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SpillExtents.ScatterReadSlice.Goal :=
  TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SpillExtents.Goal_ScatterReadSlice.sound

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_SpillExtents_ScatterReadSlice
