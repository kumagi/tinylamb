import TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5
import TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d9a5b0f060

/-!
Partitioning for a spillable SQL operator must satisfy the modeled size or resource
bound for its partitions.

Proved

- `LeafBag` — A repartition changes order but preserves the entire input multiset.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_RadixBudget_LeafBag
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d9a5b0f060.V1 (bucket_split_perm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5.V1 (perm_cons_append)

open TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget



theorem sound : LeafBag.Goal := by
  intro b d rs
  induction d generalizing rs with
  | zero => simp [leaves]
  | succ d ih =>
      by_cases hsmall : size rs ≤ b
      · simp [leaves, hsmall]
      · simp [leaves, hsmall]
        have side : ∀ s : Bool,
            ((if bucket d s rs = [] then [] else
                if b < size (bucket d s rs) ∧ stagnant (size (bucket d s rs)) (size rs) then
                  [⟨bucket d s rs, true⟩]
                else leaves b d (bucket d s rs)).flatMap Leaf.rows).Perm (bucket d s rs) := by
          intro s
          by_cases he : bucket d s rs = []
          · simp [he]
          · by_cases hs : b < size (bucket d s rs) ∧
                stagnant (size (bucket d s rs)) (size rs) = true
            · simp [he, hs]
            · simpa [he, hs] using ih (bucket d s rs)
        have ht := side true
        have hf := side false
        exact (List.Perm.append hf ht).trans (bucket_split_perm d rs)

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_RadixBudget_LeafBag
