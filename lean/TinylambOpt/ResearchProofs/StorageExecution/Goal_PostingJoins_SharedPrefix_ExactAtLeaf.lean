import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SharedPrefix.ExactAtLeaf` — `∀ u x, x<u → search.spans u 0 x=[(x,x+1)]`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_ExactAtLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3.V1 (optional_eq)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix

/-! At t = 0 the shared-prefix bucket width is `2^0 = 1`, so the only
bucket intersected with `[0,u)` is the singleton `[x, x+1)` whenever
`x < u`. -/

-- sanity checks on small inputs (hypothesis x < u is satisfied)
#eval (search.spans 10 0 0)
#eval (search.spans 10 0 3)
#eval (search.spans 10 0 9)
#eval (search.spans 1 0 0)


example : ∀ u x, x < u → search.spans u 0 x = [(x, x + 1)] := by
  intro u x hux
  have hs : x + 1 ≤ u := by omega
  simp [search, optional_eq, Nat.min_eq_right hs]

theorem sound_ExactAtLeaf : SharedPrefix.ExactAtLeaf.Goal := by
  intro u x hux
  have hs : x + 1 ≤ u := by omega
  simp [search, optional_eq, Nat.min_eq_right hs]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_ExactAtLeaf
