import TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026
import TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles

/-!
Concurrency control must account for the modeled wait dependencies of SQL transactions.

Proved

- `StaleCleanup` — A late cleanup cannot cancel a newer wait from the same transaction
  with a fresh ticket.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_StaleCleanup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026.V1 (chain_succ mem_zip_fst mem_zip_of_mem_left mem_zip_snd rotate_perm)

open TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles






theorem sound : StaleCleanup.Goal := by
  intro g e old hne
  unfold install clearTicket edge
  simp
  exact Or.inl (fun h : e.ticket = old => hne h.symm)

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_StaleCleanup
