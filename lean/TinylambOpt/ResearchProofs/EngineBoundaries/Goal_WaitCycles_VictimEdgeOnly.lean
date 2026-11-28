import TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026
import TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles

/-!
Concurrency control must account for the modeled wait dependencies of SQL transactions.

Refuted by counterexample

- `VictimEdgeOnly` — The victim still waiting on its old holder alone validates a stale
  detector snapshot.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_VictimEdgeOnly
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026.V1 (chain_succ mem_zip_fst mem_zip_of_mem_left mem_zip_snd rotate_perm)

open TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles






theorem refute : ¬ VictimEdgeOnly.Goal := by
  intro h
  have hcyc1 : cycle [⟨1,2,1⟩,⟨2,1,1⟩] [1,2] := by simp [cycle, chain, edge]
  have hmx : [1,2].max? = some (2:Nat) := by rfl
  have heq : edge [⟨1,3,9⟩,⟨2,1,1⟩] 2 = edge [⟨1,2,1⟩,⟨2,1,1⟩] 2 := by rfl
  have hh := h [⟨1,2,1⟩,⟨2,1,1⟩] [⟨1,3,9⟩,⟨2,1,1⟩] [1,2] 2 hcyc1 hmx heq
  have hbad : ¬ cycle [⟨1,3,9⟩,⟨2,1,1⟩] [1,2] := by simp [cycle, chain, edge]
  exact hbad hh

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_VictimEdgeOnly
