import TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026
import TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles

/-!
Concurrency control must account for the modeled wait dependencies of SQL transactions.

Proved

- `LocalRevalidation` — Recheck just the outgoing edges of the recorded cycle before
  using it.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_LocalRevalidation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026.V1 (chain_succ mem_zip_fst mem_zip_of_mem_left mem_zip_snd rotate_perm)

open TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles






theorem sound : LocalRevalidation.Goal := by
  intro old live xs hcy hre
  rcases hcy with ⟨hne, hnod, hchain⟩
  refine ⟨hne, hnod, ?_⟩
  unfold chain at hchain ⊢
  apply List.all_eq_true.mpr
  intro p hp
  rcases p with ⟨w,b⟩
  have hw : w ∈ xs := mem_zip_fst hp
  have hpold := (List.all_eq_true.mp hchain) (w,b) hp
  have hold : Option.any (fun e => e.holder == b) (edge old w) = true := by simpa using hpold
  cases heqold : edge old w with
  | none => simp [heqold] at hold
  | some eo =>
      simp [heqold] at hold
      have hbEq : eo.holder = b := hold
      have hmapeq := hre w hw
      have hmapeq' : (edge live w).map Edge.holder = some eo.holder := by
        rw [← hmapeq, heqold]
        simp
      cases heqlive : edge live w with
      | none => simp [heqlive] at hmapeq'
      | some el =>
          simp [heqlive] at hmapeq'
          have hholder : el.holder = eo.holder := hmapeq'
          simp [heqlive, hholder, hbEq]

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_LocalRevalidation
