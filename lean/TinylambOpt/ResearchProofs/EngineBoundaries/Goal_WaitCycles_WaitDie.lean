import TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026
import TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles

/-!
Concurrency control must account for the modeled wait dependencies of SQL transactions.

Proved

- `WaitDie` — Timestamp-ordered wait-die edges cannot form a closed wait chain.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_WaitDie
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026.V1 (chain_succ mem_zip_fst mem_zip_of_mem_left mem_zip_snd rotate_perm)

open TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles






theorem sound : WaitDie.Goal := by
  intro g xs hall hcyc
  rcases hcyc with ⟨hne, hnod, hchain⟩
  let M := xs.max?.getD 0
  have hmax : xs.max? = some M := by
    change xs.max? = some (xs.max?.getD 0)
    cases hm : xs.max? with
    | none =>
        exfalso
        exact hne (List.max?_eq_none_iff.mp hm)
    | some m => simp [hm]
  have hMmem : M ∈ xs := (List.max?_eq_some_iff.mp hmax).1
  have hMbound : ∀ z ∈ xs, z ≤ M := (List.max?_eq_some_iff.mp hmax).2
  rcases chain_succ g xs M hchain hMmem with ⟨b, hb, hEdge⟩
  have hEdge' : ∃ e, edge g M = some e ∧ (e.holder == b) = true :=
    (Option.any_eq_true (fun e : Edge => e.holder == b) (edge g M)).mp hEdge
  rcases hEdge' with ⟨e, he, hebBool⟩
  have heb : e.holder = b := beq_iff_eq.mp hebBool
  have heg : e ∈ g := List.mem_of_find?_eq_some (by simpa [edge] using he)
  have hwlt : e.waiter < e.holder := hall e heg
  have hfind : List.find? (fun f : Edge => f.waiter == M) g = some e := by
    simpa [edge] using he
  have hb1 : (e.waiter == M) = true := List.find?_some (p := fun f : Edge => f.waiter == M) (a := e) hfind
  have hwait : e.waiter = M := beq_iff_eq.mp hb1
  have hbnd := hMbound b hb
  omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_WaitDie
