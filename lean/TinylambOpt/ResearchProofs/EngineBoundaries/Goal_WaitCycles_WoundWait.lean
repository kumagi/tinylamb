import TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026
import TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles

/-!
Concurrency control must account for the modeled wait dependencies of SQL transactions.

Proved

- `WoundWait` — The reverse strict ordering used for allowed wound-wait edges is
  acyclic too.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_WoundWait
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b9f4af3026.V1 (chain_succ mem_zip_fst mem_zip_of_mem_left mem_zip_snd rotate_perm)

open TinylambOpt.ResearchGoals.EngineBoundaries.WaitCycles






theorem sound : WoundWait.Goal := by
  intro g xs hall hcyc
  rcases hcyc with ⟨hne, hnod, hchain⟩
  let m := xs.min?.getD 0
  have hmin : xs.min? = some m := by
    change xs.min? = some (xs.min?.getD 0)
    cases hm : xs.min? with
    | none =>
        exfalso
        exact hne (List.min?_eq_none_iff.mp hm)
    | some x => simp [hm]
  have hmmem : m ∈ xs := (List.min?_eq_some_iff.mp hmin).1
  have hmbound : ∀ z ∈ xs, m ≤ z := (List.min?_eq_some_iff.mp hmin).2
  rcases chain_succ g xs m hchain hmmem with ⟨b, hb, hEdge⟩
  have hEdge' : ∃ e, edge g m = some e ∧ (e.holder == b) = true :=
    (Option.any_eq_true (fun e : Edge => e.holder == b) (edge g m)).mp hEdge
  rcases hEdge' with ⟨e, he, hebBool⟩
  have heb : e.holder = b := beq_iff_eq.mp hebBool
  have heg : e ∈ g := List.mem_of_find?_eq_some (by simpa [edge] using he)
  have hwlt : e.holder < e.waiter := hall e heg
  have hfind : List.find? (fun f : Edge => f.waiter == m) g = some e := by
    simpa [edge] using he
  have hb1 : (e.waiter == m) = true := List.find?_some (p := fun f : Edge => f.waiter == m) (a := e) hfind
  have hwait : e.waiter = m := beq_iff_eq.mp hb1
  have hbnd := hmbound b hb
  omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_WaitCycles_WoundWait
