import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_49db87d686
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

namespace V1
theorem option_map_ext {α : Type} (o : Option α) (f g : α → Nat)
    (h : ∀ x, f x = g x) : (o.map f).getD 0 = (o.map g).getD 0 := by
  cases o with
  | none => simp
  | some x => simp [h]

theorem map_bind_getD {α β : Type} (o : Option α) (f : α → Option β)
    (g : β → Nat) :
    ((o.bind f).map g).getD 0 =
      (o.map (fun x => ((f x).map g).getD 0)).getD 0 := by
  cases o <;> simp

theorem run_cons (m : Machine) (q : Nat) (b : Bool) (bs : List Bool) :
    run m q (b :: bs) = (m.step q b).bind (fun q' => run m q' bs) := by
  cases h : m.step q b with
  | none => simp [run, h]
  | some q' => simp [run, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_49db87d686
