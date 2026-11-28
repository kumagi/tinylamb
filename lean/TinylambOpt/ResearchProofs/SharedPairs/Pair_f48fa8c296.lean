
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f48fa8c296

namespace V1
theorem sum_map_filter_add_not (f : Nat → Nat) (p : Nat → Bool) (l : List Nat) :
    ((l.filter p).map f).sum + ((l.filter (fun x => !p x)).map f).sum = (l.map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
    cases hp : p x <;> simp [List.filter, hp, ih, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f48fa8c296
