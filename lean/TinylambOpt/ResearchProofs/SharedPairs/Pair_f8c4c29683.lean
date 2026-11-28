
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683

namespace V1
theorem filter_subset {α : Type} (p q : α → Bool) :
    ∀ (xs : List α), (∀ r ∈ xs, q r → p r) → (xs.filter p).filter q = xs.filter q
  | [], _ => rfl
  | a :: l, h => by
    by_cases hq : q a
    · have hp : p a := h a (List.Mem.head l) hq
      simp [hq, hp, filter_subset p q l (fun r rl => h r (List.Mem.tail a rl))]
    · by_cases hp : p a
      · simp [hq, hp, filter_subset p q l (fun r rl => h r (List.Mem.tail a rl))]
      · simp [hq, hp, filter_subset p q l (fun r rl => h r (List.Mem.tail a rl))]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f8c4c29683
