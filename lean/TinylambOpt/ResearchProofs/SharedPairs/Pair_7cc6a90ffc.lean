
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7cc6a90ffc

namespace V1
theorem dropWhile_eq_self {α : Type} (p : α → Bool) :
    ∀ xs : List α, (∀ x ∈ xs, p x = false) → xs.dropWhile p = xs
  | [], h => rfl
  | x :: xs, h => by
      simp [h x (by simp), dropWhile_eq_self p xs (fun y hy => h y (by simp [hy]))]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7cc6a90ffc
