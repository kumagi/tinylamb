import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_2c6e2029bd
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem max?_some_of_ne_nil : ∀ {xs : List Nat}, xs ≠ [] → ∃ m, xs.max? = some m := by
  intro xs
  cases xs with
  | nil => simp
  | cons a as =>
      intro _
      rw [List.max?_cons]
      exact ⟨as.max?.elim a (max a), rfl⟩

theorem certificate_tail (p : Predict) (side : Nat → Int) (i : Nat) (h : List Int)
    (x : Int) (xs : List Int) (w : Nat) (hc : certificate p side i h (x :: xs) w) :
    certificate p side (i + 1) (x :: h) xs w := by
  intro j hj
  have hsource := hc (j + 1) (by simpa using hj)
  dsimp [certificate] at hsource ⊢
  simpa [List.take_succ_cons, List.reverse_cons, List.append_assoc,
    Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hsource

theorem encode_length (p : Predict) (side : Nat → Int) (i : Nat) (h : List Int) :
    ∀ xs, (encode p side i h xs).length = xs.length := by
  intro xs
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih => simp [encode, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_2c6e2029bd
