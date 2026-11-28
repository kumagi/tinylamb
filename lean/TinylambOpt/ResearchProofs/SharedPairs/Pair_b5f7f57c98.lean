import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b5f7f57c98
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem fold_with_acc {σ : Type} (join : σ → σ → σ) (e : σ) (a : σ)
    (hleft : ∀ x, join e x = x) (hright : ∀ x, join x e = x)
    (hassoc : ∀ x y z, join (join x y) z = join x (join y z)) :
    ∀ L : List σ, L.foldl join a = join a (L.foldl join e) := by
  intro L
  induction L generalizing a with
  | nil => simp [hright]
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [hleft x]
      rw [ih (a := join a x)]
      rw [ih (a := x)]
      rw [hassoc]

theorem amend_general {σ : Type} (join : σ → σ → σ) (ref : List Nat → σ) (e : σ)
    (hleft : ∀ x, join e x = x) (hright : ∀ x, join x e = x)
    (hassoc : ∀ x y z, join (join x y) z = join x (join y z)) :
    ∀ (a : σ) (ps : List (List Nat)) i xs, i < ps.length →
      ((ps.set i xs).map ref).foldl join a =
        join (((ps.take i).map ref).foldl join a)
          (join (ref xs) (((ps.drop (i + 1)).map ref).foldl join e)) := by
  intro a ps
  induction ps generalizing a with
  | nil =>
      intro i xs hi
      simp at hi
  | cons p ps ih =>
      intro i xs hi
      cases i with
      | zero =>
          simp only [List.set_cons_zero, List.take_zero, List.map_cons, List.foldl_cons]
          rw [fold_with_acc join e (join a (ref xs)) hleft hright hassoc]
          exact hassoc a (ref xs) ((ps.map ref).foldl join e)
      | succ k =>
          have hk : k < ps.length := by simpa using hi
          simpa [List.set, List.take, List.drop] using ih (join a (ref p)) k xs hk

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b5f7f57c98
