import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `TiePairs.CollisionPenalty` — `∀ x (f : Int → Int), measure (x.map f) - measure x =
  (pairs x).countP (fun (a,b) => a != b && f a == f b)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TiePairs_CollisionPenalty
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (countP_map_comp flatMap_map pairs_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TiePairs





private def penaltyCount (x : Series) (f : Int → Int) : Nat :=
  (pairs x).countP (fun p => p.1 != p.2 && f p.1 == f p.2)

private theorem measure_cons (a : Int) (xs : Series) :
    TiePairs.measure (a :: xs) = (xs.countP (fun b => a == b) : Int) + TiePairs.measure xs := by
  unfold TiePairs.measure
  rw [pairs_cons, List.countP_append, countP_map_comp]
  simp

private theorem mapped_measure_cons (a : Int) (xs : Series) (f : Int → Int) :
    TiePairs.measure (f a :: xs.map f) =
      (xs.countP (fun b => f a == f b) : Int) + TiePairs.measure (xs.map f) := by
  rw [measure_cons]
  rw [countP_map_comp]

private theorem penalty_cons (a : Int) (xs : Series) (f : Int → Int) :
    penaltyCount (a :: xs) f = xs.countP (fun b => a != b && f a == f b) + penaltyCount xs f := by
  unfold penaltyCount
  rw [pairs_cons, List.countP_append, countP_map_comp]

private theorem countP_congruence_split (xs : List Int) (a : Int) (f : Int → Int) :
    xs.countP (fun b => f a == f b) =
      xs.countP (fun b => a == b) + xs.countP (fun b => a != b && f a == f b) := by
  induction xs with
  | nil => rfl
  | cons b bs ih =>
      simp only [List.countP_cons]
      rw [ih]
      by_cases hab : a = b
      · subst b
        simp
        omega
      · by_cases hfab : f a = f b
        · simp [hab, hfab, beq_iff_eq]
          omega
        · simp [hab, hfab, beq_iff_eq]

theorem sound_TiePairs_CollisionPenalty : TiePairs.CollisionPenalty.Goal := by
  intro x f
  change TiePairs.measure (x.map f) - TiePairs.measure x = (penaltyCount x f : Int)
  induction x with
  | nil => rfl
  | cons a xs ih =>
      simp only [List.map_cons]
      rw [mapped_measure_cons, measure_cons, penalty_cons]
      change ((xs.countP (fun b => f a == f b) : Int) + TiePairs.measure (List.map f xs)) -
          ((xs.countP (fun b => a == b) : Int) + TiePairs.measure xs) =
        ((xs.countP (fun b => a != b && f a == f b) + penaltyCount xs f : Nat) : Int)
      have hsplit := countP_congruence_split xs a f
      have hsplit' : (xs.countP (fun b => f a == f b) : Int) =
          (xs.countP (fun b => a == b) : Int) +
            (xs.countP (fun b => a != b && f a == f b) : Int) := by
        exact_mod_cast hsplit
      change (xs.countP (fun b => f a == f b) : Int) + TiePairs.measure (List.map f xs) -
          ((xs.countP (fun b => a == b) : Int) + TiePairs.measure xs) =
        (xs.countP (fun b => a != b && f a == f b) : Int) + (penaltyCount xs f : Int)
      omega

end TinylambOpt.ResearchProofs.Atlas.Goal_TiePairs_CollisionPenalty
