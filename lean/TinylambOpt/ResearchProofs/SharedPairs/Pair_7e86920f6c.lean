import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.GiniDistance

namespace V1
def rowsOf : Nat → List Int → List (List Int)
  | 0, _ => [[]]
  | n + 1, pool => pool.flatMap (fun r => (rowsOf n pool).map (r :: ·))

def smallPool : List Int := [-2, -1, 0, 1, 2]

theorem zipIdx_succ (ys : Series) (i : Nat) :
    ys.zipIdx (i + 1) = (ys.zipIdx i).map (fun (v, j) => (v, j + 1)) := by
  induction ys generalizing i with
  | nil => simp
  | cons a ys ih =>
      rw [List.zipIdx_cons, List.zipIdx_cons, ih (i + 1)]
      simp

theorem pairs_cons (a : Int) (ys : Series) :
    pairs (a :: ys) = ys.map (fun b => (a, b)) ++ pairs ys := by
  unfold pairs
  rw [List.zipIdx_cons]
  simp only [List.flatMap_cons, Nat.zero_add, List.drop_one]
  congr 1
  rw [zipIdx_succ ys 0]
  simp only [List.flatMap_map]
  simp

theorem measure_cons (a : Int) (ys : Series) :
    GiniDistance.measure (a :: ys) =
      (ys.map (fun b => distance a b)).sum + GiniDistance.measure ys := by
  unfold GiniDistance.measure
  rw [pairs_cons, List.map_append, List.sum_append]
  congr 1
  rw [List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro b hb
  rfl

theorem sum_map_add {α : Type} (xs : List α) (f g : α → Int) :
    (xs.map (fun x => f x + g x)).sum = (xs.map f).sum + (xs.map g).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      grind

theorem sum_map_const {α : Type} (xs : List α) (c : Int) :
    (xs.map (fun _ => c)).sum = (xs.length : Int) * c := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons, Int.natCast_add,
        Int.natCast_one]
      rw [ih]
      grind

theorem sum_map_sub_const (ys : Series) (a : Int) :
    (ys.map (fun b => b - a)).sum = ys.sum - (ys.length : Int) * a := by
  have h := sum_map_add ys (fun b : Int => b) (fun _ : Int => -a)
  rw [sum_map_const] at h
  simp at h
  rw [show (ys.map (fun b => b - a)).sum = (ys.map (fun b => b + (-a))).sum by
    apply congrArg List.sum
    apply List.map_congr_left
    intro b hb
    omega]
  rw [h]
  grind

theorem distance_of_le (a b : Int) (h : a ≤ b) : distance a b = b - a := by
  unfold distance
  have hnn : 0 ≤ b - a := by omega
  exact Int.natAbs_of_nonneg hnn

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c
