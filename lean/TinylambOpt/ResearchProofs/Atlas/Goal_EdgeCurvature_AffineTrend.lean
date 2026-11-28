import TinylambOpt.ResearchProofs.SharedPairs.Pair_b8ac133eda
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `EdgeCurvature.AffineTrend` — `∀ x (a b : Int), measure (x.zipIdx.map (fun (v,i) =>
  v+a*i+b)) = measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_EdgeCurvature_AffineTrend
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b8ac133eda.V1 (d2 shiftAffine shiftAffine_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

private theorem adj_cons₂ (a b : Int) (xs : Series) :
    adj (a :: b :: xs) = (a, b) :: adj (b :: xs) := by
  simp [adj]

private theorem delta_cons₂ (a b : Int) (xs : Series) :
    delta (a :: b :: xs) = (b - a) :: delta (b :: xs) := by
  simp [delta, adj_cons₂]


private theorem d2_cons₃ (a b c : Int) (xs : Series) :
    d2 (a :: b :: c :: xs) = (c - 2*b + a) :: d2 (b :: c :: xs) := by
  unfold d2
  rw [delta_cons₂ a b (c :: xs)]
  rw [delta_cons₂ b c xs]
  rw [delta_cons₂ (b - a) (c - b) (delta (c :: xs))]
  simp
  omega




private theorem d2_shiftAffine (a c : Int) (x : Series) :
    d2 (shiftAffine a c x) = d2 x := by
  induction x generalizing c with
  | nil => simp [d2, shiftAffine, delta, adj]
  | cons v xs ih =>
      cases xs with
      | nil => simp [d2, shiftAffine, delta, adj]
      | cons w xs =>
          cases xs with
          | nil => simp [d2, shiftAffine, delta, adj]
          | cons u xs =>
              rw [shiftAffine_cons a c v (w :: u :: xs)]
              rw [shiftAffine_cons a (c + a) w (u :: xs)]
              rw [shiftAffine_cons a (c + a + a) u xs]
              rw [d2_cons₃]
              have htail := ih (c + a)
              rw [shiftAffine_cons a (c + a) w (u :: xs)] at htail
              rw [shiftAffine_cons a (c + a + a) u xs] at htail
              rw [htail]
              congr 1
              dsimp
              omega

theorem sound_EdgeCurvature_AffineTrend : EdgeCurvature.AffineTrend.Goal := by
  intro x a b
  change ((d2 (x.zipIdx.map (fun (v, i) => v + a * (i : Int) + b))).map (fun v => v ^ 2)).sum =
    ((d2 x).map (fun v => v ^ 2)).sum
  rw [show (x.zipIdx.map (fun (v, i) => v + a * (i : Int) + b)) = shiftAffine a b x by rfl]
  rw [d2_shiftAffine]

end TinylambOpt.ResearchProofs.Atlas.Goal_EdgeCurvature_AffineTrend
