import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b8ac133eda
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
def d2 (x : Series) : Series := delta (delta x)

def shiftAffine (a c : Int) (x : Series) : Series :=
  x.zipIdx.map (fun (v, i) => v + a * (i : Int) + c)

theorem zipIdx_add (xs : Series) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun (v, i) => (v, i + m)) := by
  induction xs generalizing n with
  | nil => simp
  | cons a as ih =>
      simp only [List.zipIdx_cons, List.map_cons]
      congr 1
      simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using ih (n + 1)

theorem shiftAffine_cons (a c : Int) (v : Int) (xs : Series) :
    shiftAffine a c (v :: xs) = (v + c) :: shiftAffine a (c + a) xs := by
  unfold shiftAffine
  simp only [List.zipIdx_cons, List.map_cons]
  have hzip := zipIdx_add xs 0 1
  simp only [Nat.zero_add] at hzip
  rw [hzip]
  simp only [List.map_map]
  congr 1
  · simp
  · apply List.map_congr_left
    intro p hp
    rcases p with ⟨w, i⟩
    dsimp
    rw [Int.mul_add]
    simp
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b8ac133eda
