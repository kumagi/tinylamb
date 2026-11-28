import TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e3aa1f4bc0
open TinylambOpt.ResearchGoals.JitKernels.DeltaLaneScan

namespace V1
theorem map_congr' {α β : Type} (f g : α → β) (l : List α)
    (h : ∀ x ∈ l, f x = g x) : List.map f l = List.map g l := by
  induction l with
  | nil => rfl
  | cons a t ih =>
      rw [List.map_cons, List.map_cons, h a (by simp),
        ih (fun x hx => h x (by simp [hx]))]

theorem zipIdx_succ (l : List Int) (i : Nat) :
    l.zipIdx (i+1) = (l.zipIdx i).map (fun p => (p.1, p.2 + 1)) := by
  induction l generalizing i with
  | nil => rfl
  | cons a as ih => rw [List.zipIdx_cons, List.zipIdx_cons, List.map_cons, ih (i+1)]

theorem zipIdx_head (d : Int) (t : List Int) :
    (d :: t).zipIdx = (d, 0) :: List.map (fun p : Int × Nat => (p.1, p.2 + 1)) (List.zipIdx t) := by
  rw [List.zipIdx_cons, zipIdx_succ]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e3aa1f4bc0
