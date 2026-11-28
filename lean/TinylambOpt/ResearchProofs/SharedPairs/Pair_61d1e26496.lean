import TinylambOpt.ResearchGoals.JitKernels.ParallelMoves

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_61d1e26496
open TinylambOpt.ResearchGoals.JitKernels.ParallelMoves

namespace V1
def pcopy (s file : File) (u : List Move) : File :=
  u.foldl (fun acc (d, r) => put acc d (s r)) file

theorem put_apply (s : File) (d v r : Nat) :
    put s d v r = if r == d then v else s r := rfl

theorem put_same (s : File) (d v : Nat) : put s d v d = v := by
  simp [put_apply]

theorem put_other (s : File) (d v r : Nat) (h : r ≠ d) : put s d v r = s r := by
  simp [put_apply, h]

theorem put_comm (s : File) (d₁ d₂ v₁ v₂ : Nat) (h : d₁ ≠ d₂) :
    put (put s d₁ v₁) d₂ v₂ = put (put s d₂ v₂) d₁ v₁ := by
  funext r
  by_cases h₁ : r = d₁
  · have L : put (put s d₁ v₁) d₂ v₂ r = v₁ := by
      rw [put_other (put s d₁ v₁) d₂ v₂ r (fun he => h (h₁.symm.trans he)), h₁, put_same]
    have R : put (put s d₂ v₂) d₁ v₁ r = v₁ := by
      rw [h₁, put_same]
    rw [L, R]
  · by_cases h₂ : r = d₂
    · have L : put (put s d₁ v₁) d₂ v₂ r = v₂ := by
        rw [h₂, put_same]
      have R : put (put s d₂ v₂) d₁ v₁ r = v₂ := by
        rw [h₂, put_other (put s d₂ v₂) d₁ v₁ d₂ (fun he => h he.symm), put_same]
      rw [L, R]
    · have L : put (put s d₁ v₁) d₂ v₂ r = s r := by
        rw [put_other (put s d₁ v₁) d₂ v₂ r h₂, put_other s d₁ v₁ r h₁]
      have R : put (put s d₂ v₂) d₁ v₁ r = s r := by
        rw [put_other (put s d₂ v₂) d₁ v₁ r h₁, put_other s d₂ v₂ r h₂]
      rw [L, R]

theorem pcopy_cons (s file : File) (m : Move) (u : List Move) :
    pcopy s file (m :: u) = pcopy s (put file m.1 (s m.2)) u := rfl

theorem pcopy_nil (s file : File) : pcopy s file [] = file := rfl

theorem pcopy_eq_parallelCopy (s : File) (u : List Move) :
    parallelCopy s u = pcopy s s u := rfl

theorem serial_nil (s : File) : serial s [] = s := rfl

theorem serial_cons (s : File) (m : Move) (u : List Move) :
    serial s (m :: u) = serial (put s m.1 (s m.2)) u := rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_61d1e26496
