import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2cf8974605
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
abbrev Rw := Nat × Nat

def leRow (x y : Rw) : Bool := x.1 < y.1 || (x.1 == y.1 && x.2 ≤ y.2)

theorem leRow_trans : ∀ a b c : Rw, leRow a b = true → leRow b c = true → leRow a c = true := by
  intro a b c hab hbc
  simp [leRow] at hab hbc ⊢
  omega

theorem leRow_total : ∀ a b : Rw, (leRow a b || leRow b a) = true := by
  intro a b
  simp [leRow]
  omega

theorem leRow_antisymm {a b : Rw} : leRow a b = true → leRow b a = true → a = b := by
  intro hab hba
  simp [leRow] at hab hba
  ext <;> omega

theorem getD_zipIdx (rs : List Rw) (ri : Rw × Nat) (h : ri ∈ rs.zipIdx) :
    rs[ri.2]?.getD (0, 0) = ri.1 := by
  rcases ri with ⟨r, i⟩
  have hm := List.mem_zipIdx h
  simp at hm
  have hg : rs[i]? = some rs[i] := List.getElem?_eq_getElem hm.1
  rw [hg]
  simpa using hm.2.symm

theorem map_fst_zipIdx (rs : List Rw) : (rs.zipIdx.map Prod.fst) = rs := by
  induction rs with
  | nil => simp
  | cons r rs ih => simp [List.zipIdx_cons]

theorem cons_append_perm (y : Rw) (xs ys : List Rw) :
    (y :: (xs ++ ys)).Perm (xs ++ y :: ys) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
      exact (List.Perm.swap a y (xs ++ ys)).trans (List.Perm.cons a ih)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2cf8974605
