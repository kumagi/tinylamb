import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8f8e17e107
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
theorem map_getElemD_range {α : Type} (d : α) (rs : List α) :
    (List.range rs.length).map (fun i => rs[i]?.getD d) = rs := by
  apply List.ext_getElem?
  intro i
  rw [List.getElem?_map]
  by_cases hi : i < rs.length
  · rw [List.getElem?_range hi]
    simp [List.getElem?_eq_getElem hi]
  · have hle : rs.length ≤ i := by omega
    have hnone : rs[i]? = none := List.getElem?_eq_none hle
    have hnoneRange : (List.range rs.length)[i]? = none := by
      exact List.getElem?_eq_none (by simpa using hle)
    rw [hnone, hnoneRange]
    simp

theorem zip_map_self {α β γ : Type} (f : α → β) (g : α → γ) : ∀ l : List α,
    (l.map f).zip (l.map g) = l.map (fun x => (f x, g x))
  | [] => rfl
  | x :: xs => by simp [zip_map_self f g xs]

theorem perm_isPerm (key : Key) (rs : List Row) :
    (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  have h := List.mergeSort_perm (rs.zipIdx)
    (fun (x : Row × Nat) (y : Row × Nat) =>
      let a := key x.1
      let b := key y.1
      a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2))))
  have h2 := h.map Prod.snd
  simpa [List.zipIdx_map_snd, List.range_eq_range'] using h2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8f8e17e107
