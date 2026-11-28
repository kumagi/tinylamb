import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7039d0d13c
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchProofs.Compression.Wire

namespace V1
theorem zipIdx_pairwise (i : Nat) (rs : List Row) :
    (rs.zipIdx i).Pairwise (fun x y : Row × Nat => x.2 ≤ y.2) := by
  induction rs generalizing i with
  | nil => simp
  | cons r rs ih =>
      rw [List.zipIdx_cons]
      simp only [List.pairwise_cons]
      constructor
      · intro y hy
        have hy' := List.le_snd_of_mem_zipIdx hy
        omega
      · exact ih (i + 1)

theorem rawSel_pairwise (rs : List Row) (p : Row → Bool) :
    (rs.zipIdx.filterMap (fun (r, j) => if p r then some j else none)).Pairwise
      (fun a b : Nat => a ≤ b) := by
  apply (zipIdx_pairwise 0 rs).filterMap
  intro a b hab j hj k hk
  by_cases hpa : p a.1
  · have hj' : a.2 = j := by simpa [hpa] using hj
    by_cases hpb : p b.1
    · have hk' : b.2 = k := by simpa [hpb] using hk
      omega
    · simp [hpb] at hk
  · simp [hpa] at hj

theorem filterMap_eq_filter_map (xs : List (Row × Nat)) (p : Row → Bool) :
    xs.filterMap (fun (r, j) => if p r then some j else none) =
      (xs.filter (fun x => p x.1)).map Prod.snd := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      rcases x with ⟨r, j⟩
      by_cases hpr : p r <;> simp [hpr, ih]

theorem filter_map_fst (xs : List (Row × Nat)) (p : Row → Bool) :
    (xs.filter (fun x => p x.1)).map Prod.fst = (xs.map Prod.fst).filter p := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      rcases x with ⟨r, j⟩
      by_cases hpr : p r <;> simp [hpr, ih]

theorem sel_map_eq (rs : List Row) (p : Row → Bool) :
    (rs.zipIdx.filterMap (fun (r, j) => if p r then some j else none)).map
        (fun j => rs[j]?.getD (0, 0)) = rs.filter p := by
  rw [filterMap_eq_filter_map]
  have hcong : ((rs.zipIdx.filter (fun x => p x.1)).map Prod.snd).map
      (fun j => rs[j]?.getD (0, 0)) = (rs.zipIdx.filter (fun x => p x.1)).map Prod.fst := by
    rw [List.map_map]
    apply List.map_congr_left
    intro x hx
    have hmem : x ∈ rs.zipIdx := (List.mem_filter.mp hx).1
    have hg : rs[x.2]? = some x.1 := (List.mem_zipIdx_iff_getElem?).1 hmem
    dsimp
    rw [hg]
    simp
  rw [hcong]
  simpa using (filter_map_fst rs.zipIdx p)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7039d0d13c
