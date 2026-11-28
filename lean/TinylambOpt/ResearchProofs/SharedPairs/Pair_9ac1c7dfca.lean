import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchProofs.Compression.Wire

namespace V1
theorem mem_perm_lt (key : Key) (rs : List Row) {i : Nat}
    (hi : i ∈ perm key rs) : i < rs.length := by
  unfold perm at hi
  simp only [List.mem_map, Prod.exists, exists_and_right, exists_eq_right] at hi
  obtain ⟨r, hr⟩ := hi
  rcases hr with ⟨b, hb⟩
  have hb2 : ((r, b), i) ∈ rs.zipIdx := (List.mergeSort_perm _ _).mem_iff.mp hb
  have hmem := List.mem_zipIdx hb2
  simpa using hmem.2.1

theorem perm_length (key : Key) (rs : List Row) : (perm key rs).length = rs.length := by
  unfold perm
  simp

theorem perm_perm_range (key : Key) (rs : List Row) :
    (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  let cmp := fun (x : Row × Nat) (y : Row × Nat) =>
    let a := key x.1; let b := key y.1
    a.1 < b.1 || (a.1==b.1 && (a.2 < b.2 || (a.2==b.2 && x.2≤y.2)))
  have hsort : (rs.zipIdx.mergeSort cmp).Perm rs.zipIdx := List.mergeSort_perm _ _
  have hmap : ((rs.zipIdx.mergeSort cmp).map Prod.snd).Perm (rs.zipIdx.map Prod.snd) :=
    hsort.map Prod.snd
  have hz : rs.zipIdx.map Prod.snd = List.range rs.length := by
    simp [List.zipIdx_map_snd, ← List.range_eq_range']
  simpa [hz] using hmap

theorem list_eq_map_range_getD {α : Type} (l : List α) (d : α) :
    l = (List.range l.length).map (fun i => l[i]?.getD d) := by
  apply List.ext_getElem
  · simp
  · intro i h1 h2
    simp only [List.length_map, List.length_range] at h2
    simp [List.getElem?_eq_getElem h2]

theorem filter_zipIdx_map_offset {α : Type} (p : List Nat) (f : Nat → Bool) (g : Nat → α) (k : Nat) :
    (((p.map g).zipIdx k).filter (fun (_, i) => f (p[i - k]?.getD 0))).map Prod.fst = (p.filter f).map g := by
  induction p generalizing k with
  | nil => simp
  | cons x xs ih =>
    have htail : List.filter (fun z : α × Nat => f ((x :: xs)[z.snd - k]?.getD 0)) ((List.map g xs).zipIdx (k + 1))
        = List.filter (fun z : α × Nat => f (xs[z.snd - (k + 1)]?.getD 0)) ((List.map g xs).zipIdx (k + 1)) := by
      apply List.filter_congr
      intro z hz
      have hlo : k + 1 ≤ z.snd := (List.mem_zipIdx (α := α) hz).1
      have hsub : z.snd - k = (z.snd - (k + 1)) + 1 := by omega
      simp [hsub]
    by_cases hx : f x = true
    · simp [hx, htail, ih (k + 1)]
    · have hx' : f x = false := by cases h : f x <;> simp_all
      simp [hx', htail, ih (k + 1)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca
