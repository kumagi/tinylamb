import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchProofs.Compression.Wire

namespace V1
theorem lg_mem_perm_lt (key : Key) (rs : List Row) {i : Nat}
    (hi : i ∈ perm key rs) : i < rs.length := by
  unfold perm at hi
  simp only [List.mem_map, Prod.exists, exists_eq_right] at hi
  obtain ⟨r, hr⟩ := hi
  rcases hr with ⟨b, hb⟩
  have hb2 : ((r, b), i) ∈ rs.zipIdx := (List.mergeSort_perm _ _).mem_iff.mp hb
  have hmem := List.mem_zipIdx hb2
  simpa using hmem.2.1

theorem lg_perm_length (key : Key) (rs : List Row) :
    (perm key rs).length = rs.length := by
  unfold perm
  simp

theorem lg_perm_perm_range (key : Key) (rs : List Row) :
    (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  let cmp := fun (x : Row × Nat) (y : Row × Nat) =>
    let a := key x.1
    let b := key y.1
    a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2)))
  have hsort : (rs.zipIdx.mergeSort cmp).Perm rs.zipIdx := List.mergeSort_perm _ _
  have hmap : ((rs.zipIdx.mergeSort cmp).map Prod.snd).Perm (rs.zipIdx.map Prod.snd) :=
    hsort.map Prod.snd
  have hz : rs.zipIdx.map Prod.snd = List.range rs.length := by
    simp [List.zipIdx_map_snd, ← List.range_eq_range']
  simpa [hz] using hmap

theorem lg_pairwise_fst_le_antisymm {l1 l2 : List (Nat × Nat)}
    (hp : l1.Perm l2)
    (h1 : l1.Pairwise (fun a b => a.1 ≤ b.1))
    (h2 : l2.Pairwise (fun a b => a.1 ≤ b.1))
    (hk : ∀ x ∈ l1, ∀ y ∈ l1, x.1 = y.1 → x = y) : l1 = l2 := by
  induction h1 generalizing l2 with
  | nil => exact hp.symm.eq_nil.symm
  | @cons a l ha hl ih =>
    cases l2 with
    | nil => exact absurd hp.eq_nil (by simp)
    | cons b l2 =>
      cases h2 with
      | cons hba_all htl =>
        have hbl : b ∈ a :: l := hp.symm.mem_iff.mp List.mem_cons_self
        have hab : a.1 ≤ b.1 := by
          cases hbl with
          | head => exact Nat.le_refl _
          | tail _ hm => exact ha b hm
        have hal2 : a ∈ b :: l2 := hp.mem_iff.mp List.mem_cons_self
        have hba : b.1 ≤ a.1 := by
          cases hal2 with
          | head => exact Nat.le_refl _
          | tail _ hm => exact hba_all a hm
        have hfst : a.1 = b.1 := Nat.le_antisymm hab hba
        have hab' : a = b := hk a List.mem_cons_self b (hp.symm.mem_iff.mp List.mem_cons_self) hfst
        subst hab'
        exact congrArg (List.cons a) (ih (List.Perm.cons_inv hp) htl (by
          intro x hx y hy hxy
          exact hk x (List.mem_cons_of_mem a hx) y (List.mem_cons_of_mem a hy) hxy))

theorem lg_range_tagged_pairwise {n : Nat} (f : Nat → Nat) :
    ((List.range n).map (fun j => (j, f j))).Pairwise (fun a b => a.1 ≤ b.1) := by
  rw [List.pairwise_map]
  exact List.pairwise_lt_range.imp (fun h => Nat.le_of_lt h)

theorem lg_range_tagged_fst_injective {n : Nat} (f : Nat → Nat) :
    ∀ x ∈ (List.range n).map (fun j => (j, f j)),
      ∀ y ∈ (List.range n).map (fun j => (j, f j)), x.1 = y.1 → x = y := by
  intro x hx y hy hxy
  simp only [List.mem_map, List.mem_range] at hx hy
  obtain ⟨i, _, rfl⟩ := hx
  obtain ⟨j, _, rfl⟩ := hy
  simp at hxy
  simp [hxy]

theorem lg_list_eq_map_range_getD {α : Type} (l : List α) (d : α) :
    l = (List.range l.length).map (fun i => l[i]?.getD d) := by
  apply List.ext_getElem
  · simp
  · intro i h1 h2
    simp only [List.length_map, List.length_range] at h2
    simp [List.getElem?_eq_getElem h2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02
