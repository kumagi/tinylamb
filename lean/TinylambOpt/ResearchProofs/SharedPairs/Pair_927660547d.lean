import TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_927660547d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02.V1 (lg_list_eq_map_range_getD lg_mem_perm_lt lg_pairwise_fst_le_antisymm lg_perm_length lg_perm_perm_range lg_range_tagged_fst_injective lg_range_tagged_pairwise)
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchProofs.Compression.Wire

namespace V1
theorem lg_lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  unfold width
  by_cases h : n == 0
  · simp at h
    subst h
    decide
  · simp [h]
    have hn : 0 < n := Nat.pos_of_ne_zero (by simpa using h)
    have h1 : n < 2 ^ (n.log2 + 1) := Nat.lt_log2_self
    simpa [Nat.pow_succ, Nat.mul_comm, Nat.mul_left_comm] using h1

theorem lg_perm_bound (key : Key) (rs : List Row) :
    ∀ x ∈ perm key rs, x < 2 ^ width (rs.length - 1) := by
  intro x hx
  have hxlt : x < rs.length := lg_mem_perm_lt key rs hx
  have : rs.length - 1 < 2 ^ width (rs.length - 1) := lg_lt_two_pow_width (rs.length - 1)
  omega

theorem lg_pack_bytes_lt (w : Nat) (xs : List Nat) :
    ∀ b ∈ pack w xs, b < 256 := by
  intro b hb
  unfold pack little at hb
  simp only [List.mem_map, List.mem_range] at hb
  obtain ⟨i, _, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide)

theorem lg_ordinal_eq_getElem (key : Key) (rs : List Row) (i : Nat)
    (hi : i < rs.length) :
    ordinal key rs i = (perm key rs)[i]'(by rw [lg_perm_length]; exact hi) := by
  unfold ordinal side
  let w := width (rs.length - 1)
  let xs := perm key rs
  have hbound : ∀ x ∈ xs, x < 2 ^ w := lg_perm_bound key rs
  have hbs : ∀ b ∈ pack w xs, b < 256 := lg_pack_bytes_lt w xs
  rw [sound_LocalRead (pack w xs) w i hbs]
  have hpi := sound_PackedInverse w xs hbound
  have hi' : i < xs.length := by rw [lg_perm_length]; exact hi
  have hmap := congrArg (fun l => l[i]?) hpi
  simp only [List.getElem?_map, List.getElem?_range, hi', Option.map_some] at hmap
  have hget : get (pack w xs) w i = xs[i]'hi' := by
    have := hmap.symm
    simp [List.getElem?_eq_getElem hi'] at this
    exact this.symm
  exact hget

theorem lg_ordinal_eq_getD (key : Key) (rs : List Row) (i : Nat)
    (hi : i < rs.length) :
    ordinal key rs i = (perm key rs)[i]?.getD 0 := by
  rw [lg_ordinal_eq_getElem key rs i hi]
  rw [List.getElem?_eq_getElem (by rw [lg_perm_length]; exact hi)]
  simp

theorem lg_lateGather (key : Key) : lateGather key := by
  intro rs project
  unfold unravel
  let n := rs.length
  let f := fun (j : Nat) => project (rs[j]?.getD (0,0))
  let L := (List.range n).map (fun i => (ordinal key rs i, ((physical key rs).map project)[i]?.getD 0))
  let M := (List.range n).map (fun j => (j, f j))
  have hpperm : (perm key rs).Perm (List.range n) := lg_perm_perm_range key rs
  have hpn : (perm key rs).length = n := lg_perm_length key rs
  have hpermLM : L.Perm M := by
    have hL : L = (perm key rs).map (fun j => (j, project (rs[j]?.getD (0,0)))) := by
      apply List.ext_getElem
      · simp [L, hpn]
      · intro i h1 h2
        simp [L] at h1
        have hi : i < n := h1
        have hip : i < (perm key rs).length := by omega
        simp only [L, List.getElem_map, List.getElem_range]
        apply Prod.ext
        · simp [lg_ordinal_eq_getD key rs i hi, List.getElem?_eq_getElem hip]
        · simp only [List.getElem?_map, physical, List.getElem?_map]
          have hpi : (perm key rs)[i]? = some ((perm key rs)[i]'hip) := List.getElem?_eq_getElem hip
          simp [hpi]
    rw [hL]
    exact hpperm.map (fun j => (j, project (rs[j]?.getD (0,0))))
  have hpairM : M.Pairwise (fun a b => a.1 ≤ b.1) := lg_range_tagged_pairwise f
  have hfstM : ∀ x ∈ M, ∀ y ∈ M, x.1 = y.1 → x = y := lg_range_tagged_fst_injective f
  let le : (Nat × Nat) → (Nat × Nat) → Bool := fun a b => decide (a.1 ≤ b.1)
  have htrans : ∀ (a b c : Nat × Nat), le a b = true → le b c = true → le a c = true := by
    intro a b c hab hbc
    simp only [le, decide_eq_true_eq] at hab hbc ⊢
    omega
  have htotal : ∀ (a b : Nat × Nat), (le a b || le b a) = true := by
    intro a b
    simp only [le, Bool.or_eq_true, decide_eq_true_eq]
    omega
  have hsorted : (L.mergeSort le).Pairwise (fun a b => le a b = true) := List.pairwise_mergeSort htrans htotal L
  have hpermSort : (L.mergeSort le).Perm L := List.mergeSort_perm L le
  have hpermSortM : (L.mergeSort le).Perm M := hpermSort.trans hpermLM
  have hsorted' : (L.mergeSort le).Pairwise (fun a b => a.1 ≤ b.1) :=
    hsorted.imp (by intro a b h; simpa [le, decide_eq_true_eq] using h)
  have hfstSort : ∀ x ∈ L.mergeSort le, ∀ y ∈ L.mergeSort le, x.1 = y.1 → x = y := by
    intro x hx y hy hxy
    exact hfstM x (hpermSortM.mem_iff.mp hx) y (hpermSortM.mem_iff.mp hy) hxy
  have heq : L.mergeSort le = M := lg_pairwise_fst_le_antisymm hpermSortM hsorted' hpairM hfstSort
  rw [show (L.mergeSort (fun a b => decide (a.1 ≤ b.1))) = L.mergeSort le from rfl, heq]
  have hrs : (List.range rs.length).map (fun j => rs[j]?.getD (0,0)) = rs :=
    (lg_list_eq_map_range_getD rs (0,0)).symm
  simpa [M, f, n, List.map_map, Function.comp_def] using congrArg (List.map project) hrs

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_927660547d
