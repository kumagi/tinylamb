import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Lexicographic.SharedDelete` — One packed ordinal sidecar applies a logical delete
  set to both reordered columns.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Lexicographic_SharedDelete
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca.V1 (filter_zipIdx_map_offset list_eq_map_range_getD mem_perm_lt perm_length perm_perm_range)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchProofs.Compression.Wire

private theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  unfold width
  by_cases h : n == 0
  · simp at h; subst h; decide
  · simp [h]
    have hn : 0 < n := Nat.pos_of_ne_zero (by simpa using h)
    have h1 : n < 2 ^ (n.log2 + 1) := Nat.lt_log2_self
    simpa [Nat.pow_succ, Nat.mul_comm, Nat.mul_left_comm] using h1



private theorem perm_bound (key : Key) (rs : List Row) :
    ∀ x ∈ perm key rs, x < 2 ^ width (rs.length - 1) := by
  intro x hx
  have hxlt : x < rs.length := mem_perm_lt key rs hx
  have : rs.length - 1 < 2 ^ width (rs.length - 1) := lt_two_pow_width (rs.length - 1)
  omega

private theorem pack_bytes_lt (w : Nat) (xs : List Nat) :
    ∀ b ∈ pack w xs, b < 256 := by
  intro b hb
  unfold pack little at hb
  simp only [List.mem_map, List.mem_range] at hb
  obtain ⟨i, _, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide)

private theorem ordinal_eq_getElem (key : Key) (rs : List Row) (i : Nat)
    (hi : i < rs.length) :
    ordinal key rs i = (perm key rs)[i]'(by rw [perm_length]; exact hi) := by
  unfold ordinal side
  let w := width (rs.length - 1)
  let xs := perm key rs
  have hbound : ∀ x ∈ xs, x < 2 ^ w := perm_bound key rs
  have hbs : ∀ b ∈ pack w xs, b < 256 := pack_bytes_lt w xs
  rw [sound_LocalRead (pack w xs) w i hbs]
  have hpi := sound_PackedInverse w xs hbound
  have hi' : i < xs.length := by rw [perm_length]; exact hi
  have hmap := congrArg (fun l => l[i]?) hpi
  simp only [List.getElem?_map, List.getElem?_range, hi', Option.map_some] at hmap
  have hget : get (pack w xs) w i = xs[i]'hi' := by
    have := hmap.symm
    simp [List.getElem?_eq_getElem hi'] at this
    exact this.symm
  exact hget

private theorem ordinal_eq_getD (key : Key) (rs : List Row) (i : Nat)
    (hi : i < rs.length) :
    ordinal key rs i = (perm key rs)[i]?.getD 0 := by
  rw [ordinal_eq_getElem key rs i hi]
  rw [List.getElem?_eq_getElem (by rw [perm_length]; exact hi)]
  simp




theorem sound_SharedDelete :
    TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic.SharedDelete.Goal := by
  intro rs ds
  let n := rs.length
  let p := perm key rs
  let g : Nat → Row := fun j => rs[j]?.getD (0,0)
  let f : Nat → Bool := fun j => !ds.contains j
  have hp : p.Perm (List.range n) := perm_perm_range key rs
  have hpn : p.length = n := perm_length key rs

  have hL0 : ((physical key rs).zipIdx.filter (fun (_, i) => f (ordinal key rs i))).map Prod.fst
      = ((p.map g).zipIdx.filter (fun (_, i) => f (p[i]?.getD 0))).map Prod.fst := by
    unfold physical
    apply congrArg (fun l : List (Row × Nat) => l.map Prod.fst)
    apply List.filter_congr
    intro z hz
    have hzlt : z.2 < (p.map g).length := by simpa [p, g] using (List.mem_zipIdx (α := Row) hz).2.1
    have hi : z.2 < rs.length := by simpa [p, g, hpn] using hzlt
    simp [f, p, ordinal_eq_getD key rs z.2 hi]
  have hL : ((physical key rs).zipIdx.filter (fun (_, i) => f (ordinal key rs i))).map Prod.fst
      = (p.filter f).map g := by
    rw [hL0]
    simpa using filter_zipIdx_map_offset p f g 0

  have hrs : rs = (List.range n).map g := by
    simpa [n, g] using (list_eq_map_range_getD rs (0,0))
  have hR0 : ((rs.zipIdx.filter (fun (_, i) => f i)).map Prod.fst)
      = ((((List.range n).map g).zipIdx.filter (fun (_, i) => f i)).map Prod.fst) := by
    rw [hrs]
  have hR1 : ((((List.range n).map g).zipIdx.filter (fun (_, i) => f (((List.range n)[i]?.getD 0)))).map Prod.fst)
      = ((((List.range n).map g).zipIdx.filter (fun (_, i) => f i)).map Prod.fst) := by
    apply congrArg (fun l : List (Row × Nat) => l.map Prod.fst)
    apply List.filter_congr
    intro z hz
    have hzlt : z.2 < ((List.range n).map g).length := by simpa using (List.mem_zipIdx (α := Row) hz).2.1
    have hi : z.2 < n := by simpa using hzlt
    simp [List.getElem?_range hi]
  have hR : ((rs.zipIdx.filter (fun (_, i) => f i)).map Prod.fst)
      = ((List.range n).filter f).map g := by
    rw [hR0]
    have hgen := filter_zipIdx_map_offset (List.range n) f g 0
    simp only [Nat.sub_zero] at hgen
    rw [hR1] at hgen
    exact hgen

  rw [hL, hR]
  exact (hp.filter f).map g

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Lexicographic_SharedDelete
