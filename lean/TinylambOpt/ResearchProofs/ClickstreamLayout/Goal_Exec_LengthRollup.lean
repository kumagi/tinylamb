import TinylambOpt.ResearchProofs.SharedPairs.Pair_2fef9e377a
import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

/-!
These models describe encoded clickstream columns and the predicates and aggregates that
can consume them.

Proved

- `LengthRollup` — For one group, start/end offsets plus nonempty ranks suffice to
  merge byte sum and qualifying count without materializing URL strings. Clipped and
  empty slices are legal. Repeated slices have bag multiplicity.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.ClickstreamLayout.Exec_LengthRollup
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2fef9e377a.V1 (cut_seg drop_take_sum flag foldl_add scanl_get sum_map_flatten)

open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open LengthRollup

private abbrev byteLen (v : Option Word) : Nat := (v.getD []).length
private abbrev nonemptyFlag (v : Option Word) : Nat := ((v.getD []).length != 0).toNat





private theorem cut_eq (ys : List Nat) (a k : Nat) :
    cut (ys.scanl (· + ·) 0) ys.length (a, k) = ((ys.drop a).take k).sum := by
  unfold cut
  rw [scanl_get ys (min ys.length (a + k)) (Nat.min_le_left _ _)]
  rw [scanl_get ys (min ys.length a) (Nat.min_le_left _ _)]
  simp only [Option.getD_some, Nat.zero_add]
  exact cut_seg ys a k

private theorem lens_slice (xs : List (Option Word)) (a k : Nat) :
    (((xs.drop a).take k).map byteLen) = ((lengths xs).drop a).take k := by
  unfold lengths byteLen
  rw [← List.map_drop, ← List.map_take]

private theorem pres_slice (xs : List (Option Word)) (a k : Nat) :
    (((lengths xs).map flag).drop a).take k = ((xs.drop a).take k).map nonemptyFlag := by
  unfold lengths
  rw [List.map_map]
  have hfun : (flag ∘ fun v : Option Word => (v.getD []).length) = nonemptyFlag := by
    funext v
    rfl
  rw [hfun, ← List.map_drop, ← List.map_take]


private theorem sum_slices_byte (xs : List (Option Word)) (slices : List Slice) :
    (slices.map (fun s => (((xs.drop s.1).take s.2).map byteLen).sum)).sum =
      ((slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2)).map byteLen).sum := by
  let L := slices.map (fun s => (xs.drop s.1).take s.2)
  rw [show slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2) = L.flatten by
    simp [L, List.flatMap]]
  have hmapL : L.map (fun ys => (ys.map byteLen).sum) =
      slices.map (fun s => (((xs.drop s.1).take s.2).map byteLen).sum) := by
    unfold L
    rw [List.map_map]
    rfl
  rw [← hmapL]
  change (L.map (fun ys => (ys.map byteLen).sum)).sum = (L.flatten.map byteLen).sum
  exact (sum_map_flatten byteLen L).symm

private theorem sum_slices_flag (xs : List (Option Word)) (slices : List Slice) :
    (slices.map (fun s => (((xs.drop s.1).take s.2).map nonemptyFlag).sum)).sum =
      ((slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2)).map nonemptyFlag).sum := by
  let L := slices.map (fun s => (xs.drop s.1).take s.2)
  rw [show slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2) = L.flatten by
    simp [L, List.flatMap]]
  have hmapL : L.map (fun ys => (ys.map nonemptyFlag).sum) =
      slices.map (fun s => (((xs.drop s.1).take s.2).map nonemptyFlag).sum) := by
    unfold L
    rw [List.map_map]
    rfl
  rw [← hmapL]
  change (L.map (fun ys => (ys.map nonemptyFlag).sum)).sum = (L.flatten.map nonemptyFlag).sum
  exact (sum_map_flatten nonemptyFlag L).symm

private def keptRow (v : Option Word) : Option Word :=
  match v with
  | none => none
  | some w => if w.isEmpty then none else some w

private theorem keptRow_eq (v : Option Word) :
    keptRow v = keptRow v := by
  cases v with
  | none => rfl
  | some w => rfl

private theorem filterMap_keptRow_none (rs : List (Option Word)) :
    (none :: rs).filterMap keptRow = rs.filterMap keptRow := by
  rfl

private theorem filterMap_bind_eq (rows : List (Option Word)) :
    rows.filterMap (fun v => v.bind (fun w => if w.isEmpty then none else some w)) =
      rows.filterMap keptRow := by
  induction rows with
  | nil => rfl
  | cons v vs ih =>
    cases v with
    | none =>
      rw [filterMap_keptRow_none]
      simpa [List.isEmpty_iff] using ih
    | some w =>
      cases w with
      | nil => simpa [keptRow, List.isEmpty_iff] using ih
      | cons u us => simpa [keptRow, List.isEmpty_iff] using ih

private theorem kept_sum (rows : List (Option Word)) :
    (rows.map byteLen).sum = ((rows.filterMap keptRow).map List.length).sum := by
  induction rows with
  | nil => rfl
  | cons v rs ih =>
    rcases v with _ | w
    · rw [filterMap_keptRow_none]
      simpa [byteLen] using ih
    · cases w with
      | nil => simp [keptRow, byteLen, ih]
      | cons u us => simp [keptRow, byteLen, ih]

private theorem kept_len (rows : List (Option Word)) :
    (rows.map nonemptyFlag).sum = (rows.filterMap keptRow).length := by
  induction rows with
  | nil => rfl
  | cons v rs ih =>
    rcases v with _ | w
    · rw [filterMap_keptRow_none]
      simpa [nonemptyFlag] using ih
    · cases w with
      | nil => simp [keptRow, nonemptyFlag, ih]
      | cons u us => simp [keptRow, nonemptyFlag, ih]; omega

private theorem byte_component (xs : List (Option Word)) (slices : List Slice) :
    (slices.map (fun s => cut ((lengths xs).scanl (· + ·) 0) xs.length s)).sum =
      (List.map List.length ((slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2)).filterMap keptRow)).sum := by
  have hbody : (fun s => cut ((lengths xs).scanl (· + ·) 0) xs.length s) =
      (fun (s : Slice) => (((xs.drop s.1).take s.2).map byteLen).sum) := by
    funext s
    rcases s with ⟨a, k⟩
    simpa [byteLen, lengths] using cut_eq (lengths xs) a k
  rw [hbody, sum_slices_byte, kept_sum]

private theorem flag_component (xs : List (Option Word)) (slices : List Slice) :
    (slices.map (fun s => cut (((lengths xs).map flag).scanl (· + ·) 0) xs.length s)).sum =
      (((slices.flatMap (fun (s : Slice) => (xs.drop s.1).take s.2)).filterMap keptRow).length) := by
  have hbody : (fun s => cut (((lengths xs).map flag).scanl (· + ·) 0) xs.length s) =
      (fun (s : Slice) => ((((lengths xs).map flag).drop s.1).take s.2).sum) := by
    funext s
    rcases s with ⟨a, k⟩
    simpa [lengths] using cut_eq ((lengths xs).map flag) a k
  have hbody2 : (fun (s : Slice) => ((((lengths xs).map flag).drop s.1).take s.2).sum) =
      (fun (s : Slice) => (((xs.drop s.1).take s.2).map nonemptyFlag).sum) := by
    funext s
    rcases s with ⟨a, k⟩
    simpa using congrArg List.sum (pres_slice xs a k)
  rw [hbody, hbody2, sum_slices_flag, kept_len]

theorem sound : Goal := by
  intro xs slices
  unfold summarized
  dsimp only
  rw [filterMap_bind_eq]
  apply Prod.ext
  · simpa using byte_component xs slices
  · simpa [flag] using flag_component xs slices

end TinylambOpt.ResearchProofs.ClickstreamLayout.Exec_LengthRollup
