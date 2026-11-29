import TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `XorPredecessor.HotPointReads` — Raising point-read cost can only reduce the squared
  decoded lengths of optimal pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_HotPointReads
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0fa8499d41.V1 (plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_27e3dea3bd.V1 (mergeSort_head_min objective parts_ne_nil)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor

private def vals : List Nat := [0, 1, 127, 128, 256]

private def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => (gen n).flatMap (fun xs => vals.map (fun v => v :: xs))

-- Small-input truth check: no price inversion was found.
#eval ((gen 3).any (fun xs =>
  [0, 1, 10].any (fun fee =>
    (List.range 5).any (fun p =>
      (List.range 6).any (fun q =>
        decide (p < q) && decide (seekWork (plan write fee q xs) > seekWork (plan write fee p xs)))))))




private theorem plan_mem_parts (f : Writer) (fee price : Nat) (xs : List Nat) :
    plan f fee price xs ∈ parts xs := by
  let le : List (List Nat) → List (List Nat) → Bool :=
    fun a b => decide (objective f fee price a ≤ objective f fee price b)
  change ((parts xs).mergeSort le).head?.getD [] ∈ parts xs
  cases hm : (parts xs).mergeSort le with
  | nil =>
      have hlen := List.length_mergeSort (parts xs) (le := le)
      rw [hm] at hlen
      exact (parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)).elim
  | cons a t =>
      change a ∈ parts xs
      have hmem : a ∈ (parts xs).mergeSort le := by
        rw [hm]
        exact List.mem_cons_self
      exact List.mem_mergeSort.mp hmem


theorem sound_HotPointReads : XorPredecessor.HotPointReads.Goal := by
  intro xs fee p q hpq
  let A := plan write fee p xs
  let B := plan write fee q xs
  have hA : objective write fee p A ≤ objective write fee p B :=
    plan_min write fee p xs B (plan_mem_parts write fee q xs)
  have hB : objective write fee q B ≤ objective write fee q A :=
    plan_min write fee q xs A (plan_mem_parts write fee p xs)
  change seekWork B ≤ seekWork A
  apply Nat.le_of_not_gt
  intro hlt
  have hpos : 0 < q - p := by omega
  have hmul : (q - p) * seekWork A < (q - p) * seekWork B :=
    Nat.mul_lt_mul_of_pos_left hlt hpos
  have hq : q = p + (q - p) := by omega
  have hsumA : q * seekWork A = p * seekWork A + (q - p) * seekWork A := by
    have h := congrArg (fun z => z * seekWork A) hq
    rw [Nat.add_mul] at h
    exact h
  have hsumB : q * seekWork B = p * seekWork B + (q - p) * seekWork B := by
    have h := congrArg (fun z => z * seekWork B) hq
    rw [Nat.add_mul] at h
    exact h
  simp only [objective] at hA hB
  have hkey : (q - p) * seekWork B ≤ (q - p) * seekWork A := by omega
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_HotPointReads
