import TinylambOpt.ResearchProofs.SharedPairs.Pair_f6fd5d4af1
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.PrefixOfLive` — `∀ xs ds t k, bag.mass (xs.take t,ds) k + bag.mass
  (xs.drop t,(ds.filter (· ≥ t)).map (·-t)) k = bag.mass (xs,ds) k`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_PrefixOfLive
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f6fd5d4af1.V1 (countP_compl countP_eraseDups_eq countP_map_snd count_eq_zipIdx_filter_length filter_pred_congr idxs_nodup mass_eq_filter mem_idxs_iff_getElem? nodup_eraseDups nodup_eraseDups_aux nodup_filter zipIdx_snd_nodup)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

/-! Small-input truth checks (empty parts, duplicate deletes, ordinals past the end). -/

example : bag.mass (([7, 7, 7] : List Nat), [0, 1]) 7 =
    bag.mass (([7] : List Nat), [0, 1]) 7 + bag.mass (([7, 7] : List Nat), [0]) 7 := by
  decide

example : bag.mass (([5, 7, 5] : List Nat), [0, 2, 2]) 5 =
    bag.mass (([] : List Nat), [0, 2, 2]) 5 +
      bag.mass (([5, 7, 5] : List Nat), [0, 2, 2]) 5 := by
  decide

example : bag.mass (([5, 7] : List Nat), [0, 1, 5]) 5 =
    bag.mass (([5, 7] : List Nat), [0, 1, 5]) 5 + bag.mass (([] : List Nat), [0]) 5 := by
  decide

example : bag.mass (([5, 7, 5, 7, 5] : List Nat), [1, 1, 3, 9]) 5 =
    bag.mass (([5, 7, 5] : List Nat), [1, 1, 3, 9]) 5 +
      bag.mass (([7, 5] : List Nat), [0, 6]) 5 := by
  decide

/-! ## Generic list facts -/







private theorem filter_map_swap {α β : Type} (l : List α) (f : α → β) (p : β → Bool) :
    (l.map f).filter p = (l.filter (fun x => p (f x))).map f := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.filter_cons]
      by_cases h : p (f x) = true <;> simp [h, ih]

/-! ## Positions carrying a given key -/







/-! ## Absolute ordinals (delete lists shifted by a prefix length) -/

private def shifted (ds : List Nat) (o : Nat) : List Nat :=
  (ds.filter (fun i => o ≤ i)).map (fun i => i - o)

private theorem shifted_zero (ds : List Nat) : shifted ds 0 = ds := by
  unfold shifted
  have hf : ds.filter (fun i => 0 ≤ i) = ds := by
    apply List.filter_eq_self.mpr
    intro i hi
    simp
  rw [hf]
  simp

private theorem mem_shifted (ds : List Nat) (o j : Nat) :
    j ∈ shifted ds o ↔ o + j ∈ ds := by
  unfold shifted
  constructor
  · intro h
    rcases List.mem_map.mp h with ⟨i, hi, hij⟩
    have hi' := List.mem_filter.mp hi
    have hle : o ≤ i := by simpa using hi'.2
    have hieq : i = o + j := by
      calc
        i = (i - o) + o := (Nat.sub_add_cancel hle).symm
        _ = j + o := by rw [hij]
        _ = o + j := Nat.add_comm j o
    simpa [hieq] using hi'.1
  · intro h
    refine List.mem_map.mpr ⟨o + j, ?_, ?_⟩
    · exact List.mem_filter.mpr ⟨h, by simp⟩
    · exact Nat.add_sub_cancel_left o j

private theorem contains_shifted (ds : List Nat) (o j : Nat) :
    (shifted ds o).contains j = ds.contains (o + j) := by
  have hiff : ((shifted ds o).contains j = true) ↔ (ds.contains (o + j) = true) := by
    rw [List.contains_iff_mem, List.contains_iff_mem, mem_shifted]
  cases h1 : (shifted ds o).contains j <;> cases h2 : ds.contains (o + j) <;> simp_all

private def liveIdx (xs ds : List Nat) (k o : Nat) : Nat :=
  (xs.zipIdx.filter (fun e : Nat × Nat => e.1 == k && !ds.contains (o + e.2))).length

private theorem mass_eq_liveIdx (xs ds : List Nat) (k o : Nat) :
    bag.mass (xs, shifted ds o) k = liveIdx xs ds k o := by
  rw [mass_eq_filter]
  unfold liveIdx
  apply congrArg List.length
  apply filter_pred_congr
  intro e he
  rw [contains_shifted ds o e.2]

/-! ## Splitting the position stream at a prefix boundary -/

private theorem zipIdx_add_offset (xs : List Nat) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun e : Nat × Nat => (e.1, m + e.2)) := by
  induction xs generalizing n with
  | nil => simp
  | cons x xs ih =>
      rw [List.zipIdx_cons, List.zipIdx_cons]
      have hnat : n + m + 1 = (n + 1) + m := by omega
      rw [hnat, ih (n + 1)]
      simp [Nat.add_comm]

private theorem zipIdx_add (xs : List Nat) (n : Nat) :
    xs.zipIdx n = (xs.zipIdx).map (fun e : Nat × Nat => (e.1, n + e.2)) := by
  simpa using zipIdx_add_offset xs 0 n

private theorem zipIdx_take_drop (xs : List Nat) (t : Nat) :
    xs.zipIdx =
      (xs.take t).zipIdx ++ (xs.drop t).zipIdx.map (fun e : Nat × Nat => (e.1, t + e.2)) := by
  have happ : xs.take t ++ xs.drop t = xs := List.take_append_drop t xs
  calc
    xs.zipIdx = (xs.take t ++ xs.drop t).zipIdx := by rw [happ]
    _ = (xs.take t).zipIdx ++ (xs.drop t).zipIdx ((xs.take t).length) := by
      rw [List.zipIdx_append]
      simp
    _ = (xs.take t).zipIdx ++ (xs.drop t).zipIdx.map (fun e : Nat × Nat => (e.1, t + e.2)) := by
      by_cases hle : t ≤ xs.length
      · rw [List.length_take_of_le hle, zipIdx_add (xs.drop t) t]
      · have hdrop : xs.drop t = [] := List.drop_eq_nil_iff.mpr (by omega)
        simp [hdrop]

private theorem filter_map_shift_length (l : List (Nat × Nat)) (ds : List Nat) (k t : Nat) :
    ((l.map (fun e : Nat × Nat => (e.1, t + e.2))).filter
        (fun e : Nat × Nat => e.1 == k && !ds.contains (0 + e.2))).length =
      (l.filter (fun e : Nat × Nat => e.1 == k && !ds.contains (t + e.2))).length := by
  rw [filter_map_swap]
  simp only [List.length_map]
  apply congrArg List.length
  apply filter_pred_congr
  intro e he
  simp

/-! ## Goal -/

theorem sound_PrefixOfLive : DeletedOrdinals.PrefixOfLive.Goal := by
  intro xs ds t k
  have hpref : bag.mass (xs.take t, ds) k = liveIdx (xs.take t) ds k 0 := by
    simpa [shifted_zero] using mass_eq_liveIdx (xs.take t) ds k 0
  have hsuf : bag.mass (xs.drop t, (ds.filter (fun i => i ≥ t)).map (fun i => i - t)) k =
      liveIdx (xs.drop t) ds k t := by
    simpa [shifted] using mass_eq_liveIdx (xs.drop t) ds k t
  have hfull : bag.mass (xs, ds) k = liveIdx xs ds k 0 := by
    simpa [shifted_zero] using mass_eq_liveIdx xs ds k 0
  rw [hpref, hsuf, hfull]
  unfold liveIdx
  rw [zipIdx_take_drop xs t]
  simp only [List.filter_append, List.length_append]
  rw [filter_map_shift_length] <;> simp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_PrefixOfLive
