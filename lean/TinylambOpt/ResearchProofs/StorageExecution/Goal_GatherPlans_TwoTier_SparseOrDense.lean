import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `TwoTier.SparseOrDense` — `∀ (pivot cold : Nat), sparseOrDense (price pivot cold)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TwoTier_SparseOrDense
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a.V1 (choose_le covers_full_mem covers_singleton_mem pairwise_head?_le)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans





private theorem points_ne_of_ne (xs : List Nat) (hne : xs ≠ []) : points xs ≠ [] := by
  intro h
  apply hne
  have hperm : (points xs).Perm (List.eraseDups xs) := by
    unfold points
    exact List.mergeSort_perm _ _
  have hlen := hperm.length_eq
  rw [h] at hlen
  have herase : List.eraseDups xs = [] :=
    List.eq_nil_of_length_eq_zero (by simpa using hlen.symm)
  exact List.eq_nil_iff_forall_not_mem.mpr (fun a ha => by
    have hmem : a ∈ List.eraseDups xs := List.mem_eraseDups.mpr ha
    simp [herase] at hmem)

theorem sound_SparseOrDense : TwoTier.SparseOrDense.Goal := by
  intro pivot cold xs hne
  let f := TwoTier.price pivot cold
  let ks := points xs
  have hks_ne : ks ≠ [] := by
    dsimp [ks]
    exact points_ne_of_ne xs hne
  change cost f (choose f xs) ≤
    min ((ks.map (fun k => f k k)).sum) (f (ks.head?.getD 0) (ks.getLast?.getD 0))
  apply Nat.le_min.mpr
  constructor
  · have hmem : ks.map (fun k => (k, k)) ∈ covers ks := covers_singleton_mem ks
    have hle := choose_le f xs (ks.map (fun k => (k, k))) hmem
    simp only [cost, List.map_map, Function.comp] at hle ⊢
    exact hle
  · have hmem : [(ks.head?.getD 0, ks.getLast?.getD 0)] ∈ covers ks :=
      covers_full_mem ks hks_ne
    have hle := choose_le f xs [(ks.head?.getD 0, ks.getLast?.getD 0)] hmem
    simp only [cost, List.map_map, Function.comp] at hle ⊢
    exact hle

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TwoTier_SparseOrDense
