import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_8ea0c84f86

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `TieredPrefetch.SparseOrDense` — `∀ (limit spill : Nat), sparseOrDense (price limit
  spill)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_SparseOrDense
open TinylambOpt.ResearchProofs.SharedPairs.Sig_8ea0c84f86.V1 (choose_le pairwise_head?_le)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.TieredPrefetch

/-! The optimizer takes the cheapest member of the exhaustive list of covers.
Both the all-singleton plan and the single bounding extent are members of that
list, so their costs are upper bounds for the chosen plan.  This argument does
not depend on the shape of the price function, hence it applies to the tiered
prefetch price in particular. -/



private theorem points_ne_nil (xs : List Nat) (hxs : xs ≠ []) : points xs ≠ [] := by
  cases xs with
  | nil => contradiction
  | cons x xs =>
      intro h
      have hlen := congrArg List.length h
      simp [points, List.eraseDups_cons, List.length_mergeSort] at hlen

private theorem singleton_cover (ks : List Nat) :
    ks.map (fun k => (k, k)) ∈ covers ks := by
  induction ks with
  | nil => simp [covers]
  | cons x xs ih =>
      rw [covers]
      refine List.mem_flatMap.mpr ⟨xs.map (fun k => (k, k)), ih, ?_⟩
      cases xs with
      | nil => simp
      | cons y ys => simp

private theorem bounding_cover (ks : List Nat) (hks : ks ≠ []) :
    [(ks.head?.getD 0, ks.getLast?.getD 0)] ∈ covers ks := by
  induction ks with
  | nil => contradiction
  | cons x xs ih =>
      cases xs with
      | nil => simp [covers]
      | cons y ys =>
          have hq : [((y :: ys).head?.getD 0, (y :: ys).getLast?.getD 0)] ∈
              covers (y :: ys) := ih (by simp)
          rw [covers]
          refine List.mem_flatMap.mpr
            ⟨[((y :: ys).head?.getD 0, (y :: ys).getLast?.getD 0)], hq, ?_⟩
          simp

theorem sound_SparseOrDense : TieredPrefetch.SparseOrDense.Goal := by
  intro limit spill xs hxs
  dsimp only [sparseOrDense]
  let f : Price := price limit spill
  let ks := points xs
  change cost f (choose f xs) ≤ min ((ks.map (fun k => f k k)).sum)
    (f (ks.head?.getD 0) (ks.getLast?.getD 0))
  have hks : ks ≠ [] := by
    dsimp [ks]
    exact points_ne_nil xs hxs
  have hsparse : cost f (choose f xs) ≤ (ks.map (fun k => f k k)).sum := by
    have hle := choose_le f xs (ks.map (fun k => (k, k))) (by
      dsimp [ks]
      exact singleton_cover (points xs))
    have heq : cost f (ks.map (fun k => (k, k))) = (ks.map (fun k => f k k)).sum := by
      induction ks with
      | nil => simp [cost]
      | cons k ks ih => simp [cost, Function.comp_def, ih]
    simpa [heq] using hle
  have hdense : cost f (choose f xs) ≤ f (ks.head?.getD 0) (ks.getLast?.getD 0) := by
    have hle := choose_le f xs [(ks.head?.getD 0, ks.getLast?.getD 0)] (by
      dsimp [ks]
      exact bounding_cover (points xs) (points_ne_nil xs hxs))
    simpa [cost] using hle
  exact Nat.le_min.mpr ⟨hsparse, hdense⟩

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_TieredPrefetch_SparseOrDense
