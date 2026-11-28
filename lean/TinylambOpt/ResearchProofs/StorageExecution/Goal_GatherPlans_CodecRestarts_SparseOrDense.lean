import TinylambOpt.ResearchProofs.SharedPairs.Pair_54ee4ec1ad
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `CodecRestarts.SparseOrDense` — `∀ (restart seekFee : Nat), sparseOrDense (price
  restart seekFee)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_SparseOrDense
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ba70b75d1a.V1 (covers_full_mem covers_singleton_mem points_ne_of_ne)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_54ee4ec1ad.V1 (choose_le pairwise_head?_le)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.Compression.Wire



/-- `covers` always enumerates at least one plan. -/
private theorem covers_nonempty : (xs : List Nat) → covers xs ≠ []
  | [] => by simp [covers]
  | x :: xs => by
    have ih := covers_nonempty xs
    simp only [covers, ne_eq]
    intro h
    cases hxs : covers xs with
    | nil => exact ih hxs
    | cons p ps =>
      have : (match p with | [] => [[(x,x)]] | (_,b)::rest => [(x,x)::p,(x,b)::rest]) = [] := by
        have hall : ∀ ps' ∈ p :: ps, (match ps' with | [] => [[(x,x)]] | (_,b)::rest => [(x,x)::ps',(x,b)::rest]) = [] := by
          simp only [List.flatMap_eq_nil_iff] at h
          rw [hxs] at h
          exact h
        exact hall p (by simp)
      cases p with
      | nil => simp at this
      | cons hd tl => simp at this




/-- The chosen gather plan is never worse than reading every point separately
    nor than reading one bounding extent. -/
theorem sound_SparseOrDense : CodecRestarts.SparseOrDense.Goal := by
  intro restart seekFee
  intro xs hne
  let f := CodecRestarts.price restart seekFee
  let ks := points xs
  have hks_ne : ks ≠ [] := points_ne_of_ne hne
  change cost f (choose f xs) ≤ min ((ks.map (fun k => f k k)).sum)
    (f (ks.head?.getD 0) (ks.getLast?.getD 0))
  apply Nat.le_min.mpr
  constructor
  · have hmem : ks.map (fun k => (k, k)) ∈ covers ks := covers_singleton_mem ks
    have hle := choose_le f xs (ks.map (fun k => (k, k))) hmem
    simpa [cost, Function.comp_def] using hle
  · have hmem : [(ks.head?.getD 0, ks.getLast?.getD 0)] ∈ covers ks := covers_full_mem ks hks_ne
    have hle := choose_le f xs [(ks.head?.getD 0, ks.getLast?.getD 0)] hmem
    simpa [cost] using hle

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_SparseOrDense
