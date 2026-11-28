import TinylambOpt.ResearchProofs.SharedPairs.Pair_afb36d65a8
import TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates

/-!
# Goal_KeyRoutedJoinStates_CachedExtremaAcrossCoveringMasks

Registers the proof of the CachedExtremaAcrossCoveringMasks goal in KeyRoutedJoinStates: the modeled rewrite
preserves the exact result, so SQL execution may apply it.
-/

/-!
# CachedExtremaAcrossCoveringMasks
-/

set_option maxHeartbeats 0

namespace TinylambOpt.ResearchProofs.QueryRewrites.Goal_KeyRoutedJoinStates_CachedExtremaAcrossCoveringMasks
open TinylambOpt.ResearchProofs.SharedPairs.Pair_afb36d65a8.V1 (max?_eq_of_mem_bounds mem_filterMap_slices_of_mem_selected mem_selected_filterMap_of_mem_slices min?_eq_of_mem_bounds)





theorem sound : TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates.CachedExtremaAcrossCoveringMasks.Goal := by
  intro selected slices value hcover
  apply Prod.ext
  · apply min?_eq_of_mem_bounds
    · intro v hv
      rw [List.mem_filterMap] at hv
      rcases hv with ⟨s, hs, hsv⟩
      have hvmem : v ∈ s.filterMap value := List.min?_mem hsv
      have hvsel : v ∈ selected.filterMap value := mem_selected_filterMap_of_mem_slices hcover hs hvmem
      exact ⟨v, hvsel, (by omega)⟩
    · intro w hw
      rcases mem_filterMap_slices_of_mem_selected hcover hw with ⟨s, hs, hws⟩
      cases hsm : (s.filterMap value).min? with
      | none =>
          rw [List.min?_eq_none_iff, List.filterMap_eq_nil_iff] at hsm
          rcases (List.mem_filterMap.mp hws) with ⟨i, his, hiv⟩
          exact absurd (hsm i his) (by simp [hiv])
      | some sm =>
          have hsm_mem : sm ∈ slices.filterMap (fun s => (s.filterMap value).min?) :=
            List.mem_filterMap.mpr ⟨s, hs, hsm⟩
          exact ⟨sm, hsm_mem, ((List.le_min?_iff hsm).1 (by omega) _ hws)⟩
  · apply max?_eq_of_mem_bounds
    · intro v hv
      rw [List.mem_filterMap] at hv
      rcases hv with ⟨s, hs, hsv⟩
      have hvmem : v ∈ s.filterMap value := List.max?_mem hsv
      have hvsel : v ∈ selected.filterMap value := mem_selected_filterMap_of_mem_slices hcover hs hvmem
      exact ⟨v, hvsel, (by omega)⟩
    · intro w hw
      rcases mem_filterMap_slices_of_mem_selected hcover hw with ⟨s, hs, hws⟩
      cases hsm : (s.filterMap value).max? with
      | none =>
          rw [List.max?_eq_none_iff, List.filterMap_eq_nil_iff] at hsm
          rcases (List.mem_filterMap.mp hws) with ⟨i, his, hiv⟩
          exact absurd (hsm i his) (by simp [hiv])
      | some sm =>
          have hsm_mem : sm ∈ slices.filterMap (fun s => (s.filterMap value).max?) :=
            List.mem_filterMap.mpr ⟨s, hs, hsm⟩
          exact ⟨sm, hsm_mem, ((List.max?_le_iff hsm).1 (by omega) _ hws)⟩
