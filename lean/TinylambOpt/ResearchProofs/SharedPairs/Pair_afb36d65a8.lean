import TinylambOpt.ResearchGoals.QueryRewrites.KeyRoutedJoinStates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_afb36d65a8

namespace V1
theorem mem_filterMap_slices_of_mem_selected {selected : List Nat} {slices : List (List Nat)} {value : Nat → Option Int}
    (hcover : ∀ i, i ∈ selected ↔ i ∈ slices.flatten) {v : Int}
    (hv : v ∈ selected.filterMap value) : ∃ s ∈ slices, v ∈ s.filterMap value := by
  rw [List.mem_filterMap] at hv
  rcases hv with ⟨i, hi, hiv⟩
  have hiF : i ∈ slices.flatten := (hcover i).1 hi
  rw [List.mem_flatten] at hiF
  rcases hiF with ⟨s, hs, his⟩
  exact ⟨s, hs, List.mem_filterMap.mpr ⟨i, his, hiv⟩⟩

theorem mem_selected_filterMap_of_mem_slices {selected : List Nat} {slices : List (List Nat)} {value : Nat → Option Int}
    (hcover : ∀ i, i ∈ selected ↔ i ∈ slices.flatten) {s : List Nat} (hs : s ∈ slices) {v : Int}
    (hv : v ∈ s.filterMap value) : v ∈ selected.filterMap value := by
  rw [List.mem_filterMap] at hv ⊢
  rcases hv with ⟨i, his, hiv⟩
  refine ⟨i, (hcover i).2 (List.mem_flatten.mpr ⟨s, hs, his⟩), hiv⟩

theorem min?_eq_of_mem_bounds {xs ys : List Int}
    (hxy : ∀ v ∈ xs, ∃ w ∈ ys, w ≤ v)
    (hyx : ∀ w ∈ ys, ∃ v ∈ xs, v ≤ w) : xs.min? = ys.min? := by
  cases hxs : xs.min? with
  | none =>
      rw [List.min?_eq_none_iff] at hxs
      cases hys : ys.min? with
      | none => rfl
      | some m =>
          have hm : m ∈ ys := List.min?_mem hys
          rcases hyx m hm with ⟨v, hv, _⟩
          exact absurd hv (by simp [hxs])
  | some a =>
      cases hys : ys.min? with
      | none =>
          rw [List.min?_eq_none_iff] at hys
          have ha : a ∈ xs := List.min?_mem hxs
          rcases hxy a ha with ⟨w, hw, _⟩
          exact absurd hw (by simp [hys])
      | some b =>
          have ha : a ∈ xs := List.min?_mem hxs
          have hb : b ∈ ys := List.min?_mem hys
          have hab : a ≤ b := by
            rcases hyx b hb with ⟨v, hv, hvb⟩
            have hav : a ≤ v := ((List.le_min?_iff hxs).1 (by omega) _ hv)
            omega
          have hba : b ≤ a := by
            rcases hxy a ha with ⟨w, hw, hwa⟩
            have hbw : b ≤ w := ((List.le_min?_iff hys).1 (by omega) _ hw)
            omega
          have : a = b := by omega
          simp [this]

theorem max?_eq_of_mem_bounds {xs ys : List Int}
    (hxy : ∀ v ∈ xs, ∃ w ∈ ys, v ≤ w)
    (hyx : ∀ w ∈ ys, ∃ v ∈ xs, w ≤ v) : xs.max? = ys.max? := by
  cases hxs : xs.max? with
  | none =>
      rw [List.max?_eq_none_iff] at hxs
      cases hys : ys.max? with
      | none => rfl
      | some m =>
          have hm : m ∈ ys := List.max?_mem hys
          rcases hyx m hm with ⟨v, hv, _⟩
          exact absurd hv (by simp [hxs])
  | some a =>
      cases hys : ys.max? with
      | none =>
          rw [List.max?_eq_none_iff] at hys
          have ha : a ∈ xs := List.max?_mem hxs
          rcases hxy a ha with ⟨w, hw, _⟩
          exact absurd hw (by simp [hys])
      | some b =>
          have ha : a ∈ xs := List.max?_mem hxs
          have hb : b ∈ ys := List.max?_mem hys
          have hab : a ≤ b := by
            rcases hxy a ha with ⟨w, hw, hwa⟩
            have hwb : w ≤ b := ((List.max?_le_iff hys).1 (by omega) _ hw)
            omega
          have hba : b ≤ a := by
            rcases hyx b hb with ⟨v, hv, hvb⟩
            have hva : v ≤ a := ((List.max?_le_iff hxs).1 (by omega) _ hv)
            omega
          have : a = b := by omega
          simp [this]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_afb36d65a8
