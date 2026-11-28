import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem sparseGather_of_layout (l : Layout) : sparseGather l := by
  intro n w rows a b h
  apply List.map_congr_left
  intro i hi
  unfold fetch
  apply congrArg List.sum
  apply List.map_congr_left
  intro b' hb'
  let p := l.bit n w i b'
  have hfp : p / 8 ∈ footprint l n w i := by
    unfold footprint
    apply List.mem_eraseDups.mpr
    apply List.mem_map.mpr
    exact ⟨b', hb', rfl⟩
  have haddr : p / 8 ∈ addressSet l n w rows := by
    unfold addressSet
    apply List.mem_eraseDups.mpr
    apply List.mem_flatMap.mpr
    exact ⟨i, hi, hfp⟩
  have hab : a (p / 8) = b (p / 8) := h (p / 8) haddr
  simp [p, hab]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cb963cbdc1
