import TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_af83dae375
open TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention

namespace V1
theorem halo_compose {α : Type} (a b : List α) (w : Nat) :
    TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention.tailRows
        (TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention.tailRows a w ++ b) w =
      TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention.tailRows (a ++ b) w := by
  unfold TinylambOpt.ResearchGoals.ResourcePolicies.WindowRetention.tailRows
  simp only [List.length_append, List.length_drop]
  by_cases ha : a.length ≤ w
  · have hsub : a.length - w = 0 := by omega
    have hlenTail : a.length - (a.length - w) = a.length := by omega
    simp [hsub]
  · have haw : w < a.length := Nat.lt_of_not_ge ha
    have hlenTail : a.length - (a.length - w) = w := by omega
    rw [hlenTail]
    have hidxL : w + b.length - w = b.length := by omega
    rw [hidxL]
    have hidxR : a.length + b.length - w = (a.length - w) + b.length := by omega
    rw [hidxR, ← List.drop_drop]
    rw [List.drop_append_of_le_length (by omega : a.length - w ≤ a.length)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_af83dae375
