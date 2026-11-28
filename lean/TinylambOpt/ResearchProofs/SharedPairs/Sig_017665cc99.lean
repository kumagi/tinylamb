import TinylambOpt.ResearchProofs.SharedPairs.Pair_6268fd9341
import TinylambOpt.ResearchGoals.Frontiers.TextIndex

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_017665cc99
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6268fd9341.V1 (mem_sa_iff pairwise_drop_lt_of_le_of_nodup sa_pairwise)
open TinylambOpt.ResearchGoals.Frontiers.TextIndex

namespace V1
theorem drop_pred_of_preceding {s : Word} {i a : Nat}
    (h : preceding s i = some a) : s.drop (i - 1) = a :: s.drop i := by
  unfold preceding at h
  by_cases hi0 : i == 0
  · simp [hi0] at h
  · have hget : s[i - 1]? = some a := by simpa [hi0] using h
    have hpos : 0 < i := by
      by_cases hi : i = 0
      · simp [hi] at hi0
      · omega
    have htake : s.take i = s.take (i - 1) ++ [a] := by
      rw [← Nat.sub_add_cancel (Nat.succ_le_of_lt hpos), List.take_succ]
      simp [hget]
    have h1 := List.take_append_drop (i - 1) s
    have h2 := List.take_append_drop i s
    rw [htake] at h2
    have h3 : s.take (i - 1) ++ (a :: s.drop i) = s.take (i - 1) ++ s.drop (i - 1) := by
      simpa [List.append_assoc] using h2.trans h1.symm
    exact List.append_cancel_left h3.symm

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_017665cc99
