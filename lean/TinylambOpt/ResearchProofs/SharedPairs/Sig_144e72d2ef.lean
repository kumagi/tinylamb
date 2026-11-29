import TinylambOpt.ResearchProofs.SharedPairs.Pair_aba13dc4c9
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_144e72d2ef
open TinylambOpt.ResearchProofs.SharedPairs.Pair_aba13dc4c9.V1 (encode_length max?_some_of_ne_nil pack_length ubytes_pos width_eq)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (by omega)

theorem encode_lt_of_certificate (p : Predict) (side : Nat → Int) (i : Nat)
    (h : List Int) (xs : List Int) (w : Nat) (hc : certificate p side i h xs w) :
    ∀ e ∈ encode p side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      dsimp [certificate] at hc
      have hhead : zig (x - p i h side) < 2 ^ w := by
        have hh := hc 0 (by simp)
        simpa using hh
      have hctail : certificate p side (i + 1) (x :: h) xs w := by
        intro j hj
        have hc1 := hc (j + 1) (by simpa using Nat.succ_lt_succ hj)
        simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm,
          List.take_succ_cons, List.reverse_cons, List.append_assoc] using hc1
      have htail := ih (i + 1) (x :: h) hctail
      simp only [encode, List.mem_cons]
      intro e he
      rcases he with rfl | he
      · exact hhead
      · exact htail e he

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_144e72d2ef
