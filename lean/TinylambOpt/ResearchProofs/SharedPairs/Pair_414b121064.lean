import TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_414b121064
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c920de6604.V1 (byte_testBit laneFold laneFold_testBit lanes_any_same sum_powers_lt testBit_foldl_generic testBit_sum_powers zipIdx_ge)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem atByte_little (v k j : Nat) (hj : j < k) :
    atByte (little v k) j = (v / 256 ^ j) % 256 := by
  unfold atByte little
  rw [List.getElem?_eq_getElem (by simpa using hj)]
  simp

theorem word_congr_mod (w : Nat) (xs ys : List Nat)
    (h : List.map (fun x => x % 2 ^ w) xs = List.map (fun x => x % 2 ^ w) ys) :
    word w xs = word w ys := by
  induction xs generalizing ys with
  | nil =>
      cases ys with
      | nil => rfl
      | cons y ys => simp at h
  | cons x xs ih =>
      cases ys with
      | nil => simp at h
      | cons y ys =>
          simp only [List.map_cons, List.cons.injEq] at h
          simp [word, h.1, ih ys h.2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_414b121064
