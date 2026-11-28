import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SharedPrefix.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut slice_eq_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783.V1 (fuel_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut cut_unique div_eq_iff_in_bucket filter_length_ge_succ_of_sorted_lt filter_prefix getD_eq_getElem)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix
open TinylambOpt.ResearchGoals.Compression.Wire




/-- Binary search with fuel measured by a halving budget `2^fuel`. -/

















theorem sound_OrderedProbe : SharedPrefix.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs := hv.1
  have hyslt := hv.2
  unfold seek
  dsimp [SharedPrefix.search]
  let w := 2 ^ t
  let k := x / w
  let a := k * w
  have hw : 0 < w := by dsimp [w]; exact Nat.pow_pos (by decide)
  change (TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a (min u (a + w))).flatMap (fun (a', b) => slice ys a' b) =
    ys.filter (fun y => k == y / w)
  by_cases hspan : a < min u (a + w)
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    rw [slice_eq_filter hs]
    apply List.filter_congr
    intro y hy
    have hyu := hyslt y hy
    have hiff : a ≤ y ∧ y < a + w ↔ k = y / w := by
      constructor
      · intro h
        have hkw : k * w ≤ y := by simpa [a] using h.1
        have hykw : y < (k + 1) * w := by simpa [Nat.succ_mul, a] using h.2
        exact ((div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mpr ⟨hkw, hykw⟩).symm
      · intro h
        have hb := (div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mp h.symm
        constructor
        · simpa [a] using hb.1
        · simpa [Nat.succ_mul, a] using hb.2
    by_cases hmem : a ≤ y ∧ y < a + w
    · have hk_y : k = y / w := hiff.mp hmem
      have hyub : y < min u (a + w) := Nat.lt_min.mpr ⟨hyu, hmem.2⟩
      simp [hmem.1, hyub, hk_y]
    · have hk_y : k ≠ y / w := by
        intro hk
        exact hmem (hiff.mpr hk)
      have hleft : (decide (a ≤ y) && decide (y < min u (a + w))) = false := by
        by_cases hay : a ≤ y
        · have hnotub : ¬ y < min u (a + w) := by
            intro hyub
            exact hmem ⟨hay, Nat.lt_of_lt_of_le hyub (Nat.min_le_right _ _)⟩
          simp [hay, hnotub]
        · simp [hay]
      simp [hleft, hk_y]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    intro y hy hkeq
    have hyu := hyslt y hy
    have hb := (div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mp hkeq.symm
    have hay : a ≤ y := by simpa [a] using hb.1
    have hyaw : y < a + w := by simpa [Nat.succ_mul, a] using hb.2
    have hyub : y < min u (a + w) := Nat.lt_min.mpr ⟨hyu, hyaw⟩
    omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_OrderedProbe
