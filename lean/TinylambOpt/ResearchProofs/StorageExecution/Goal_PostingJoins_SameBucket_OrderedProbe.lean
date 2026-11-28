import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SameBucket.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut slice_eq_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783.V1 (fuel_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut cut_unique div_eq_iff_in_bucket filter_length_ge_succ_of_sorted_lt filter_prefix getD_eq_getElem)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket
open TinylambOpt.ResearchGoals.Compression.Wire




/-- Binary search with fuel measured by a halving budget `2^fuel`. -/

















theorem sound_OrderedProbe : SameBucket.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs := hv.1
  have hyslt := hv.2
  unfold seek
  dsimp [SameBucket.search]
  let w := t + 1
  let k := x / w
  let a := k * w
  have hw : 0 < w := by dsimp [w]; omega
  change (opt a (min u (a + w))).flatMap (fun (a', b) => slice ys a' b) =
    ys.filter (fun y => k == y / w)
  by_cases hspan : a < min u (a + w)
  · simp [opt, hspan]
    rw [slice_eq_filter hs]
    apply List.filter_congr
    intro y hy
    have hyu := hyslt y hy
    have hiff : (a ≤ y ∧ y < a + w) ↔ k = y / w := by
      constructor
      · intro h
        symm
        apply (div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mpr
        constructor
        · simpa [a] using h.1
        · simpa [Nat.succ_mul, a] using h.2
      · intro h
        have hb := (div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mp h.symm
        constructor
        · simpa [a] using hb.1
        · simpa [Nat.succ_mul, a] using hb.2
    by_cases hmem : a ≤ y ∧ y < a + w
    · have hk_y : k = y / w := hiff.mp hmem
      have hyaw : y < a + w := hmem.2
      have hyub : y < min u (a + w) := (Nat.lt_min).2 ⟨hyu, hyaw⟩
      simp [hmem.1, hyub, hk_y]
    · have hk_y : k ≠ y / w := by
        intro h
        exact hmem (hiff.mpr h)
      by_cases hay : a ≤ y
      · have hnotaw : ¬ y < a + w := by
          intro hyaw'
          exact hmem ⟨hay, hyaw'⟩
        have hnotub : ¬ y < min u (a + w) := by
          intro hyub
          exact hnotaw ((Nat.lt_min).1 hyub).2
        simp [hay, hnotub, hk_y]
      · simp [hay, hk_y]
  · have hopt : opt a (min u (a + w)) = [] := by simp [opt, hspan]
    rw [hopt]
    simp
    intro y hy
    have hyu := hyslt y hy
    have hk_y : k ≠ y / w := by
      intro h
      have hb := (div_eq_iff_in_bucket (k := k) (w := w) (y := y) hw).mp h.symm
      have hay : a ≤ y := by simpa [a] using hb.1
      have hyaw : y < a + w := by simpa [Nat.succ_mul, a] using hb.2
      have hyub : y < min u (a + w) := (Nat.lt_min).2 ⟨hyu, hyaw⟩
      omega
    simp [hk_y]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_OrderedProbe
