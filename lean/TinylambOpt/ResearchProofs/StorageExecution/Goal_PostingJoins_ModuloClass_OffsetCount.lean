import TinylambOpt.ResearchProofs.SharedPairs.Pair_9c232575dd
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ModuloClass.OffsetCount` — Two lower-bound offsets per interval compute the exact
  join multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_OffsetCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9c232575dd.V1 (lower_cut lower_eq_filter_lt_length lower_interval_count lower_le_length lower_le_of_ge lower_lt_of_lt lower_singleton_count searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut countP_lt_split countP_or_of_disjoint getD_eq_getElem getD_toArray valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass

/-! Self-contained certificate for `ModuloClass.OffsetCount`.

The binary lower bound on a sorted right-key column cuts exactly at a key
boundary, so each singleton posting `[r+i*w, r+i*w+1)` contributes the
multiplicity of the right key `r+i*w`.  For right keys below the domain end
`u`, lying in one of these singletons is equivalent to having residue `r`
modulo `w = t+1`, which is precisely what `search.test` checks. -/











private theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hb := lower_lt_of_lt hs a h
  have ha := lower_le_of_ge hs b (Nat.le_refl _)
    (Nat.lt_of_lt_of_le h (lower_le_length hs a))
  omega





/-! A singleton interval contributes the multiplicity of exactly one key. -/

/-! The membership test of a mapped range of singleton intervals is exactly
    equality with one of the enumerated keys. -/
private theorem member_range_singleton_iff (r w n y : Nat) :
    member ((List.range n).map (fun i => (r + i * w, r + i * w + 1))) y ↔
      (List.range n).any (fun i => y == r + i * w) := by
  simp only [member, List.any_eq_true, List.mem_map, List.mem_range]
  constructor
  · rintro ⟨p, ⟨i, hi, hp⟩, hpy⟩
    subst p
    simp at hpy ⊢
    refine ⟨i, hi, ?_⟩
    omega
  · rintro ⟨i, hi, hiy⟩
    refine ⟨(r + i * w, r + i * w + 1), ⟨i, hi, rfl⟩, ?_⟩
    simp at hiy ⊢
    omega

/-! For a right key below the domain end, a singleton posting matches exactly
    when its residue is the left key's residue. -/
private theorem spans_spec (u t x y : Nat) (hyu : y < u) :
    member (search.spans u t x) y ↔ search.test t x y = true := by
  let w := t + 1
  let r := x % w
  let n := (u + w - 1 - r) / w
  have hw : 0 < w := by dsimp [w]; omega
  have hr : r < w := by dsimp [r]; exact Nat.mod_lt x hw
  have hspans : search.spans u t x = (List.range n).map (fun i => (r + i * w, r + i * w + 1)) := by rfl
  rw [hspans, member_range_singleton_iff]
  change ((List.range n).any (fun i => y == r + i * w)) ↔ (x % w == y % w) = true
  rw [show x % w = r by rfl]
  constructor
  · intro h
    rw [List.any_eq_true] at h
    rcases h with ⟨i, hi, hiy⟩
    have hy_eq : y = r + i * w := by simpa using hiy
    rw [hy_eq, Nat.add_mod]
    simp [Nat.mod_eq_of_lt hr, Nat.mul_mod_left]
  · intro h
    have hr_eq : r = y % w := by simpa using h
    have hmod : y % w = r := hr_eq.symm
    have hdecomp : r + (y / w) * w = y := by
      calc
        r + (y / w) * w = r + w * (y / w) := by rw [Nat.mul_comm]
        _ = y := by rw [← hmod]; exact Nat.mod_add_div y w
    have hineq : (y / w + 1) * w ≤ u + w - 1 - r := by
      rw [Nat.add_mul, Nat.one_mul]
      omega
    have hle : y / w + 1 ≤ n := (Nat.le_div_iff_mul_le hw).mpr hineq
    have hi : y / w < n := by omega
    rw [List.any_eq_true]
    refine ⟨y / w, by simpa using hi, ?_⟩
    simpa using (show y = r + (y / w) * w by omega)

/-! Disjoint singleton postings: the sum of their multiplicities counts the
    union. -/
private theorem sum_count_range (ys : List Nat) (r w n : Nat) (hw : 0 < w) :
    ((List.range n).map (fun i => ys.count (r + i * w))).sum =
      ys.countP (fun y => (List.range n).any (fun i => y == r + i * w)) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
      have hdisj : ∀ y ∈ ys, (y == r + n * w) = true →
          ((List.range n).any (fun i => y == r + i * w)) = false := by
        intro y hy hp
        cases hany : (List.range n).any (fun i => y == r + i * w)
        · rfl
        · rw [List.any_eq_true] at hany
          rcases hany with ⟨i, hi, hiy⟩
          simp at hp hiy
          have hin : i < n := by simpa using hi
          have hmul : i * w < n * w := Nat.mul_lt_mul_of_pos_right hin hw
          omega
      have hsplit := countP_or_of_disjoint (fun y => y == r + n * w)
        (fun y => (List.range n).any (fun i => y == r + i * w)) ys hdisj
      have hcongr :
          ys.countP (fun y => (List.range n ++ [n]).any (fun i => y == r + i * w)) =
            ys.countP (fun y => (y == r + n * w) ||
              (List.range n).any (fun i => y == r + i * w)) := by
        apply List.countP_congr
        intro y hy
        rw [List.any_append]
        cases h1 : (List.range n).any (fun i => y == r + i * w) <;>
          cases h2 : y == r + n * w <;> simp_all
      rw [hcongr, ← hsplit]
      unfold List.count
      omega

theorem sound_OffsetCount : ModuloClass.OffsetCount.Goal := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  let w := t + 1
  let r := x % w
  let n := (u + w - 1 - r) / w
  have hw : 0 < w := by dsimp [w]; omega
  have hspans : search.spans u t x = (List.range n).map (fun i => (r + i * w, r + i * w + 1)) := by rfl
  unfold fan
  rw [hspans]
  rw [List.map_map]
  change ((List.range n).map (fun i => lower ys (r + i * w + 1) - lower ys (r + i * w))).sum =
    ys.countP (search.test t x)
  have hterms :
      ((List.range n).map (fun i => lower ys (r + i * w + 1) - lower ys (r + i * w))) =
        ((List.range n).map (fun i => ys.count (r + i * w))) := by
    apply List.map_congr_left
    intro i hi
    exact lower_singleton_count hs (r + i * w)
  rw [hterms, sum_count_range ys r w n hw]
  apply List.countP_congr
  intro y hy
  have h := spans_spec u t x y (valid_lt hv hy)
  rw [hspans, member_range_singleton_iff] at h
  exact h

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_OffsetCount
