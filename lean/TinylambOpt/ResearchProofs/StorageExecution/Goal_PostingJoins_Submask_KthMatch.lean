import TinylambOpt.ResearchProofs.SharedPairs.Pair_f1212c07b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Submask.KthMatch` — Top offset within the matching postings preserves tie
  multiplicity and right ordering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_KthMatch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f1212c07b9.V1 (bits_pairwise lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono mem_spans_iff mem_submasks_iff_bits searchBound_cut seek_eq_filter_member slice_eq_filter spans_ordered submasks_eq_step width_bound width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V8 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop filter_member_cons_of_ordered filter_member_eq_flatMap)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut GenInv and_eq_self_iff_bits genInv_base genInv_foldl gen_bits_spec gen_step getD_eq_getElem getD_toArray mem_gen_bits pairwise_gen_bits range_pairwise step valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask
open TinylambOpt.ResearchGoals.Compression.Wire




















-- Enumerating submasks by the foldl pass.


















private theorem slice_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    (slice ys a b).length = lower ys b - lower ys a := by
  unfold slice
  rw [List.length_take, List.length_drop]
  have hla := lower_le_length hs a
  have hlb := lower_le_length hs b
  by_cases hab : a ≤ b
  · have hmono := lower_mono hs hab
    rw [Nat.min_eq_left (by omega : lower ys b - lower ys a ≤ ys.length - lower ys a)]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz]
    simp

private theorem nth_eq_flatMap {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    (rs : Ranges) (k : Nat) :
    nth ys rs k = (rs.flatMap (fun p => slice ys p.1 p.2))[k]? := by
  induction rs generalizing k with
  | nil => simp [nth]
  | cons p rs ih =>
    obtain ⟨a, b⟩ := p
    simp only [nth, List.flatMap_cons]
    have hslen : (slice ys a b).length = lower ys b - lower ys a := slice_length hs a b
    by_cases hk : k < lower ys b - lower ys a
    · rw [ite_eq_left hk]
      have hk' : k < (slice ys a b).length := by omega
      rw [List.getElem?_append_left hk']
      unfold slice
      simp only [List.getElem?_take, List.getElem?_drop]
      simp [hk]
    · rw [ite_eq_right hk]
      have hge : (slice ys a b).length ≤ k := by omega
      rw [List.getElem?_append_right hge]
      rw [show k - (slice ys a b).length = k - (lower ys b - lower ys a) by rw [hslen]]
      exact ih (k - (lower ys b - lower ys a))

theorem sound_KthMatch : TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask.KthMatch.Goal := by
  intro u t x ys k hv
  have hs := valid_pairwise hv
  have hord := spans_ordered u t x
  rw [nth_eq_flatMap hs]
  rw [seek_eq_filter_member hs hord.1 hord.2]
  apply congrArg (fun l : List Nat => l[k]?)
  apply List.filter_congr
  intro y hy
  apply Bool.eq_iff_iff.mpr
  simpa only [search, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] using
    (mem_spans_iff u t x y (valid_lt hv hy))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_KthMatch
