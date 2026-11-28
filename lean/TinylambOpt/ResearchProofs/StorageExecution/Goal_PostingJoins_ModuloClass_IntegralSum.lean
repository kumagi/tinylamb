import TinylambOpt.ResearchProofs.SharedPairs.Pair_115a7b82aa
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a
import TinylambOpt.ResearchProofs.SharedPairs.Sig_695e78d5b4
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5e3986b5a9

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ModuloClass.IntegralSum` — Subtraction on a stored prefix-sum column yields the
  right payload sum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_IntegralSum
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5e3986b5a9.V1 (filter_lt_prefix_filter_lt integralSum_of_spec lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut seek_eq_filter_member slice_eq_filter slice_sum total_eq_seek_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_695e78d5b4.V1 (mem_mod_spans)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a.V1 (drop_take_eq_take_drop)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_115a7b82aa.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec filter_member_cons_of_ordered filter_member_eq_flatMap getD_eq_getElem getD_toArray inR member_cons member_lower_bound sum_flatMap_nat take_sum_split valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass
open TinylambOpt.ResearchGoals.Compression.Wire

/-! A self-contained certificate for `ModuloClass.IntegralSum`.
The binary lower bound cuts the sorted key column exactly at each singleton
residue posting, so a difference of stored prefix sums recovers the payload
sum of every key with the left key's residue modulo `t + 1` (within `[0,u)`).
The generic reduction is shared with the other posting-join certificates:
`total` equals the sum of `seek`, spans are ordered and disjoint, and each
span's coverage agrees with the predicate on every `y < u`. -/


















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













/-! Each posting interval is the singleton `{r + i*w}` with `r = x % w`,
`w = t+1`. For `y < u`, membership in the generated list is exactly equality
of residues modulo `w`. -/


private theorem spec : SpansSpec search := by
  intro u t x y hyu
  exact mem_mod_spans hyu

private theorem ordered : SpansOrdered search := by
  intro u t x
  simp only [search]
  constructor
  · rw [List.pairwise_map, List.pairwise_iff_getElem]
    intro i j hi hj hij
    simp only [List.getElem_map, List.getElem_range]
    have hij' : i + 1 ≤ j := by omega
    have hmul : (i + 1) * (t + 1) ≤ j * (t + 1) := Nat.mul_le_mul_right (t + 1) hij'
    have hsucc : (i + 1) * (t + 1) = i * (t + 1) + (t + 1) := by rw [Nat.succ_mul]
    omega
  · intro p hp
    simp only [List.mem_map, List.mem_range] at hp
    rcases hp with ⟨i, _, rfl⟩
    simp

theorem sound_IntegralSum :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass.IntegralSum.Goal :=
  integralSum_of_spec spec ordered

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_IntegralSum
