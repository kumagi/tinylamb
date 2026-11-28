import TinylambOpt.ResearchProofs.SharedPairs.Pair_9d52dbf219
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.LeftMultiplicity` — Charge one left placeholder when zero right keys match,
  including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9d52dbf219.V1 (fan_eq_seek_length filter_member_eq_flatMap integralSum_of_spec leftMultiplicity_of_spec lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono offsetCount_of_spec orderedProbe_of_spec searchBound_cut seek_eq_filter_member slice_eq_filter slice_length slice_sum total_eq_seek_sum width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6.V1 (filter_member_cons_of_ordered)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (optional_eq optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (member_cons optional_ordered valid_lt valid_pairwise)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V10 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec drop_take_eq_take_drop getD_eq_getElem getD_toArray member_append member_optional optional_append_ordered sum_flatMap_nat take_filter_prefix take_sum_split)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart
open TinylambOpt.ResearchGoals.Compression.Wire










/-! ## Binary lower bound -/

















/-! ## Ordered spans and their generic consequences -/

















/-! ## Apart-specific span certificate -/

private theorem spec : SpansSpec search := by
  intro u t x y hyu
  simp only [search, member_append, Bool.or_eq_true, member_optional]
  constructor
  · intro h
    rcases h with ⟨_, h2⟩ | ⟨h1, _⟩
    · simp
      omega
    · simp
      omega
  · intro ht
    simp only [Bool.or_eq_true, decide_eq_true_eq] at ht
    rcases ht with h | h
    · right
      exact ⟨h, hyu⟩
    · left
      exact ⟨Nat.zero_le _, by omega⟩

private theorem ordered : SpansOrdered search := by
  intro u t x
  simp only [search]
  refine ⟨?_, ?_⟩
  · by_cases h1 : 0 < min u (x - t) <;> by_cases h2 : x + t + 1 < u <;>
      simp [optional_eq, h1, h2, List.pairwise_cons] <;> omega
  · intro p hp
    simp only [List.mem_append] at hp
    rcases hp with hp | hp
    · by_cases h1 : 0 < min u (x - t) <;> simp [optional_eq, h1] at hp <;>
        (rcases hp with rfl; omega)
    · by_cases h2 : x + t + 1 < u <;> simp [optional_eq, h2] at hp <;>
        (rcases hp with rfl; omega)

theorem sound_LeftMultiplicity : Apart.LeftMultiplicity.Goal := leftMultiplicity_of_spec spec ordered

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_LeftMultiplicity
