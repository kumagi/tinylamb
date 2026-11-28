import TinylambOpt.ResearchProofs.SharedPairs.Pair_f1212c07b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Submask.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f1212c07b9.V1 (bits_pairwise lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono mem_spans_iff mem_submasks_iff_bits searchBound_cut seek_eq_filter_member slice_eq_filter spans_ordered submasks_eq_step width_bound width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V8 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop filter_member_cons_of_ordered filter_member_eq_flatMap)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut GenInv and_eq_self_iff_bits genInv_base genInv_foldl gen_bits_spec gen_step getD_eq_getElem getD_toArray mem_gen_bits pairwise_gen_bits range_pairwise step valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask
open TinylambOpt.ResearchGoals.Compression.Wire




















-- Enumerating submasks by the foldl pass.

















theorem sound_OrderedProbe : Submask.OrderedProbe.Goal := by
  change orderedProbe search
  unfold orderedProbe
  intro u t x ys hv
  have hs := valid_pairwise hv
  unfold seek
  obtain ⟨hrs, hwf⟩ := spans_ordered u t x
  rw [seek_eq_filter_member hs hrs hwf]
  apply List.filter_congr
  intro y hy
  have hyu := valid_lt hv hy
  have h := mem_spans_iff u t x y hyu
  cases hm : member (search.spans u t x) y <;>
    cases ht : search.test t x y <;> simp_all [search]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Submask_OrderedProbe
