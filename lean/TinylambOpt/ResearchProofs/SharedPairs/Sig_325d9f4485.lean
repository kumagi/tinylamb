import TinylambOpt.ResearchProofs.SharedPairs.Pair_854b4e2880
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_325d9f4485
open TinylambOpt.ResearchProofs.SharedPairs.Pair_854b4e2880.V1 (bestD bestD_append_bestD bestD_bestD bestD_eq_of_perm geNat geNat_total geNat_trans leNat leNat_total leNat_trans merge_take merge_take_left merge_take_right pairwise_sort_ge pairwise_sort_le removeAll_eq_self_of_disjoint reverse_mergeSort_eq sorted_append_bestD sorted_prefix_ge top_eq_bestD)
open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates
open TinylambOpt.ResearchGoals.QueryRewrites

namespace V1
theorem frequency_append_disjoint {a b : List Nat}
    (h : ∀ k ∈ a, k ∉ b) : frequency (a ++ b) = frequency a ++ frequency b := by
  unfold frequency
  rw [List.eraseDups_append, removeAll_eq_self_of_disjoint h, List.map_append]
  congr 1
  · apply List.map_congr_left
    intro x hx
    have hxa : x ∈ a := List.mem_eraseDups.mp hx
    have hxb : b.count x = 0 := (List.count_eq_zero).2 (h x hxa)
    simp [List.count_append, hxb]
  · apply List.map_congr_left
    intro x hx
    have hxb : x ∈ b := List.mem_eraseDups.mp hx
    have hxa : x ∉ a := by
      intro hxain
      exact h x hxain hxb
    have hxa0 : a.count x = 0 := (List.count_eq_zero).2 hxa
    simp [List.count_append, hxa0]

theorem counts_flatten_perm : ∀ (shards : List (List Nat)),
    shards.Pairwise (fun a b => ∀ k ∈ a, ¬ k ∈ b) →
    ((frequency shards.flatten).map Prod.snd).Perm
      (shards.flatMap (fun s => (frequency s).map Prod.snd)) := by
  intro shards hpair
  induction shards with
  | nil => simp [frequency]
  | cons sh rest ih =>
      have hhead : ∀ t ∈ rest, ∀ k ∈ sh, k ∉ t := (List.pairwise_cons.mp hpair).1
      have htail : rest.Pairwise (fun a b => ∀ k ∈ a, ¬ k ∈ b) := (List.pairwise_cons.mp hpair).2
      have hdisj : ∀ k ∈ sh, k ∉ rest.flatten := by
        intro k hk hkflat
        rcases List.mem_flatten.mp hkflat with ⟨t, ht, hkt⟩
        exact hhead t ht k hk hkt
      simp only [List.flatten_cons, List.flatMap_cons]
      rw [frequency_append_disjoint hdisj, List.map_append]
      exact (ih htail).append_left ((frequency sh).map Prod.snd)

theorem bestD_flatMap_bestD : ∀ (shards : List (List Nat)),
    bestD 10 (shards.flatMap (fun s => bestD 10 ((frequency s).map Prod.snd))) =
      bestD 10 (shards.flatMap (fun s => (frequency s).map Prod.snd)) := by
  intro shards
  induction shards with
  | nil => simp
  | cons sh rest ih =>
      simp only [List.flatMap_cons]
      rw [bestD_append_bestD 10 (bestD 10 ((frequency sh).map Prod.snd))
          (List.flatMap (fun s => bestD 10 ((frequency s).map Prod.snd)) rest)]
      rw [bestD_bestD]
      rw [ih]
      rw [← bestD_append_bestD 10 ((frequency sh).map Prod.snd)
          (List.flatMap (fun s => (frequency s).map Prod.snd) rest)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_325d9f4485
