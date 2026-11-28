import TinylambOpt.ResearchProofs.SharedPairs.Pair_4ba3f0d9ab
import TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cba15416dd
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4ba3f0d9ab.V1 (Parts parts_first_split)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba.V1 (choose_mem_covers covers_mem_nil covers_nonempty lookup_of_mem_of_value mem_drop_after pairwise_lt_of_le_nodup tagged_lookup tagged_mem tagged_value)
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
theorem covers_parts {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : Parts xs ps := by
  induction xs generalizing ps with
  | nil =>
    simp only [covers, List.mem_singleton] at h
    subst ps
    exact .nil
  | cons x xs ih =>
    change ps ∈ (covers xs).flatMap (fun q => match q with
      | [] => [[(x, x)]]
      | (_, b) :: rest => [(x, x) :: q, (x, b) :: rest]) at h
    rw [List.mem_flatMap] at h
    obtain ⟨q, hq, hps⟩ := h
    cases q with
    | nil =>
      simp only [List.mem_singleton] at hps
      subst ps
      have hxs : xs = [] := covers_mem_nil.mp hq
      subst xs
      exact .singleton x [] [] .nil
    | cons e rest =>
      rw [List.mem_cons] at hps
      rcases hps with hps | hps
      · subst ps
        exact .singleton x xs (e :: rest) (ih hq)
      · rw [List.mem_singleton] at hps
        subst ps
        obtain ⟨d, hd, hrest⟩ := parts_first_split (ih hq)
        exact .bridge x xs d e.2 rest hd hrest

theorem parts_cover : ∀ {xs : List Nat} {ps : List Extent}, Parts xs ps →
    ∀ (_ : xs.Pairwise (fun a c => a < c)),
      ∀ n ∈ xs, ∃ e ∈ ps, e.1 ≤ n ∧ n ≤ e.2 := by
  intro xs ps h
  induction h with
  | nil =>
    intro _hsort m hm
    simp at hm
  | singleton x tl rest hrest ih =>
    intro hsort m hm
    have hsort_rest : tl.Pairwise (fun a c => a < c) := (List.pairwise_cons.mp hsort).2
    simp only [List.mem_cons] at hm
    rcases hm with rfl | hm
    · exact ⟨(m, m), by simp, by simp, by simp⟩
    · obtain ⟨e, he, he1, he2⟩ := ih hsort_rest m hm
      exact ⟨e, by simp [he], he1, he2⟩
  | bridge x tl d b rest hget hrest ih =>
    intro hsort m hm
    have hsort_tl : tl.Pairwise (fun a c => a < c) := (List.pairwise_cons.mp hsort).2
    have hlt : ∀ z ∈ tl, x < z := (List.pairwise_cons.mp hsort).1
    have hbmem : b ∈ tl := List.mem_iff_getElem?.mpr ⟨d, hget⟩
    have hxb : x < b := hlt b hbmem
    simp only [List.mem_cons] at hm
    rcases hm with rfl | hm
    · exact ⟨(m, b), by simp, by omega, by omega⟩
    · have hxm : x < m := hlt m hm
      by_cases hmb : m ≤ b
      · exact ⟨(x, b), by simp, by omega, hmb⟩
      · have hbm : b < m := Nat.lt_of_not_ge hmb
        have hmdrop : m ∈ tl.drop (d + 1) := mem_drop_after hsort_tl hget hm hbm
        have hsort_drop : (tl.drop (d + 1)).Pairwise (fun a c => a < c) := hsort_tl.drop
        obtain ⟨e, he, he1, he2⟩ := ih hsort_drop m hmdrop
        exact ⟨e, by simp [he], he1, he2⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cba15416dd
