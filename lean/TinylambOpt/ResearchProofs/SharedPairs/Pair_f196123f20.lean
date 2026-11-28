import TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f.V1 (power_const power_id)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

namespace V1
theorem step_fold (s : Bytes) (q : Nat) :
    s.foldl reader.step q = if (∃ b ∈ s, 128 ≤ b) then 1 else q := by
  induction s generalizing q with
  | nil => simp [reader]
  | cons b bs ih =>
      rw [List.foldl_cons, ih]
      by_cases hb : 128 ≤ b
      · have hmem : ∃ c ∈ b :: bs, 128 ≤ c := ⟨b, by simp, hb⟩
        rw [if_pos hmem]
        have hnotlt : ¬ b < 128 := by omega
        simp [reader, hnotlt]
      · have hblt : b < 128 := by omega
        by_cases hm : ∃ c ∈ bs, 128 ≤ c
        · have hmem : ∃ c ∈ b :: bs, 128 ≤ c := by
            rcases hm with ⟨c, hc, hc128⟩
            exact ⟨c, by simp [hc], hc128⟩
          rw [if_pos hmem, if_pos hm]
        · have hmem : ¬ ∃ c ∈ b :: bs, 128 ≤ c := by
            rintro ⟨c, hc, hc128⟩
            simp at hc
            rcases hc with rfl | hc
            · exact hb hc128
            · exact hm ⟨c, hc, hc128⟩
          rw [if_neg hmem, if_neg hm]
          simp [reader, hblt]

theorem bad_append (xs ys : Bytes) :
    (∃ b ∈ xs ++ ys, 128 ≤ b) ↔
      (∃ b ∈ xs, 128 ≤ b) ∨ (∃ b ∈ ys, 128 ≤ b) := by
  constructor
  · rintro ⟨b, hbmem, hb128⟩
    rcases List.mem_append.mp hbmem with h | h
    · exact Or.inl ⟨b, h, hb128⟩
    · exact Or.inr ⟨b, h, hb128⟩
  · rintro (⟨b, hbmem, hb128⟩ | ⟨b, hbmem, hb128⟩)
    · exact ⟨b, List.mem_append.mpr (Or.inl hbmem), hb128⟩
    · exact ⟨b, List.mem_append.mpr (Or.inr hbmem), hb128⟩

theorem exists_or_bad (xs ys : Bytes) :
    (∃ b, (b ∈ xs ∨ b ∈ ys) ∧ 128 ≤ b) ↔
      (∃ b ∈ xs, 128 ≤ b) ∨ (∃ b ∈ ys, 128 ≤ b) := by
  constructor
  · rintro ⟨b, h | h, hb⟩
    · exact Or.inl ⟨b, h, hb⟩
    · exact Or.inr ⟨b, h, hb⟩
  · rintro (⟨b, h, hb⟩ | ⟨b, h, hb⟩)
    · exact ⟨b, Or.inl h, hb⟩
    · exact ⟨b, Or.inr h, hb⟩

theorem bad_flatten_replicate (k : Nat) (s : Bytes) :
    (∃ b ∈ (List.replicate k s).flatten, 128 ≤ b) ↔
      0 < k ∧ (∃ b ∈ s, 128 ≤ b) := by
  simp only [List.mem_flatten, List.mem_replicate]
  constructor
  · rintro ⟨b, ⟨l, ⟨hkne, hl⟩, hbl⟩, hb128⟩
    subst l
    exact ⟨Nat.pos_of_ne_zero hkne, ⟨b, hbl, hb128⟩⟩
  · rintro ⟨hkpos, ⟨b, hbmem, hb128⟩⟩
    exact ⟨b, ⟨s, ⟨Nat.ne_of_gt hkpos, rfl⟩, hbmem⟩, hb128⟩

theorem compile_table (x : Rope) :
    compile reader x = if (∃ b ∈ expand x, 128 ≤ b) then [1, 1] else [0, 1] := by
  induction x with
  | lit s =>
      change (List.range 2).map (fun q => s.foldl reader.step q) =
        if (∃ b ∈ s, 128 ≤ b) then [1, 1] else [0, 1]
      rw [show List.range 2 = [0, 1] by decide]
      by_cases hs : ∃ b ∈ s, 128 ≤ b <;> simp [step_fold, hs]
  | cat a b iha ihb =>
      rw [compile, iha, ihb, expand]
      by_cases ha : ∃ c ∈ expand a, 128 ≤ c <;>
        by_cases hb : ∃ c ∈ expand b, 128 ≤ c <;>
          simp [ha, hb, chain, applyT, exists_or_bad]
  | rep k a ih =>
      rw [compile, ih]
      change power k (if (∃ b ∈ expand a, 128 ≤ b) then [1, 1] else [0, 1]) =
        if (∃ b ∈ (List.replicate k (expand a)).flatten, 128 ≤ b) then [1, 1] else [0, 1]
      by_cases hs : ∃ b ∈ expand a, 128 ≤ b
      · rw [if_pos hs]
        by_cases hk : k = 0
        · subst k
          simp [power]
          decide
        · have hmem : ∃ b ∈ (List.replicate k (expand a)).flatten, 128 ≤ b :=
            (bad_flatten_replicate k (expand a)).2 ⟨Nat.pos_of_ne_zero hk, hs⟩
          rw [if_pos hmem]
          simp [power_const, hk]
      · rw [if_neg hs]
        have hmem : ¬ ∃ b ∈ (List.replicate k (expand a)).flatten, 128 ≤ b := by
          intro h
          exact hs ((bad_flatten_replicate k (expand a)).1 h).2
        rw [if_neg hmem]
        simp [power_id]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20
