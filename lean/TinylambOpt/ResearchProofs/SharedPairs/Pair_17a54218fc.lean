import TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping
import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_17a54218fc
open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping

namespace V1
theorem perm_of_nodup_mem {α : Type} [BEq α] [LawfulBEq α] {l₁ l₂ : List α}
    (h₁ : l₁.Nodup) (h₂ : l₂.Nodup) (hm : ∀ x : α, x ∈ l₁ ↔ x ∈ l₂) : l₁.Perm l₂ := by
  apply List.perm_iff_count.mpr
  intro x
  rw [h₁.count, h₂.count]
  by_cases hx : x ∈ l₁
  · have hx₂ : x ∈ l₂ := (hm x).mp hx
    simp [hx, hx₂]
  · have hx₂ : x ∉ l₂ := by
      intro hx'
      exact hx ((hm x).mpr hx')
    simp [hx, hx₂]

theorem range_pairwise : ∀ n : Nat, (List.range n).Pairwise (fun a b : Nat => a ≤ b)
  | 0 => by simp
  | n + 1 => by
      rw [List.range_succ, List.pairwise_append]
      refine ⟨range_pairwise n, by simp, ?_⟩
      intro a ha b hb
      simp only [List.mem_singleton] at hb
      subst b
      simp only [List.mem_range] at ha
      omega

theorem sortedNatTrans : ∀ a b c : Nat, decide (a ≤ b) = true → decide (b ≤ c) = true → decide (a ≤ c) = true := by
  intro a b c hab hbc
  simp at hab hbc ⊢
  omega

theorem sortedNatTotal : ∀ a b : Nat, (decide (a ≤ b) || decide (b ≤ a)) = true := by
  intro a b
  by_cases h : a ≤ b
  · simp [h]
  · have h' : b ≤ a := by omega
    simp [h, h']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_17a54218fc
