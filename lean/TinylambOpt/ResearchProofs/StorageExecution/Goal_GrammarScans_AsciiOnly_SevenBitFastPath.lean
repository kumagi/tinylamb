import TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.SevenBitFastPath` — `∀ x, matched reader x 0 = (expand x).all (· < 128)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_SevenBitFastPath
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f196123f20.V1 (bad_append bad_flatten_replicate compile_table exists_or_bad step_fold)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d85e4cdf5f.V1 (power_const power_id)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! ## Small-input truth checks -/

private def samples : List Rope :=
  [ .lit [], .lit [65], .lit [200], .lit [65, 200], .lit [200, 65],
    .cat (.lit [65]) (.lit [200]), .cat (.lit [200]) (.lit [65]),
    .rep 0 (.lit [200]), .rep 2 (.lit [65]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 200]), .cat (.rep 2 (.lit [65])) (.lit [200]),
    .cat (.rep 3 (.lit [127])) (.rep 2 (.lit [128, 65])) ]

private def check : Bool :=
  samples.all fun x => matched reader x 0 == (expand x).all (fun b => b < 128)

#eval check

example : check := by native_decide

/-! The reader is sticky: a byte ≥ 128 sends it to rejecting state 1,
    which is absorbing; ASCII bytes leave the state unchanged. -/





/-! The only two transition tables this reader can compile to. -/




private theorem all_lt_iff (s : Bytes) :
    s.all (fun b => b < 128) = true ↔ ∀ b ∈ s, b < 128 := by
  induction s with
  | nil => simp
  | cons b bs ih => simp [ih]

theorem sound_SevenBitFastPath : AsciiOnly.SevenBitFastPath.Goal := by
  intro x
  rw [matched, compile_table]
  by_cases hs : ∃ b ∈ expand x, 128 ≤ b
  · rw [if_pos hs]
    have hnot : ¬ (∀ b ∈ expand x, b < 128) := by
      rcases hs with ⟨b, hbmem, hb128⟩
      intro h
      have hlt := h b hbmem
      omega
    have hallf : (expand x).all (fun b => b < 128) = false := by
      cases h : (expand x).all (fun b => b < 128) <;> simp at h ⊢
      exact hnot h
    rw [hallf]
    simp [applyT, reader]
  · rw [if_neg hs]
    have hallt : (expand x).all (fun b => b < 128) = true := by
      apply (all_lt_iff (expand x)).2
      intro b hbmem
      by_cases hb : b < 128
      · exact hb
      · exact False.elim (hs ⟨b, hbmem, by omega⟩)
    rw [hallt]
    simp [applyT, reader]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_SevenBitFastPath
