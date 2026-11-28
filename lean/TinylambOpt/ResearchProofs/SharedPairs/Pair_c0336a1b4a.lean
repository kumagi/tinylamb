import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c0336a1b4a
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.CStringEnd

namespace V1
theorem replicate_succ_append (n : Nat) (xs : Bytes) :
    List.replicate (n + 1) xs = List.replicate n xs ++ [xs] := by
  induction n with
  | zero => simp
  | succ n ih =>
      simpa [List.replicate_succ, ih]

theorem foldl_no_zero (xs : Bytes) (h : !xs.contains 0) :
    xs.foldl reader.step 0 = 0 := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
      have hmem : 0 ∉ b :: bs := by simpa using h
      have hb : b ≠ 0 := by
        intro hb0
        apply hmem
        simp [hb0]
      have hbsmem : 0 ∉ bs := by
        intro h0
        apply hmem
        simp [h0]
      have hbs : !bs.contains 0 := by simpa using hbsmem
      simp only [List.foldl_cons]
      rw [show reader.step 0 b = 0 by simp [reader, hb]]
      exact ih hbs

theorem foldl_absorb_two (xs : Bytes) : xs.foldl reader.step 2 = 2 := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
      simp only [List.foldl_cons]
      rw [show reader.step 2 b = 2 by simp [reader]]
      exact ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c0336a1b4a
