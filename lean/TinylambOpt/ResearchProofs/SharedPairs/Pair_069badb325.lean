import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_069badb325
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem fold_cond_or_bit_iff {α : Type} (l : List α) (p : α → Bool) (f : α → Nat)
    (acc k : Nat) :
    (l.foldl (fun a b => if p b then a ||| f b else a) acc).testBit k = true ↔
      acc.testBit k = true ∨ ∃ b ∈ l, p b = true ∧ (f b).testBit k = true := by
  induction l generalizing acc with
  | nil => simp
  | cons b bs ih =>
      simp only [List.foldl_cons]
      by_cases hp : p b = true
      · simp [hp, Nat.testBit_or, ih, Bool.or_assoc, Bool.or_comm, Bool.or_left_comm, or_assoc]
      · simp [hp, ih]

theorem fold_or_bit_iff {α : Type} (l : List α) (f : α → Nat) (acc k : Nat) :
    (l.foldl (fun a b => a ||| f b) acc).testBit k = true ↔
      acc.testBit k = true ∨ ∃ b ∈ l, (f b).testBit k = true := by
  simpa using (fold_cond_or_bit_iff l (fun _ => true) f acc k)

theorem nat_or_left_comm (a b c : Nat) : a ||| (b ||| c) = b ||| (a ||| c) := by
  rw [← Nat.or_assoc, Nat.or_comm a b, Nat.or_assoc]

theorem foldl_cond_or_acc (l : List Nat) (p : Nat → Bool) (f : Nat → Nat)
    (acc : Nat) :
    l.foldl (fun a b => if p b then a ||| f b else a) acc =
      acc ||| l.foldl (fun a b => if p b then a ||| f b else a) 0 := by
  induction l generalizing acc with
  | nil => simp
  | cons b bs ih =>
      by_cases hp : p b = true
      · simp only [List.foldl_cons, hp, ite_true]
        rw [ih (acc ||| f b), ih (0 ||| f b)]
        simp only [Nat.zero_or]
        exact Nat.or_assoc acc (f b) (bs.foldl (fun a b => if p b = true then a ||| f b else a) 0)
      · simp only [List.foldl_cons, hp, ite_false]
        exact ih acc

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_069badb325
