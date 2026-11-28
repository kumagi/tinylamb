import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c543ba4ac7
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

namespace V1
theorem testBit_foldl_if_or {α : Type} (l : List α) (f : α → Nat)
    (c : α → Bool) (acc p : Nat) :
    (l.foldl (fun a x => if c x then a ||| f x else a) acc).testBit p =
      (acc.testBit p || l.any (fun x => c x && (f x).testBit p)) := by
  induction l generalizing acc with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons, List.any_cons]
      have hih := ih (if c x then acc ||| f x else acc)
      exact hih.trans (by
        by_cases hc : c x = true
        · simp [hc, Nat.testBit_or, Bool.or_assoc]
        · have hc' : c x = false := by cases h : c x <;> simp_all
          simp [hc'])

theorem testBit_foldl_or {α : Type} (l : List α) (f : α → Nat)
    (acc p : Nat) :
    (l.foldl (fun a x => a ||| f x) acc).testBit p =
      (acc.testBit p || l.any (fun x => (f x).testBit p)) := by
  simpa using (testBit_foldl_if_or l f (fun _ => true) acc p)

theorem rowMask_testBit (l : Layout) (n w i p : Nat) :
    (rowMask l n w i).testBit p =
      (lanes w).any (fun b => decide (l.bit n w i b = p)) := by
  unfold rowMask
  simpa [Nat.testBit_two_pow] using
    (testBit_foldl_or (lanes w) (fun b : Nat => 2 ^ l.bit n w i b) 0 p)

theorem rowBits_testBit (l : Layout) (n w i x p : Nat) :
    (rowBits l n w i x).testBit p =
      (lanes w).any (fun b => x.testBit b && decide (l.bit n w i b = p)) := by
  unfold rowBits
  simpa [Nat.testBit_two_pow] using
    (testBit_foldl_if_or (lanes w) (fun b : Nat => 2 ^ l.bit n w i b)
      (fun b : Nat => x.testBit b) 0 p)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c543ba4ac7
