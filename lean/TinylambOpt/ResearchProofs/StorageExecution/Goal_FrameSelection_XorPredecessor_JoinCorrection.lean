import TinylambOpt.ResearchProofs.SharedPairs.Pair_a782d9595b
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `XorPredecessor.JoinCorrection` — `∀ a b, b≠[] → let p:=a.getLast?.getD 0; let
  x:=b.head?.getD 0; (write (a++b)).length+ubytes x=(write a).length+(write
  b).length+ubytes (p ^^^ x)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_JoinCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a782d9595b.V1 (uleb_len_eq_ubytes)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor


private theorem zip_append_pred (a b : List Nat) (p : Nat) :
    (a ++ b).zip (p :: (a ++ b)) =
      (a.zip (p :: a)) ++ (b.zip (a.getLast?.getD p :: b)) := by
  induction a generalizing p with
  | nil => simp
  | cons x xs ih =>
      simp [List.getLast?_cons, ih]

private theorem write_length (xs : List Nat) :
    (write xs).length = ((xs.zip (0 :: xs)).map (fun q => ubytes (q.1 ^^^ q.2))).sum := by
  simp [write, List.length_flatMap, uleb_len_eq_ubytes]

theorem sound_JoinCorrection : JoinCorrection.Goal := by
  intro a b hb
  dsimp
  cases b with
  | nil => simp at hb
  | cons x bs =>
      rw [write_length (a ++ x :: bs), write_length a, write_length (x :: bs)]
      have hzip : ((a ++ x :: bs).zip (0 :: (a ++ x :: bs))) =
          (a.zip (0 :: a)) ++ ((x :: bs).zip (a.getLast?.getD 0 :: x :: bs)) := by
        simpa using (zip_append_pred a (x :: bs) 0)
      rw [hzip]
      simp [List.map_append, List.sum_append, List.zip_cons_cons, Nat.xor_zero]
      rw [Nat.xor_comm x (a.getLast?.getD 0)]
      omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_JoinCorrection
