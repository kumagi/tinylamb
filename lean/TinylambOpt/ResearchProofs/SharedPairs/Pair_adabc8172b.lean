import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_adabc8172b
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BalanceFloor

namespace V1
theorem flatten_replicate_add (n m : Nat) (xs : List Nat) :
    (List.replicate (n + m) xs).flatten =
      (List.replicate n xs).flatten ++ (List.replicate m xs).flatten := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 + m = (n + m) + 1 by omega, List.replicate_succ,
        List.replicate_succ, List.flatten_cons, ih, List.flatten_cons]
      exact (List.append_assoc _ _ _).symm

theorem flatten_replicate_double (n : Nat) (xs : List Nat) :
    (List.replicate (n * 2) xs).flatten =
      (List.replicate n xs).flatten ++ (List.replicate n xs).flatten := by
  rw [← flatten_replicate_add]
  apply congrArg List.flatten
  apply congrArg (fun n => List.replicate n xs)
  omega

theorem flatten_replicate_rotate (n : Nat) (xs : List Nat) :
    (List.replicate n xs).flatten ++ xs = xs ++ (List.replicate n xs).flatten := by
  induction n with
  | zero => simp
  | succ n ih =>
      simp only [List.replicate_succ, List.flatten_cons]
      calc
        (xs ++ (List.replicate n xs).flatten) ++ xs =
            xs ++ ((List.replicate n xs).flatten ++ xs) := List.append_assoc _ _ _
        _ = xs ++ (xs ++ (List.replicate n xs).flatten) := by rw [ih]

theorem flatten_replicate_double_succ (n : Nat) (xs : List Nat) :
    ((List.replicate n xs).flatten ++ (List.replicate n xs).flatten) ++ xs =
      (List.replicate (n * 2 + 1) xs).flatten := by
  rw [show n * 2 + 1 = (n + n) + 1 by omega, List.replicate_succ,
    List.flatten_cons, flatten_replicate_add]
  let a := (List.replicate n xs).flatten
  calc
    (a ++ a) ++ xs = a ++ (a ++ xs) := List.append_assoc _ _ _
    _ = a ++ (xs ++ a) := by rw [flatten_replicate_rotate]
    _ = xs ++ (a ++ a) := by
      rw [← List.append_assoc, flatten_replicate_rotate, List.append_assoc]

theorem repeatPower_of_stitch {σ : Type} (f : Fold σ) (h : stitch f) : repeatPower f := by
  intro xs n
  induction n using Nat.strongRecOn with
  | _ k ih =>
      by_cases hk : k = 0
      · subst k
        simp [repeatState]
      · rw [repeatState.eq_1, dite_eq_right hk]
        have hdiv : k / 2 < k := Nat.div_lt_self (by omega) (by decide)
        have ih2 := ih (k / 2) hdiv
        have hsq : f.join (repeatState f (f.reference xs) (k / 2))
              (repeatState f (f.reference xs) (k / 2)) =
            f.reference ((List.replicate (k / 2) xs).flatten ++
              (List.replicate (k / 2) xs).flatten) := by
          simp only [ih2]
          exact h _ _
        have hdecomp : k / 2 * 2 + k % 2 = k := by
          rw [Nat.mul_comm]
          exact Nat.div_add_mod k 2
        by_cases he : k % 2 = 0
        · simp only [he, beq_self_eq_true, ite_true]
          rw [hsq]
          apply congrArg f.reference
          calc
            (List.replicate (k / 2) xs).flatten ++
                (List.replicate (k / 2) xs).flatten =
                (List.replicate (k / 2 * 2) xs).flatten :=
                  (flatten_replicate_double (k / 2) xs).symm
            _ = (List.replicate k xs).flatten :=
                  congrArg (fun n => (List.replicate n xs).flatten)
                    (by simpa [he] using hdecomp)
        · have ho : k % 2 = 1 := by omega
          simp only [ho, show (1 == 0) = false by decide, Bool.false_eq_true, ite_false]
          rw [hsq, h]
          apply congrArg f.reference
          calc
            ((List.replicate (k / 2) xs).flatten ++
                (List.replicate (k / 2) xs).flatten) ++ xs =
                (List.replicate (k / 2 * 2 + 1) xs).flatten :=
                  flatten_replicate_double_succ (k / 2) xs
            _ = (List.replicate k xs).flatten :=
                  congrArg (fun n => (List.replicate n xs).flatten)
                    (by simpa [ho] using hdecomp)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_adabc8172b
