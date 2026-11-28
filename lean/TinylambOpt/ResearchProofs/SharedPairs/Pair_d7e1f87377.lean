import TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377
open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

namespace V1
theorem groups_short_none (initial : Bool) (l : Bytes) (h : l.length < 9) : groups initial l = none := by
  cases l with
  | nil => simp [groups]
  | cons a l =>
    cases l with
    | nil => simp [groups]
    | cons b l =>
      cases l with
      | nil => simp [groups]
      | cons c l =>
        cases l with
        | nil => simp [groups]
        | cons d l =>
          cases l with
          | nil => simp [groups]
          | cons e l =>
            cases l with
            | nil => simp [groups]
            | cons f l =>
              cases l with
              | nil => simp [groups]
              | cons g l =>
                cases l with
                | nil => simp [groups]
                | cons h8 l =>
                  cases l with
                  | nil => simp [groups]
                  | cons i l =>
                    simp at h
                    omega

theorem groups_cont (initial : Bool) (a b c d e f g h : UInt8) (rest : Bytes) :
    groups initial ([a,b,c,d,e,f,g,h,9] ++ rest) =
      (groups false rest).bind (fun p => some ([a,b,c,d,e,f,g,h] ++ p.1, p.2)) := by
  simp [groups]

theorem groups_body_aux (fuel : Nat) : ∀ (initial : Bool) (s : Bytes), s.length = fuel →
    (initial = false → s ≠ []) → ∀ tail : Bytes, groups initial (body s ++ tail) = some (s, tail) := by
  induction fuel using Nat.strongRecOn with
  | ind fuel ih =>
      intro initial s hlen hne tail
      by_cases hf0 : fuel = 0
      · have hlen0 : s.length = 0 := by omega
        have hs : s = [] := List.length_eq_zero_iff.mp hlen0
        subst s
        have hinit : initial = true := by cases initial <;> simp_all
        simp [body, groups, hinit]
      · cases s with
        | nil =>
          simp at hlen
          omega
        | cons a s =>
          cases s with
          | nil =>
            simp [body, groups]
          | cons b s =>
            cases s with
            | nil =>
              simp [body, groups]
            | cons c s =>
              cases s with
              | nil =>
                simp [body, groups]
              | cons d s =>
                cases s with
                | nil =>
                  simp [body, groups]
                | cons e s =>
                  cases s with
                  | nil =>
                    simp [body, groups]
                  | cons f s =>
                    cases s with
                    | nil =>
                      simp [body, groups]
                    | cons g s =>
                      cases s with
                      | nil =>
                        simp [body, groups]
                      | cons h s =>
                        cases s with
                        | nil =>
                          cases initial <;> simp [body, groups] at hne ⊢
                        | cons i rest =>
                          have htail_lt : (i :: rest).length < fuel := by
                            rw [show (i :: rest).length = rest.length + 1 by simp [Nat.add_assoc]]
                            rw [show (a :: b :: c :: d :: e :: f :: g :: h :: i :: rest).length = rest.length + 9 by simp [Nat.add_assoc]] at hlen
                            omega
                          rw [show body (a :: b :: c :: d :: e :: f :: g :: h :: i :: rest) =
                                [a,b,c,d,e,f,g,h,9] ++ body (i :: rest) by rfl]
                          rw [List.append_assoc]
                          rw [groups_cont]
                          have hrec := ih (i :: rest).length htail_lt false (i :: rest) rfl (by intro hf; simp) tail
                          rw [hrec]
                          simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377
