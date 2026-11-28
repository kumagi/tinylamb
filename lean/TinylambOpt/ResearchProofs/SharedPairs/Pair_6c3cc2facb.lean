import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6c3cc2facb
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem common_cons (p : Nat) (ps : Symbol) (x : Nat) (xs : Symbol) (h : p == x) :
    common (p :: ps) (x :: xs) = common ps xs + 1 := by
  show (if p == x then 1 + common ps xs else 0) = common ps xs + 1
  rw [if_pos h]
  omega

theorem take_common_eq : ∀ (prev s : Symbol),
    prev.take (common prev s) = s.take (common prev s) := by
  intro prev
  induction prev with
  | nil => intro s; rfl
  | cons p ps ih =>
      intro s
      cases s with
      | nil => rfl
      | cons x xs =>
          by_cases h : p == x
          · rw [common_cons p ps x xs h, List.take_succ_cons, List.take_succ_cons]
            have hpx : p = x := eq_of_beq h
            subst hpx
            exact congrArg (fun t => p :: t) (ih xs)
          · have hc : common (p :: ps) (x :: xs) = 0 := by
              show (if p == x then 1 + common ps xs else 0) = 0
              rw [if_neg h]
            rw [hc]
            rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6c3cc2facb
