import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a792a35093
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.CastOverlap

namespace V1
theorem ind_eq (z : Int) : (if z == 0 then (0 : Int) else 1) =
    if z != 0 then 1 else 0 := by
  by_cases h : z = 0 <;> simp [h]

theorem cast_list_sum (l : List Nat) (f : Nat → Nat) :
    ((l.map f).sum : Int) = ((l.map (fun x => (f x : Int))).sum) := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih]

theorem countP_eq_sum (l : List Nat) (p : Nat → Bool) :
    ((l.countP p : Nat) : Int) = ((l.map (fun x => if p x then (1 : Int) else 0)).sum) := by
  induction l with
  | nil => simp
  | cons a l ih => by_cases h : p a = true <;> simp [h, ih] <;> omega

theorem nat_pow_two (a : Nat) : a ^ 2 = a * a := by
  simp [Nat.pow_succ, Nat.pow_zero]

theorem support_all (n : Nat) (db : DB) (b : Bind) (src dst : Nat)
    (hs : src ∈ [2, 3, 0, 1]) (hd : dst ∈ [2, 3, 0, 1]) :
    support n db (⟨0, src, dst⟩ : Atom) pattern b =
      support n db (⟨0, 0, 2⟩ : Atom) pattern b := by
  simp [support, pattern, hs, hd]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a792a35093
