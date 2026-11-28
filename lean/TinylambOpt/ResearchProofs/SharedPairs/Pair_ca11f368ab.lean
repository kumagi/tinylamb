import TinylambOpt.ResearchGoals.JitKernels.TierInvestment

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab
open TinylambOpt.ResearchGoals.JitKernels.TierInvestment

namespace V1
theorem sum_scalar_take_drop (t : Tariff) : ∀ (xs : List Batch) (k : Nat),
    ((xs.take k).map (scalar t)).sum + ((xs.drop k).map (scalar t)).sum = (xs.map (scalar t)).sum := by
  intro xs
  induction xs with
  | nil => intro k; cases k <;> rfl
  | cons a as ih =>
      intro k
      cases k with
      | zero => simp
      | succ k =>
          have h := ih k
          rw [List.take_succ_cons, List.drop_succ_cons]
          simp only [List.map_cons, List.sum_cons]
          omega

theorem sum_net (t : Tariff) : ∀ (l : List Batch),
    (l.map (net t)).sum = ((l.map (scalar t)).sum : Int) - ((l.map (compiled t)).sum : Int) := by
  intro l
  induction l with
  | nil => rfl
  | cons b bs ih =>
      rw [List.map_cons, List.map_cons, List.map_cons,
        List.sum_cons, List.sum_cons, List.sum_cons, ih]
      simp only [net]
      omega

theorem bill_eq (t : Tariff) : ∀ (xs : List Batch) (k : Nat), k < xs.length →
    (bill t xs k : Int) = ((xs.map (scalar t)).sum : Int) + (t.compile : Int)
      - ((xs.drop k).map (net t)).sum := by
  intro xs k hk
  have h1 := sum_scalar_take_drop t xs k
  have h2 := sum_net t (xs.drop k)
  unfold bill
  rw [if_pos hk, h2]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ca11f368ab
