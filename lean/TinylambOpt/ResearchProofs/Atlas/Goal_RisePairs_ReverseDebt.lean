import TinylambOpt.ResearchProofs.SharedPairs.Pair_fa6b49555f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_af59fc0c04
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.Atlas.Goal_TiePairs_Multiplicity

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `RisePairs.ReverseDebt` — `∀ x, measure x + measure x.reverse + (x.eraseDups.map (fun
  a => choose2 (x.count a))).sum = (choose2 x.length:Int)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_ReverseDebt
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fa6b49555f.V1 (cart_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_af59fc0c04.V1 (beq_comm_int countP_map_comp pairs_cons riseNat riseNat_cons tieNat tieNat_cons trichotomy_count)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.PairAggregates (choose2)





private theorem pairs_countP_append (P : Int × Int → Bool) (x y : Series) :
    (pairs (x ++ y)).countP P =
      (pairs x).countP P + (pairs y).countP P + (cart x y).countP P := by
  induction x with
  | nil => simp [pairs, cart]
  | cons a xs ih =>
      rw [List.cons_append, pairs_cons, pairs_cons, cart_cons]
      simp only [List.countP_append, List.map_append]
      rw [countP_map_comp, countP_map_comp]
      rw [ih]
      omega

private theorem cart_singleton_countP (u : Series) (a : Int) :
    (cart u [a]).countP rising = u.countP (fun b => b < a) := by
  induction u with
  | nil => simp [cart]
  | cons b bs ih =>
      simp [cart_cons, List.countP_cons, rising, ih]


private theorem riseNat_snoc (u : Series) (a : Int) :
    riseNat (u ++ [a]) = riseNat u + u.countP (fun b => b < a) := by
  unfold riseNat
  rw [pairs_countP_append rising u [a]]
  have hsingle : (pairs [a]).countP rising = 0 := by simp [pairs]
  rw [hsingle, cart_singleton_countP]
  omega




private theorem choose2_twice (n : Nat) : 2 * choose2 n = n * (n - 1) := by
  unfold choose2
  rcases Nat.mod_two_eq_zero_or_one n with h0 | h1
  · have he : n = 2 * (n / 2) := by omega
    rw [he]
    have hd : 2 ∣ (2 * (n / 2)) * (2 * (n / 2) - 1) := by
      refine ⟨(n / 2) * (2 * (n / 2) - 1), ?_⟩
      simp [Nat.mul_assoc]
    have hc := Nat.mul_div_cancel' hd
    omega
  · have he : n = 2 * (n / 2) + 1 := by omega
    rw [he]
    have hsub : 2 * (n / 2) + 1 - 1 = 2 * (n / 2) := by omega
    rw [hsub]
    have hd : 2 ∣ (2 * (n / 2) + 1) * (2 * (n / 2)) := by
      refine ⟨(2 * (n / 2) + 1) * (n / 2), ?_⟩
      simp [Nat.mul_assoc, Nat.mul_comm]
    have hc := Nat.mul_div_cancel' hd
    omega

private theorem choose2_succ (n : Nat) : choose2 (n + 1) = choose2 n + n := by
  have h1 := choose2_twice n
  have h2 := choose2_twice (n + 1)
  have hsub : n + 1 - 1 = n := by omega
  simp only [hsub] at h2
  have hp : n * (n - 1) + 2 * n = (n + 1) * n := by
    cases n with
    | zero => rfl
    | succ m =>
        simp only [Nat.add_sub_cancel, Nat.succ_mul, Nat.mul_succ]
        omega
  omega

private theorem main_nat (x : Series) :
    riseNat x + riseNat x.reverse + tieNat x = choose2 x.length := by
  induction x with
  | nil => simp [riseNat, tieNat, pairs, choose2]
  | cons a xs ih =>
      rw [riseNat_cons, List.reverse_cons, riseNat_snoc, List.countP_reverse, tieNat_cons]
      rw [List.length_cons, choose2_succ]
      have htri := trichotomy_count a xs
      omega

theorem sound_RisePairs_ReverseDebt : RisePairs.ReverseDebt.Goal := by
  intro x
  unfold RisePairs.measure
  have hm : ((pairs x).countP rising : Int) + ((pairs x.reverse).countP rising : Int) +
      ((pairs x).countP (fun p => p.1 == p.2) : Int) = (choose2 x.length : Int) := by
    exact_mod_cast main_nat x
  have ht := TinylambOpt.ResearchProofs.Atlas.Goal_TiePairs_Multiplicity.sound_TiePairs_Multiplicity x
  unfold TiePairs.measure at ht
  rw [← ht]
  exact hm

end TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_ReverseDebt
