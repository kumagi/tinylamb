import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c1c91965a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `ReplyCycle.CollisionCorrection` — `∀ n db b, injective pattern n db b = ((partitions
  pattern.freeVars).map (fun bs => mobius bs * collapsed pattern n db b bs)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_CollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c1c91965a.V1 (coeff_id collapsed_eq_full constOnB ind_zero_of_support_zero injective_eq_full ref_le_supp02 ref_le_supp13 ref_nonneg ref_zero_of_edge_zero reference_reply support_supp support_supp_atom)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134.V1 (support_any)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b.V1 (F4 bind4 const_mul_rsum4 countP_eq_rsum ind ind_le_one ind_nonneg ite_and_comm list_cast_sum list_sum_congr list_sum_mul_right rsum rsum4_ext rsum4_swap12 rsum4_swap23 rsum4_swap34 rsum4_zero rsum_add rsum_chain1 rsum_chain2 rsum_chain3 rsum_comm rsum_congr rsum_const_mul rsum_const_zero rsum_eq_zero_of_nonneg rsum_le rsum_mul_const rsum_nonneg rsum_product rsum_single rsum_succ rsum_zero rsum_zero_of_all_zero sum_rsum4)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

/-! Finite-range sum helpers over `Int` (Std only, no Mathlib). -/














/-! Indicator view of the support of an edge relation. -/








/-! Cardinality bound for the four-cycle. -/













/-! Collision correction (temporary exploration). -/


















theorem sound_ReplyCycle_CollisionCorrection :
    TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle.CollisionCorrection.Goal := by
  intro n db b
  have hR : ((partitions pattern.freeVars).map (fun bs =>
      mobius bs * collapsed pattern n db b bs)).sum =
      rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
        ((partitions pattern.freeVars).map (fun bs =>
          mobius bs * (if constOnB bs a c d e then F4 db b a c d e else 0))).sum)))) := by
    calc
      ((partitions pattern.freeVars).map (fun bs =>
          mobius bs * collapsed pattern n db b bs)).sum =
          ((partitions pattern.freeVars).map (fun bs =>
            rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
              mobius bs * (if constOnB bs a c d e then F4 db b a c d e else 0))))))).sum := by
                apply list_sum_congr
                intro bs hbs
                rw [collapsed_eq_full bs hbs n db b]
                exact const_mul_rsum4 n (mobius bs) (fun a c d e =>
                  if constOnB bs a c d e then F4 db b a c d e else 0)
      _ = rsum n (fun a => rsum n (fun c => rsum n (fun d => rsum n (fun e =>
            ((partitions pattern.freeVars).map (fun bs =>
              mobius bs * (if constOnB bs a c d e then F4 db b a c d e else 0))).sum)))) := by
                exact sum_rsum4 n (partitions pattern.freeVars) (fun bs a c d e =>
                  mobius bs * (if constOnB bs a c d e then F4 db b a c d e else 0))
  rw [injective_eq_full, hR]
  apply rsum4_ext
  intro a c d e ha hc hd he
  rw [show ((partitions pattern.freeVars).map (fun bs =>
        mobius bs * (if constOnB bs a c d e then F4 db b a c d e else 0))).sum =
      ((partitions pattern.freeVars).map (fun bs =>
        mobius bs * (if constOnB bs a c d e then (1 : Int) else 0))).sum * F4 db b a c d e by
      rw [← list_sum_mul_right]
      apply list_sum_congr
      intro bs hbs
      by_cases h : constOnB bs a c d e <;> simp [h]]
  rw [coeff_id]
  by_cases h : [a, c, d, e].Nodup <;> simp [h]

end TinylambOpt.ResearchProofs.Atlas.Goal_ReplyCycle_CollisionCorrection
