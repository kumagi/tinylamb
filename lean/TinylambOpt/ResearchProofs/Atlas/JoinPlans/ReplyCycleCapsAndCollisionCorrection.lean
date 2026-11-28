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
- `ReplyCycle.FractionalCap` — `∀ n db b weights den, cover pattern weights den →
  (reference pattern n (fun r x y => if db r x y == 0 then 0 else 1) b).toNat ^ den ≤
  ((pattern.atoms.zip weights).map (fun (a,w) => support n db a pattern b ^ w)).prod`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.JoinPlans.ReplyCycleCapsAndCollisionCorrection
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c1c91965a.V1 (coeff_id collapsed_eq_full constOnB ind_zero_of_support_zero injective_eq_full ref_le_supp02 ref_le_supp13 ref_nonneg ref_zero_of_edge_zero reference_reply support_supp support_supp_atom)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134.V1 (support_any)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5826ea2b.V1 (F4 bind4 const_mul_rsum4 countP_eq_rsum ind ind_le_one ind_nonneg ite_and_comm list_cast_sum list_sum_congr list_sum_mul_right rsum rsum4_ext rsum4_swap12 rsum4_swap23 rsum4_swap34 rsum4_zero rsum_add rsum_chain1 rsum_chain2 rsum_chain3 rsum_comm rsum_congr rsum_const_mul rsum_const_zero rsum_eq_zero_of_nonneg rsum_le rsum_mul_const rsum_nonneg rsum_product rsum_single rsum_succ rsum_zero rsum_zero_of_all_zero sum_rsum4)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

/-! Finite-range sum helpers over `Int` (Std only, no Mathlib). -/














/-! Indicator view of the support of an edge relation. -/








/-! Cardinality bound for the four-cycle. -/













theorem sound_FractionalCap : TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle.FractionalCap.Goal := by
  intro n db b weights den hcover
  rcases hcover with ⟨hden, hwlen, hcov⟩
  have hwlen4 : weights.length = 4 := by simpa [pattern] using hwlen
  cases weights with
  | nil => simp at hwlen4
  | cons w0 ws =>
    cases ws with
    | nil => simp at hwlen4
    | cons w1 ws =>
      cases ws with
      | nil => simp at hwlen4
      | cons w2 ws =>
        cases ws with
        | nil => simp at hwlen4
        | cons w3 ws =>
          cases ws with
          | nil =>
            have h1 : den ≤ w0 + w1 := by
              have hh := hcov 1 (by simp [pattern])
              simpa [pattern] using hh
            have h2 : den ≤ w1 + w2 := by
              have hh := hcov 2 (by simp [pattern])
              simpa [pattern] using hh
            have h3 : den ≤ w2 + w3 := by
              have hh := hcov 3 (by simp [pattern])
              simpa [pattern] using hh
            have h4 : den ≤ w3 + w0 := by
              have hh := hcov 0 (by simp [pattern])
              have hh' : den ≤ w0 + w3 := by simpa [pattern] using hh
              omega
            let E0 := support n db ⟨0, 0, 1⟩ pattern b
            let E1 := support n db ⟨0, 1, 2⟩ pattern b
            let E2 := support n db ⟨0, 2, 3⟩ pattern b
            let E3 := support n db ⟨0, 3, 0⟩ pattern b
            let RHS := ((pattern.atoms.zip [w0, w1, w2, w3]).map
              (fun (a, w) => support n db a pattern b ^ w)).prod
            by_cases hE0 : E0 = 0
            · have hr := ref_zero_of_edge_zero n db b 0 1 (by simp [pattern]) (by simp [pattern])
                (by simpa [E0] using hE0)
              change (reference pattern n (ind db) b).toNat ^ den ≤ RHS
              simp [hr, hden]
            by_cases hE1 : E1 = 0
            · have hr := ref_zero_of_edge_zero n db b 1 2 (by simp [pattern]) (by simp [pattern])
                (by simpa [E1] using hE1)
              change (reference pattern n (ind db) b).toNat ^ den ≤ RHS
              simp [hr, hden]
            by_cases hE2 : E2 = 0
            · have hr := ref_zero_of_edge_zero n db b 2 3 (by simp [pattern]) (by simp [pattern])
                (by simpa [E2] using hE2)
              change (reference pattern n (ind db) b).toNat ^ den ≤ RHS
              simp [hr, hden]
            by_cases hE3 : E3 = 0
            · have hr := ref_zero_of_edge_zero n db b 3 0 (by simp [pattern]) (by simp [pattern])
                (by simpa [E3] using hE3)
              change (reference pattern n (ind db) b).toNat ^ den ≤ RHS
              simp [hr, hden]
            have hE0p : 0 < E0 := by omega
            have hE1p : 0 < E1 := by omega
            have hE2p : 0 < E2 := by omega
            have hE3p : 0 < E3 := by omega
            let N := (reference pattern n (ind db) b).toNat
            have hNnon : 0 ≤ reference pattern n (ind db) b := ref_nonneg n db b
            have hN02 : N ≤ E0 * E2 := by
              have hz : ((reference pattern n (ind db) b).toNat : Int) ≤ (E0 * E2 : Nat) := by
                rw [Int.toNat_of_nonneg hNnon]
                simpa [E0, E2] using ref_le_supp02 n db b
              exact Int.ofNat_le.mp hz
            have hN13 : N ≤ E1 * E3 := by
              have hz : ((reference pattern n (ind db) b).toNat : Int) ≤ (E1 * E3 : Nat) := by
                rw [Int.toNat_of_nonneg hNnon]
                simpa [E1, E3] using ref_le_supp13 n db b
              exact Int.ofNat_le.mp hz
            let c := max (den - w1) (den - w3)
            have hc0w0 : c ≤ w0 := by dsimp only [c]; omega
            have hc0w2 : c ≤ w2 := by dsimp only [c]; omega
            have hcden : c ≤ den := by dsimp only [c]; omega
            have hdcw1 : den - c ≤ w1 := by omega
            have hdcw3 : den - c ≤ w3 := by omega
            have hp02 : N ^ c ≤ (E0 * E2) ^ c := Nat.pow_le_pow_left hN02 c
            have hp13 : N ^ (den - c) ≤ (E1 * E3) ^ (den - c) := Nat.pow_le_pow_left hN13 _
            have hpowE0 : E0 ^ c ≤ E0 ^ w0 := Nat.pow_le_pow_right hE0p hc0w0
            have hpowE2 : E2 ^ c ≤ E2 ^ w2 := Nat.pow_le_pow_right hE2p hc0w2
            have hpowE1 : E1 ^ (den - c) ≤ E1 ^ w1 := Nat.pow_le_pow_right hE1p hdcw1
            have hpowE3 : E3 ^ (den - c) ≤ E3 ^ w3 := Nat.pow_le_pow_right hE3p hdcw3
            change (reference pattern n (ind db) b).toNat ^ den ≤ RHS
            calc
              (reference pattern n (ind db) b).toNat ^ den
                  = N ^ den := by rfl
              _ = N ^ c * N ^ (den - c) := by
                    rw [← Nat.pow_add]
                    congr 1
                    omega
              _ ≤ (E0 * E2) ^ c * (E1 * E3) ^ (den - c) := Nat.mul_le_mul hp02 hp13
              _ = (E0 ^ c * E2 ^ c) * (E1 ^ (den - c) * E3 ^ (den - c)) := by
                    rw [Nat.mul_pow, Nat.mul_pow]
              _ ≤ (E0 ^ w0 * E2 ^ w2) * (E1 ^ w1 * E3 ^ w3) :=
                    Nat.mul_le_mul (Nat.mul_le_mul hpowE0 hpowE2) (Nat.mul_le_mul hpowE1 hpowE3)
              _ = RHS := by
                    dsimp only [RHS, E0, E1, E2, E3]
                    simp [pattern]
                    ac_rfl
          | cons _ _ => simp at hwlen4



/-! Collision correction (temporary exploration). -/


















theorem sound_CollisionCorrection :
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
