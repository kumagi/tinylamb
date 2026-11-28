import TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `TwoHopAntiWitness.IndependentWitness` — `∀ n db b, (∀ r i j, 0 ≤ db r i j) → (0 <
  reference pattern n db b ↔ ∃ z < n, 0 < bridge n db 0 1 (b 0) z ∧ 0 < bridge n db 2
  1 (b 0) z ∧ 0 < total n (db 0 z))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TwoHopAntiWitness_IndependentWitness
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe.V1 (int_mul_pos_of_nonneg rsum rsum_comm rsum_congr rsum_const_mul rsum_mul_const rsum_nonneg rsum_pos_iff rsum_prod3 rsum_succ rsum_swap34 sum_add sum_map_congr sum_mul_left sum_mul_right sum_swap sum_zero)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.TwoHopAntiWitness
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total)

/-! Finite sums over `List.range n`, used by `reference`, `total` and `bridge`.
All entries are nonnegative under the goal's hypothesis, so positivity of a
sum is equivalent to a positive summand. -/


















/-! The five-atom join factors as a product of two two-hop bridge masses and
an outgoing degree, with the shared endpoint `z` as the only summation key. -/

private theorem twohop_reference_factor (n : Nat) (db : DB) (b : Bind) :
    reference pattern n db b =
      rsum n (fun z => bridge n db 0 1 (b 0) z * bridge n db 2 1 (b 0) z *
        total n (db 0 z)) := by
  simp [reference, integrate, pattern, value, put, bridge, total]
  change rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x2 =>
    db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) =
    rsum n (fun z => (rsum n (fun k => db 0 (b 0) k * db 1 k z)) *
      (rsum n (fun k => db 2 (b 0) k * db 1 k z)) * rsum n (db 0 z))
  calc
    rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 => rsum n (fun x2 =>
        db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4)))))))
        = rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x2 => rsum n (fun x4 =>
            db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) :=
          rsum_swap34 n _
    _ = rsum n (fun x1 => rsum n (fun x2 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) := by
          apply rsum_congr; intro x1 hx1
          exact rsum_comm n n (fun x3 x2 => rsum n (fun x4 =>
            db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4)))))
    _ = rsum n (fun x2 => rsum n (fun x1 => rsum n (fun x3 => rsum n (fun x4 =>
          db 0 (b 0) x1 * (db 1 x1 x2 * (db 2 (b 0) x3 * (db 1 x3 x2 * db 0 x2 x4))))))) :=
          rsum_comm n n _
    _ = rsum n (fun z => (rsum n (fun x1 => db 0 (b 0) x1 * db 1 x1 z)) *
          (rsum n (fun x3 => db 2 (b 0) x3 * db 1 x3 z)) * rsum n (db 0 z)) := by
          apply rsum_congr
          intro z hz
          simpa only [Int.mul_assoc] using rsum_prod3 n n n
            (fun x1 => db 0 (b 0) x1 * db 1 x1 z)
            (fun x3 => db 2 (b 0) x3 * db 1 x3 z) (db 0 z)

theorem sound_TwoHopAntiWitness_IndependentWitness : IndependentWitness.Goal := by
  intro n db b hnonneg
  rw [twohop_reference_factor]
  change 0 < rsum n (fun z =>
    (rsum n (fun k => db 0 (b 0) k * db 1 k z)) *
      (rsum n (fun k => db 2 (b 0) k * db 1 k z)) * rsum n (db 0 z)) ↔
    ∃ z, z < n ∧ 0 < rsum n (fun k => db 0 (b 0) k * db 1 k z) ∧
      0 < rsum n (fun k => db 2 (b 0) k * db 1 k z) ∧ 0 < rsum n (db 0 z)
  rw [rsum_pos_iff]
  · constructor
    · rintro ⟨z, hz, hp⟩
      have hpos := int_mul_pos_of_nonneg
        (a := rsum n (fun i => db 0 (b 0) i * db 1 i z) *
          rsum n (fun i => db 2 (b 0) i * db 1 i z))
        (b := total n (db 0 z))
        (Int.mul_nonneg (rsum_nonneg n _ (fun i hi =>
          Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
          (rsum_nonneg n _ (fun i hi =>
            Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z))))
        (rsum_nonneg n (db 0 z) (fun i hi => hnonneg 0 z i))
      have h1 := hpos.mp hp
      have hb := int_mul_pos_of_nonneg
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z)))
      have hbridges := hb.mp (And.left h1)
      exact ⟨z, hz, And.left hbridges, And.right hbridges, And.right h1⟩
    · rintro ⟨z, hz, h1, h2, h3⟩
      have hb := int_mul_pos_of_nonneg
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
        (rsum_nonneg n _ (fun i hi => Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z)))
      have hpos := int_mul_pos_of_nonneg
        (a := rsum n (fun i => db 0 (b 0) i * db 1 i z) *
          rsum n (fun i => db 2 (b 0) i * db 1 i z))
        (b := total n (db 0 z))
        (Int.mul_nonneg (rsum_nonneg n _ (fun i hi =>
          Int.mul_nonneg (hnonneg 0 (b 0) i) (hnonneg 1 i z)))
          (rsum_nonneg n _ (fun i hi =>
            Int.mul_nonneg (hnonneg 2 (b 0) i) (hnonneg 1 i z))))
        (rsum_nonneg n (db 0 z) (fun i hi => hnonneg 0 z i))
      exact ⟨z, hz, hpos.mpr ⟨hb.mpr ⟨h1, h2⟩, h3⟩⟩
  · intro i hi
    exact Int.mul_nonneg
      (Int.mul_nonneg (rsum_nonneg n _ (fun j hj =>
        Int.mul_nonneg (hnonneg 0 (b 0) j) (hnonneg 1 j i)))
        (rsum_nonneg n _ (fun j hj =>
          Int.mul_nonneg (hnonneg 2 (b 0) j) (hnonneg 1 j i))))
      (rsum_nonneg n (db 0 i) (fun j hj => hnonneg 0 i j))

end TinylambOpt.ResearchProofs.Atlas.Goal_TwoHopAntiWitness_IndependentWitness
