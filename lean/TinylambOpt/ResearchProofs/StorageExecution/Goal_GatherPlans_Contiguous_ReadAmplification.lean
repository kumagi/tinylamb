import TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `Contiguous.ReadAmplification` — `∀ (seekFee : Nat), readAmplification (price
  seekFee)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Contiguous_ReadAmplification
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8881bf04a7.V1 (choose_mem choose_min covers_nonempty)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Contiguous

-- brute force truth probe on small inputs
def probe : Bool :=
  (List.range 5).all (fun fee =>
  (List.range 6).all (fun a =>
  (List.range 6).all (fun b =>
    a < b →
  ([[0], [1], [0,1], [0,4,4,20], [3,1,7,2,9], [0,0,0], [5,2,5,2,5], [9,1,3,7,2,8,4], [0,2], [0,1,2], [0,1,2,3], [2,0,2,0]] : List (List Nat)).all (fun xs =>
    used (choose (fun l r => b*span l r + price fee l r) xs) ≤
      used (choose (fun l r => a*span l r + price fee l r) xs)))))

-- `covers` is never empty: every point set admits at least one covering plan.

-- For the contiguous byte model an extent costs a fixed seek fee plus a
-- per-byte coefficient times its span, so the total cost is linear in `used`.
private theorem cost_linear (fee c : Nat) (ps : List Extent) :
    cost (fun l r => c * span l r + price fee l r) ps =
      ps.length * fee + (c + 1) * used ps := by
  induction ps with
  | nil => simp [cost, used]
  | cons p ps ih =>
      rcases p with ⟨a, b⟩
      have hstep : c * span a b + price fee a b = fee + (c + 1) * span a b := by
        rw [price, ← Nat.succ_eq_add_one c, Nat.succ_mul]
        omega
      calc
        cost (fun l r => c * span l r + price fee l r) ((a, b) :: ps)
            = (fee + (c + 1) * span a b) +
                cost (fun l r => c * span l r + price fee l r) ps := by
                simp [cost, hstep]
        _ = (fee + (c + 1) * span a b) +
              (ps.length * fee + (c + 1) * used ps) := by rw [ih]
        _ = ((a, b) :: ps).length * fee + (c + 1) * used ((a, b) :: ps) := by
              simp [used, Nat.add_mul, Nat.mul_add]
              omega

-- `choose` returns a member of `covers (points xs)`.

-- The plan selected by `choose` has minimum cost among all covering plans.

-- A higher per-byte coefficient cannot increase the total number of bytes
-- read by the optimizer's plan: both plans minimize their own cost, and
-- adding the two optimality inequalities isolates the coefficient difference.
theorem sound_ReadAmplification : ReadAmplification.Goal := by
  intro fee xs a b hab
  let fa : Price := fun l r => a * span l r + price fee l r
  let fb : Price := fun l r => b * span l r + price fee l r
  let Pa := choose fa xs
  let Pb := choose fb xs
  have hPa : Pa ∈ covers (points xs) := by simpa [Pa, fa] using choose_mem fa xs
  have hPb : Pb ∈ covers (points xs) := by simpa [Pb, fb] using choose_mem fb xs
  have h1 : cost fa Pa ≤ cost fa Pb := by
    dsimp [Pa, Pb]
    exact choose_min fa xs Pb hPb
  have h2 : cost fb Pb ≤ cost fb Pa := by
    dsimp [Pa, Pb]
    exact choose_min fb xs Pa hPa
  simp only [fa, fb] at h1 h2
  rw [cost_linear fee a Pa, cost_linear fee a Pb] at h1
  rw [cost_linear fee b Pb, cost_linear fee b Pa] at h2
  have h3 : (a + 1) * used Pa + (b + 1) * used Pb ≤
      (a + 1) * used Pb + (b + 1) * used Pa := by
    omega
  have hb : b + 1 = (a + 1) + (b - a) := by omega
  rw [hb] at h3
  simp only [Nat.add_mul] at h3
  have h4 : (b - a) * used Pb ≤ (b - a) * used Pa := by
    omega
  have hd : 0 < b - a := Nat.sub_pos_of_lt hab
  exact Nat.le_of_mul_le_mul_left h4 hd

#eval probe

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Contiguous_ReadAmplification
