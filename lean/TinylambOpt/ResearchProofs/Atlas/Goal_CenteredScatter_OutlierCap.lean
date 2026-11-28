import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `CenteredScatter.OutlierCap` — `∀ x, 4*measure x ≤ size x^2 * spread x^2`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_OutlierCap
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (flatMap_map le_max_of_mem measure_cons min_le_of_mem pairs_cons sum_map_sq_sub zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force truth check: every series of length <= 4 with entries in
    [-3, 3] satisfies 4 * sum of squared pair differences <= n^2 * spread^2. -/
#eval
  let rec gen : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => (gen n).flatMap (fun xs => [-3, -2, -1, 0, 1, 2, 3].map (fun v => xs ++ [v]))
  (gen 4).all (fun xs => 4 * CenteredScatter.measure xs ≤ size xs ^ 2 * spread xs ^ 2)






private theorem moment (x : Series) :
    CenteredScatter.measure x =
      (x.length : Int) * (x.map (fun v => v^2)).sum - x.sum^2 := by
  induction x with
  | nil => simp [CenteredScatter.measure, pairs]
  | cons a xs ih =>
      rw [measure_cons, sum_map_sq_sub, ih]
      simp only [List.length_cons, List.sum_cons, List.map_cons]
      have hcast : (((xs.length + 1 : Nat) : Int)) = (xs.length : Int) + 1 := by simp
      rw [hcast]
      grind



/-! For a value between `lo` and `hi`, its centered double is at most
    the full range in absolute value. -/
private theorem centered_sq_le (lo a hi : Int) (hlo : lo ≤ a) (hhi : a ≤ hi) :
    (2 * a - (lo + hi))^2 ≤ (hi - lo)^2 := by
  have h1 : 0 ≤ a - lo := by omega
  have h2 : 0 ≤ hi - a := by omega
  have h12 : 0 ≤ (a - lo) * (hi - a) := Int.mul_nonneg h1 h2
  have h4 : 0 ≤ 4 * ((a - lo) * (hi - a)) := Int.mul_nonneg (by omega) h12
  have hid : (hi - lo)^2 - (2 * a - (lo + hi))^2 = 4 * ((a - lo) * (hi - a)) := by
    grind
  omega

private theorem sum_centered_le (lo hi : Int) (x : Series)
    (hx : ∀ a ∈ x, lo ≤ a ∧ a ≤ hi) :
    (x.map (fun a => (2 * a - (lo + hi))^2)).sum ≤ (x.length : Int) * (hi - lo)^2 := by
  induction x with
  | nil => simp
  | cons a xs ih =>
      have hmem := hx a (by simp)
      have hxs : ∀ b ∈ xs, lo ≤ b ∧ b ≤ hi := by
        intro b hb
        exact hx b (by simp [hb])
      have ha := centered_sq_le lo a hi hmem.1 hmem.2
      have hih := ih hxs
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      have hcast : (((xs.length + 1 : Nat) : Int)) = (xs.length : Int) + 1 := by simp
      rw [hcast]
      have hstep : ((xs.length : Int) + 1) * (hi - lo)^2 =
          (xs.length : Int) * (hi - lo)^2 + (hi - lo)^2 := by grind
      rw [hstep]
      omega

private theorem sum_centered (lo hi : Int) (x : Series) :
    (x.map (fun a => (2 * a - (lo + hi))^2)).sum =
      4 * (x.map (fun a => a^2)).sum - 4 * (lo + hi) * x.sum +
        (x.length : Int) * (lo + hi)^2 := by
  induction x with
  | nil => simp
  | cons a xs ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      have hcast : (((xs.length + 1 : Nat) : Int)) = (xs.length : Int) + 1 := by simp
      rw [hcast, ih]
      grind

private theorem bound_of_bounds (lo hi : Int) (x : Series)
    (hx : ∀ a ∈ x, lo ≤ a ∧ a ≤ hi) :
    4 * CenteredScatter.measure x ≤ (x.length : Int)^2 * (hi - lo)^2 := by
  rw [moment]
  have hsum := sum_centered_le lo hi x hx
  rw [sum_centered lo hi x] at hsum
  have hA : 0 ≤ (x.length : Int) * (hi - lo)^2 -
      (4 * (x.map (fun a => a^2)).sum - 4 * (lo + hi) * x.sum +
        (x.length : Int) * (lo + hi)^2) := by
    omega
  have hn : 0 ≤ (x.length : Int) := by omega
  have hB : 0 ≤ (2 * x.sum - (x.length : Int) * (lo + hi))^2 := Int.sq_nonneg _
  have hnon : 0 ≤ (x.length : Int) * ((x.length : Int) * (hi - lo)^2 -
      (4 * (x.map (fun a => a^2)).sum - 4 * (lo + hi) * x.sum +
        (x.length : Int) * (lo + hi)^2)) +
      (2 * x.sum - (x.length : Int) * (lo + hi))^2 :=
    Int.add_nonneg (Int.mul_nonneg hn hA) hB
  have hid : (x.length : Int) * ((x.length : Int) * (hi - lo)^2 -
      (4 * (x.map (fun a => a^2)).sum - 4 * (lo + hi) * x.sum +
        (x.length : Int) * (lo + hi)^2)) +
      (2 * x.sum - (x.length : Int) * (lo + hi))^2 =
      (x.length : Int)^2 * (hi - lo)^2 -
        4 * ((x.length : Int) * (x.map (fun a => a^2)).sum - x.sum^2) := by
    grind
  omega

theorem sound_CenteredScatter_OutlierCap : CenteredScatter.OutlierCap.Goal := by
  intro x
  cases x with
  | nil => simp [CenteredScatter.measure, pairs, spread, size]
  | cons a xs =>
      let y : Series := a :: xs
      have hy : ∀ b ∈ y, y.min?.getD 0 ≤ b ∧ b ≤ y.max?.getD 0 := by
        intro b hb
        exact ⟨min_le_of_mem hb, le_max_of_mem hb⟩
      have h := bound_of_bounds (y.min?.getD 0) (y.max?.getD 0) y hy
      simpa [y, size, spread] using h

end TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_OutlierCap
