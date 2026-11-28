import TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `TriangleWave.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TriangleWave_DeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771.V1 (bezout_spec const_lane_delete contains_bounds contains_bounds_of_common contains_div_of_common contains_npos contains_of_bounds_mod countP_complement crt_period crt_root_mod div_eq_one_of_bounds dvd_lcm_of_both intersection_contains intersection_count intersection_count_step_zero intersection_eq_of_pos intersection_n_eq_filter_length intersection_progvals_eq intersection_step_pos lastVal_count list_sorted_eq_of_mem map_filter_eq_int map_filter_map_snd mem_progVals mod_step_count nat_dvd_int progVals_pairwise range_filter_mod_eq striped_sum_partition succ_div_step succ_mod_step sum_ite_const sum_map_zero sum_range_min_of_zero sum_update survivor_count)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.TriangleWave

/-! Brute-force sanity check on small configurations. -/
#eval do
  let mut bad : Array (Nat × Nat × Int × Int × Int × Nat × Nat) := #[]
  for n in List.range 13 do
    for p in List.range 6 do
      for b in [-2, 0, 3] do
        for s in [-3, -1, 0, 1, 2] do
          let c : Config := ⟨n, 0, p, b, s, 0, []⟩
          for mlo in List.range (n + 5) do
            for mstep in List.range 5 do
              for mn in List.range (n + 5) do
                let mask : Progression := ⟨mlo - 2, mstep, mn⟩
                let lhs := (((rows layout c).filter (fun r : Nat × Int => !contains mask r.1)).map Prod.snd).sum
                let rhs := ((layout.lanes c).map (fun a => partialSum a a.n - deletedSum a mask)).sum
                if lhs != rhs then bad := bad.push (n, p, b, s, mlo - 2, mstep, mn)
  pure bad.toList















open TinylambOpt.ResearchGoals.Atlas.EncodedPages














/-! Count of intersection values when the mask progression is constant. -/









private theorem residue_sum_eq_lane (c : Config) (mask : Progression) (p : Nat) (hp : 0 < p)
    (r : Nat) (hrp : r < p) (hrn : r < c.n) :
    (((List.range c.n).filter (fun i : Nat => i % p == r)).map
        (fun i : Nat => if !contains mask (i : Int) then
          c.base + c.step * Int.ofNat (min (i % p) (p - i % p)) else 0)).sum =
      partialSum (lane c.n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0)
        (lane c.n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0).n -
        deletedSum (lane c.n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0) mask := by
  let aN := (c.n - r + p - 1) / p
  rw [range_filter_mod_eq c.n p r hp hrp]
  simp only [List.map_map]
  have hmap : (List.range aN).map
        ((fun i : Nat => if !contains mask (i : Int) then
          c.base + c.step * Int.ofNat (min (i % p) (p - i % p)) else 0) ∘
          (fun q : Nat => r + q * p)) =
      (List.range aN).map (fun q : Nat =>
        if !contains mask ((r + q * p : Nat) : Int) then
          c.base + c.step * Int.ofNat (min r (p - r)) else 0) := by
    apply List.map_congr_left
    intro q hq
    dsimp [Function.comp_apply]
    have hmq : (r + q * p) % p = r := by
      rw [Nat.add_mul_mod_self_right]
      exact Nat.mod_eq_of_lt hrp
    simp [hmq]
  rw [hmap]
  rw [sum_ite_const]
  rw [survivor_count r p aN hp mask]
  have hconst := const_lane_delete c.n r p hp (c.base + c.step * Int.ofNat (min r (p - r))) mask
  simpa [aN, lane, positions] using hconst.symm

theorem sound_TriangleWave_DeleteProgression : TriangleWave.DeleteProgression.Goal := by
  intro c mask
  let p := 2 * width c
  let n := c.n
  let P : Nat → Bool := fun i => !contains mask (i : Int)
  let F : Nat → Int := fun i => c.base + c.step * Int.ofNat (min (i % p) (p - i % p))
  let S : Nat → Int := fun r =>
    (((List.range n).filter (fun i => i % p == r)).map
      (fun i => if P i then F i else 0)).sum
  let T : Nat → Int := fun r =>
    partialSum (lane n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0)
      (lane n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0).n -
      deletedSum (lane n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0) mask
  have hp : 0 < p := by simp [p, width]
  have hrows : rows layout c =
      (List.range n).map (fun i : Nat => (i, c.base + c.step * Int.ofNat (min (i % p) (p - i % p)))) := by
    dsimp [n, p]
    unfold rows
    simp [TriangleWave.layout]
  have hL0 : (((rows layout c).filter (fun r : Nat × Int => !contains mask r.1)).map Prod.snd).sum =
      (((List.range n).filter P).map F).sum := by
    rw [hrows]
    dsimp [P, F]
    exact congrArg List.sum (map_filter_map_snd (fun i : Nat => c.base + c.step * Int.ofNat (min (i % p) (p - i % p)))
      (fun i : Nat => !contains mask (i : Int)) (List.range n))
  rw [hL0]
  have htoite : (((List.range n).filter P).map F).sum =
      ((List.range n).map (fun i => if P i then F i else 0)).sum := by
    induction (List.range n) with
    | nil => simp
    | cons i is ih => by_cases h : P i = true <;> simp [h, ih]
  rw [htoite]
  have hpart := striped_sum_partition p hp (fun i => if P i then F i else 0) (List.range n)
  change ((List.range n).map (fun i => if P i then F i else 0)).sum =
      ((layout.lanes c).map (fun a => partialSum a a.n - deletedSum a mask)).sum
  rw [hpart]
  change ((List.range p).map S).sum =
      ((layout.lanes c).map (fun a => partialSum a a.n - deletedSum a mask)).sum
  have hST : ∀ r, r < p → S r = T r := by
    intro r hrw
    by_cases hrn : r < n
    · dsimp [S, T, P, F]
      simpa [p, n] using (residue_sum_eq_lane c mask p hp r (by simpa [p] using hrw)
        (by simpa [n] using hrn))
    · have hnr : n ≤ r := by omega
      have haN0 : (n - r + p - 1) / p = 0 := by
        apply Nat.div_eq_of_lt
        omega
      have hSzero : S r = 0 := by
        dsimp [S]
        rw [range_filter_mod_eq n p r hp hrw, haN0]
        simp
      have hTzero : T r = 0 := by
        dsimp [T]
        simp [partialSum, deletedSum, firstAt, slopeAt, positions, intersection, lane, haN0]
      rw [hSzero, hTzero]
  have hsumST : ((List.range p).map S).sum = ((List.range p).map T).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    exact hST r (List.mem_range.mp hr)
  rw [hsumST]
  have hTtrim : ((List.range p).map T).sum = ((List.range (min p n)).map T).sum := by
    apply sum_range_min_of_zero
    intro r hnr hrw
    have haN0 : (n - r + p - 1) / p = 0 := by
      apply Nat.div_eq_of_lt
      omega
    dsimp [T]
    simp [partialSum, deletedSum, firstAt, slopeAt, positions, intersection, lane, haN0]
  rw [hTtrim]
  have hlanes : layout.lanes c =
      (List.range (min p n)).map (fun r => lane n r p (c.base + c.step * Int.ofNat (min r (p - r))) 0) := by
    dsimp [p, n]
    simp [TriangleWave.layout, striped, p]
  rw [hlanes, List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_TriangleWave_DeleteProgression
