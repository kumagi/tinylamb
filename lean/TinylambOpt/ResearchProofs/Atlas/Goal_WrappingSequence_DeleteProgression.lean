import TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `WrappingSequence.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false
set_option linter.unnecessarySimpa false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_WrappingSequence_DeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ccae4fc771.V1 (bezout_spec const_lane_delete contains_bounds contains_bounds_of_common contains_div_of_common contains_npos contains_of_bounds_mod countP_complement crt_period crt_root_mod div_eq_one_of_bounds dvd_lcm_of_both intersection_contains intersection_count intersection_count_step_zero intersection_eq_of_pos intersection_n_eq_filter_length intersection_progvals_eq intersection_step_pos lastVal_count list_sorted_eq_of_mem map_filter_eq_int map_filter_map_snd mem_progVals mod_step_count nat_dvd_int progVals_pairwise range_filter_mod_eq striped_sum_partition succ_div_step succ_mod_step sum_ite_const sum_map_zero sum_range_min_of_zero sum_update survivor_count)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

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









private theorem residue_sum_eq_lane (c : Config) (mask : Progression) (r : Nat)
    (hrw : r < width c) (hrn : r < c.n) :
    (((List.range c.n).filter (fun i => i % width c == r)).map
        (fun i : Nat => if !contains mask (i : Int) then
          c.base + c.step * Int.ofNat (i % width c) else 0)).sum =
      partialSum (lane c.n r (width c) (c.base + c.step * (r : Int)) 0)
        (lane c.n r (width c) (c.base + c.step * (r : Int)) 0).n -
        deletedSum (lane c.n r (width c) (c.base + c.step * (r : Int)) 0) mask := by
  let w := width c
  let aN := (c.n - r + w - 1) / w
  have hw : 0 < w := by simp [w, width]
  rw [range_filter_mod_eq c.n w r hw hrw]
  rw [List.map_map]
  have hmap : (List.range aN).map
        ((fun i : Nat => if !contains mask (i : Int) then
          c.base + c.step * Int.ofNat (i % width c) else 0) ∘
          (fun q : Nat => r + q * w)) =
      (List.range aN).map (fun q : Nat =>
        if !contains mask ((r + q * w : Nat) : Int) then
          c.base + c.step * (r : Int) else 0) := by
    apply List.map_congr_left
    intro q hq
    simp only [Function.comp_apply]
    have hmq : (r + q * w) % width c = r := by
      rw [Nat.add_mul_mod_self_right]
      exact Nat.mod_eq_of_lt hrw
    simp [hmq]
  rw [hmap]
  rw [sum_ite_const]
  rw [survivor_count r w aN hw mask]
  have hconst := const_lane_delete c.n r w hw (c.base + c.step * (r : Int)) mask
  simpa [w, aN, lane, positions] using hconst.symm

theorem sound_WrappingSequence_DeleteProgression : WrappingSequence.DeleteProgression.Goal := by
  intro c mask
  let w := width c
  let n := c.n
  let P : Nat → Bool := fun i => !contains mask (i : Int)
  let F : Nat → Int := fun i => c.base + c.step * Int.ofNat (i % w)
  let S : Nat → Int := fun r =>
    (((List.range n).filter (fun i => i % w == r)).map
      (fun i => if P i then F i else 0)).sum
  let T : Nat → Int := fun r =>
    partialSum (lane n r w (c.base + c.step * (r : Int)) 0)
      (lane n r w (c.base + c.step * (r : Int)) 0).n -
      deletedSum (lane n r w (c.base + c.step * (r : Int)) 0) mask
  have hw : 0 < w := by simp [w, width]
  have hrows : rows layout c =
      (List.range n).map (fun i : Nat => (i, c.base + c.step * Int.ofNat (i % w))) := by
    dsimp [n, w]
    unfold rows
    simp [WrappingSequence.layout]
  have hL0 : (((rows layout c).filter (fun r : Nat × Int => !contains mask r.1)).map Prod.snd).sum =
      (((List.range n).filter P).map F).sum := by
    rw [hrows]
    dsimp [P, F]
    exact congrArg List.sum (map_filter_map_snd (fun i : Nat => c.base + c.step * Int.ofNat (i % w))
      (fun i : Nat => !contains mask (i : Int)) (List.range n))
  rw [hL0]
  have htoite : (((List.range n).filter P).map F).sum =
      ((List.range n).map (fun i => if P i then F i else 0)).sum := by
    induction (List.range n) with
    | nil => simp
    | cons i is ih => by_cases h : P i = true <;> simp [h, ih]
  rw [htoite]
  have hpart := striped_sum_partition w hw (fun i => if P i then F i else 0) (List.range n)
  change ((List.range n).map (fun i => if P i then F i else 0)).sum =
      ((layout.lanes c).map (fun a => partialSum a a.n - deletedSum a mask)).sum
  rw [hpart]
  change ((List.range w).map S).sum =
      ((layout.lanes c).map (fun a => partialSum a a.n - deletedSum a mask)).sum
  have hST : ∀ r, r < w → S r = T r := by
    intro r hrw
    by_cases hrn : r < n
    · dsimp [S, T, P, F]
      simpa [w, n] using (residue_sum_eq_lane c mask r (by simpa [w] using hrw)
        (by simpa [n] using hrn))
    · have hnr : n ≤ r := by omega
      have haN0 : (n - r + w - 1) / w = 0 := by
        apply Nat.div_eq_of_lt
        omega
      have hSzero : S r = 0 := by
        dsimp [S]
        rw [range_filter_mod_eq n w r hw hrw, haN0]
        simp
      have hTzero : T r = 0 := by
        dsimp [T]
        have ha : lane n r w (c.base + c.step * (r : Int)) 0 =
            ⟨r, w, 0, c.base + c.step * (r : Int), 0⟩ := by
          simp [lane, haN0]
        rw [ha]
        simp [partialSum, deletedSum, firstAt, slopeAt, positions, intersection]
      rw [hSzero, hTzero]
  have hsumST : ((List.range w).map S).sum = ((List.range w).map T).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    exact hST r (List.mem_range.mp hr)
  rw [hsumST]
  have hTtrim : ((List.range w).map T).sum = ((List.range (min w n)).map T).sum := by
    apply sum_range_min_of_zero
    intro r hnr hrw
    have haN0 : (n - r + w - 1) / w = 0 := by
      apply Nat.div_eq_of_lt
      omega
    dsimp [T]
    have ha : lane n r w (c.base + c.step * (r : Int)) 0 =
        ⟨r, w, 0, c.base + c.step * (r : Int), 0⟩ := by
      simp [lane, haN0]
    rw [ha]
    simp [partialSum, deletedSum, firstAt, slopeAt, positions, intersection]
  rw [hTtrim]
  have hlanes : layout.lanes c =
      (List.range (min w n)).map (fun r => lane n r w (c.base + c.step * (r : Int)) 0) := by
    dsimp [w, n]
    simp [WrappingSequence.layout, striped]
  rw [hlanes, List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_WrappingSequence_DeleteProgression
