import TinylambOpt.ResearchProofs.SharedPairs.Pair_56f2bac0ec
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SparsePlanes.ByteFrontier` — Use the actual codec and raw fallback in the size/seek
  optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ByteFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Sig_7a28641168.V1 (forIn_yield_eq_foldl intervalEdge intervalEdge_shift mergeSort_head_min objective objective_cons parts_decompose parts_flatten parts_ne_nil parts_prepend plan_mem_parts plan_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_56f2bac0ec.V1 (charge_append dpStep exists_eq_min_getD foldl_range_suffixAt min?_eq_some_getD_of_mem_nat min?_getD_le_mem_nat seg suffixAt suffixAt_get suffixAt_size)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SparsePlanes

/-! The plan is a minimum of the very objective priced by the dynamic program,
so the byte frontier identity holds for every writer (in particular the
bit-plane writer). -/











/-! Dynamic-programming facade: `seg n off edge` is the optimal suffix cost. -/


private theorem seg_succ (m off : Nat) (edge : Nat → Nat → Nat) :
    seg (m + 1) off edge =
      ((List.range (m + 1)).map (fun d =>
        edge off (off + d + 1) + seg (m - d) (off + d + 1) edge)).min?.getD 0 := by
  simp [seg]







private theorem boundaryCost_eq_seg (n : Nat) (edge : Nat → Nat → Nat) :
    boundaryCost n edge = seg n 0 edge := by
  unfold boundaryCost
  change (Id.run (forIn (List.range n) #[0] fun done suffix =>
    pure (ForInStep.yield (dpStep edge n suffix done)))).back?.getD 0 = seg n 0 edge
  rw [forIn_yield_eq_foldl, foldl_range_suffixAt]
  rw [Array.back?_eq_getElem?, suffixAt_size, Nat.add_sub_cancel]
  rw [suffixAt_get edge n n (Nat.le_refl n) n (Nat.le_refl n)]
  simp





private theorem seg_shift (edge : Nat → Nat → Nat) (n off : Nat) :
    seg n off edge = seg n 0 (fun a b => edge (off + a) (off + b)) := by
  revert edge off
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro edge off
      cases n with
      | zero => simp [seg]
      | succ m =>
          simp only [seg]
          apply congrArg (fun l : List Nat => l.min?.getD 0)
          apply List.map_congr_left
          intro d hd
          have hd' : d ≤ m := by
            have hmem := hd
            simp [List.mem_range] at hmem
            omega
          rw [ih (m - d) (by omega) edge (off + d + 1)]
          simp only [Nat.zero_add]
          rw [ih (m - d) (by omega) (fun a b => edge (off + a) (off + b)) (d + 1)]
          rw [show off + d + 1 = off + (d + 1) by omega]
          congr 1
          apply congrArg (fun e => seg (m - d) 0 e)
          funext a b
          simp only [Nat.add_assoc]


private theorem seg_interval_drop (f : Writer) (fee price : Nat) (xs : List Nat)
    (n k : Nat) :
    seg n k (intervalEdge f fee price xs) =
      seg n 0 (intervalEdge f fee price (xs.drop k)) := by
  rw [seg_shift, intervalEdge_shift]

/-! The dynamic program equals the minimum of the plan objective over `parts`. -/

private theorem seg_lower (f : Writer) (fee price : Nat) :
    ∀ n, ∀ xs : List Nat, xs.length = n →
      ∀ ps ∈ parts xs,
        seg n 0 (intervalEdge f fee price xs) ≤ objective f fee price ps := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen ps hps
      cases n with
      | zero =>
          have hnil : xs = [] := by
            apply List.length_eq_zero_iff.mp
            simpa using hlen
          subst xs
          simp [parts] at hps
          subst ps
          simp [seg, objective]
      | succ m =>
          cases xs with
          | nil => simp at hlen
          | cons x xs' =>
              have hlen' : xs'.length + 1 = m + 1 := by simpa using hlen
              obtain ⟨k, hkpos, hklen, tail, hrfl, htail⟩ :=
                parts_decompose (x :: xs') (by simp) ps hps
              subst ps
              let ys : List Nat := (x :: xs').drop k
              have hyslen : ys.length = m + 1 - k := by
                dsimp [ys]
                rw [List.length_drop, hlen]
              have hlt : m + 1 - k < m + 1 := by omega
              have ihys : seg ys.length 0 (intervalEdge f fee price ys) ≤
                  objective f fee price tail := by
                simpa [hyslen] using ih (m + 1 - k) hlt ys hyslen tail htail
              let edge := intervalEdge f fee price (x :: xs')
              have hkmem : k - 1 ∈ List.range (m + 1) := by
                simp [List.mem_range]
                omega
              have hoptmem : edge 0 (0 + (k - 1) + 1) +
                    seg (m - (k - 1)) (0 + (k - 1) + 1) edge ∈
                  (List.range (m + 1)).map (fun d =>
                    edge 0 (0 + d + 1) + seg (m - d) (0 + d + 1) edge) := by
                exact List.mem_map.mpr ⟨k - 1, hkmem, rfl⟩
              have hsegle : seg (m + 1) 0 edge ≤
                  edge 0 (0 + (k - 1) + 1) + seg (m - (k - 1)) (0 + (k - 1) + 1) edge := by
                rw [seg_succ]
                exact min?_getD_le_mem_nat _ _ hoptmem
              have heqk : (k - 1) + 1 = k := by omega
              have hrest : m - (k - 1) = m + 1 - k := by omega
              have hsegdrop : seg (m + 1 - k) k edge =
                  seg (m + 1 - k) 0 (intervalEdge f fee price ys) := by
                dsimp [edge, ys]
                exact seg_interval_drop f fee price (x :: xs') (m + 1 - k) k
              have hsegle' : seg (m + 1) 0 edge ≤
                  edge 0 k + seg (m + 1 - k) 0 (intervalEdge f fee price ys) := by
                simpa [heqk, hrest, hsegdrop] using hsegle
              have hedge0 : edge 0 k =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 := by
                simp [edge, intervalEdge]
              have hobj : objective f fee price ((x :: xs').take k :: tail) =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 +
                    objective f fee price tail :=
                objective_cons f fee price (x :: xs') k tail hklen
              have ihys' : seg (m + 1 - k) 0 (intervalEdge f fee price ys) ≤
                  objective f fee price tail := by
                simpa [hyslen] using ihys
              change seg (m + 1) 0 edge ≤ objective f fee price ((x :: xs').take k :: tail)
              rw [hobj]
              rw [hedge0] at hsegle'
              omega

private theorem seg_achieved (f : Writer) (fee price : Nat) :
    ∀ n, ∀ xs : List Nat, xs.length = n →
      ∃ ps ∈ parts xs, objective f fee price ps = seg n 0 (intervalEdge f fee price xs) := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen
      cases n with
      | zero =>
          have hnil : xs = [] := by
            apply List.length_eq_zero_iff.mp
            simpa using hlen
          subst xs
          refine ⟨[], by simp [parts], ?_⟩
          simp [seg, objective, charge, seekWork]
      | succ m =>
          cases xs with
          | nil => simp at hlen
          | cons x xs' =>
              have hlen' : xs'.length + 1 = m + 1 := by simpa using hlen
              let edge := intervalEdge f fee price (x :: xs')
              let opts := (List.range (m + 1)).map (fun d =>
                edge 0 (0 + d + 1) + seg (m - d) (0 + d + 1) edge)
              have hopts_ne : opts ≠ [] := by simp [opts]
              obtain ⟨v, hv_mem, hv_eq⟩ := exists_eq_min_getD opts hopts_ne
              rcases List.mem_map.mp hv_mem with ⟨d, hdmem, hv_val⟩
              have hdlt : d < m + 1 := by simpa [List.mem_range] using hdmem
              let k := d + 1
              have hkpos : 0 < k := by dsimp [k]; omega
              have hklen : k ≤ (x :: xs').length := by dsimp [k]; omega
              let ys : List Nat := (x :: xs').drop k
              have hyslen : ys.length = m + 1 - k := by
                dsimp [ys]
                rw [List.length_drop, hlen]
              obtain ⟨tail, htail, htail_eq⟩ := ih (m + 1 - k) (by omega) ys hyslen
              have hps_mem : (x :: xs').take k :: tail ∈ parts (x :: xs') :=
                parts_prepend (x :: xs') k tail hkpos hklen htail
              refine ⟨(x :: xs').take k :: tail, hps_mem, ?_⟩
              have hobj : objective f fee price ((x :: xs').take k :: tail) =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 +
                    objective f fee price tail :=
                objective_cons f fee price (x :: xs') k tail hklen
              have hedge0 : edge 0 k =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 := by
                simp [edge, intervalEdge]
              have hsegdrop : seg (m + 1 - k) k edge =
                  seg ys.length 0 (intervalEdge f fee price ys) := by
                rw [hyslen]
                dsimp [edge, ys]
                exact seg_interval_drop f fee price (x :: xs') (m + 1 - k) k
              rw [seg_succ]
              change objective f fee price ((x :: xs').take k :: tail) = opts.min?.getD 0
              rw [← hv_eq, ← hv_val]
              have h1k : 0 + d + 1 = k := by dsimp [k]; omega
              have h2k : m - d = m + 1 - k := by dsimp [k]; omega
              have htail_eq' : objective f fee price tail =
                  seg ys.length 0 (intervalEdge f fee price ys) := by
                simpa [hyslen] using htail_eq
              rw [hobj, h1k, h2k, hedge0, hsegdrop, htail_eq']

theorem sound_ByteFrontier : SparsePlanes.ByteFrontier.Goal := by
  intro xs fee price ps _hadm hps
  let f : Writer := SparsePlanes.write
  let pick := plan f fee price xs
  change quotedOptimum f fee price xs = objective f fee price pick ∧
    quotedOptimum f fee price xs ≤ objective f fee price ps
  have hq0 : quotedOptimum f fee price xs =
      boundaryCost xs.length (intervalEdge f fee price xs) := by
    rfl
  have hq1 : boundaryCost xs.length (intervalEdge f fee price xs) =
      seg xs.length 0 (intervalEdge f fee price xs) :=
    boundaryCost_eq_seg xs.length (intervalEdge f fee price xs)
  have hq : quotedOptimum f fee price xs =
      seg xs.length 0 (intervalEdge f fee price xs) := hq0.trans hq1
  have hlower_pick : seg xs.length 0 (intervalEdge f fee price xs) ≤
      objective f fee price pick :=
    seg_lower f fee price xs.length xs rfl pick (plan_mem_parts f fee price xs)
  obtain ⟨p0, hp0mem, hp0eq⟩ := seg_achieved f fee price xs.length xs rfl
  have hmin : objective f fee price pick ≤ objective f fee price p0 :=
    plan_min f fee price xs p0 hp0mem
  have hupper : objective f fee price pick ≤ seg xs.length 0 (intervalEdge f fee price xs) := by
    rw [hp0eq] at hmin
    exact hmin
  have heq : quotedOptimum f fee price xs = objective f fee price pick := by
    rw [hq]
    omega
  have hlower_ps : quotedOptimum f fee price xs ≤ objective f fee price ps := by
    rw [hq]
    exact seg_lower f fee price xs.length xs rfl ps hps
  exact ⟨heq, hlower_ps⟩

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SparsePlanes_ByteFrontier
