import TinylambOpt.ResearchProofs.SharedPairs.Pair_6bd62cb858
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_307c4c3bd0

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `PatchedOctet.ByteFrontier` — Use the actual codec and raw fallback in the size/seek
  optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_ByteFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6bd62cb858.V1 (boundaryCost_eq_seg dpStep foldl_range_suffixAt min?_getD_le_mem_nat seg seg_succ suffixAt suffixAt_get suffixAt_size)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_307c4c3bd0.V1 (forIn_yield_eq_foldl intervalEdge intervalEdge_shift mergeSort_head_min objective objective_cons parts_decompose parts_flatten parts_ne_nil parts_prepend plan_mem_parts plan_min)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet





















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
      simp [Nat.add_assoc]


private theorem seg_interval_drop (f : Writer) (fee price : Nat) (xs : List Nat)
    (n k : Nat) :
    seg n k (intervalEdge f fee price xs) =
      seg n 0 (intervalEdge f fee price (xs.drop k)) := by
  rw [seg_shift, intervalEdge_shift]

private theorem seg_le_objective_aux (f : Writer) (fee price : Nat) :
    ∀ n : Nat, ∀ ys : List Nat, ys.length = n →
      ∀ ps ∈ parts ys,
        seg ys.length 0 (intervalEdge f fee price ys) ≤ objective f fee price ps := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro ys hlen ps hps
      cases ys with
      | nil =>
          simp [parts] at hps
          subst ps
          simp [seg, objective, charge, seekWork]
      | cons x xs =>
          have hne : (x :: xs) ≠ [] := by simp
          obtain ⟨k, hkpos, hklen, tail, hps_eq, htail⟩ :=
            parts_decompose (x :: xs) hne ps hps
          subst ps
          let edge := intervalEdge f fee price (x :: xs)
          have hklen' : k ≤ xs.length + 1 := by simpa [edge] using hklen
          have hkle : k ≤ xs.length + 1 := hklen'
          have hdmem : k - 1 ∈ List.range (xs.length + 1) := by
            simp [List.mem_range]
            omega
          have hmem :
              edge 0 ((k - 1) + 1) + seg (xs.length - (k - 1)) ((k - 1) + 1) edge ∈
                (List.range (xs.length + 1)).map (fun d =>
                  edge 0 (d + 1) + seg (xs.length - d) (d + 1) edge) := by
            exact List.mem_map.mpr ⟨k - 1, hdmem, by
              congr 2 <;> omega⟩
          have hseg_min :
              seg (xs.length + 1) 0 edge ≤
                edge 0 ((k - 1) + 1) + seg (xs.length - (k - 1)) ((k - 1) + 1) edge := by
            rw [seg_succ]
            simpa [Nat.zero_add] using (min?_getD_le_mem_nat _ _ hmem)
          have hdrop : (x :: xs).drop k = xs.drop (k - 1) := by
            cases k with
            | zero => omega
            | succ k' => simp
          have hdrop_len : (xs.drop (k - 1)).length = xs.length + 1 - k := by
            simp [List.length_drop]
            omega
          have hseg_shift :
              seg (xs.length + 1 - k) k edge =
                seg ((x :: xs).drop k).length 0
                  (intervalEdge f fee price ((x :: xs).drop k)) := by
            rw [hdrop, hdrop_len, ← hdrop]
            exact seg_interval_drop f fee price (x :: xs) (xs.length + 1 - k) k
          have hlt : ((x :: xs).drop k).length < n := by
            rw [hdrop, hdrop_len, ← hlen]
            simp only [List.length_cons]
            omega
          have hih := ih (((x :: xs).drop k).length) hlt ((x :: xs).drop k) rfl tail htail
          have hopt_edge :
              edge 0 k = fee + chosen f ((x :: xs).take k) + price * k ^ 2 := by
            simp [edge, intervalEdge]
          calc
            seg (x :: xs).length 0 (intervalEdge f fee price (x :: xs))
                = seg (xs.length + 1) 0 edge := by rfl
            _ ≤ edge 0 ((k - 1) + 1) + seg (xs.length - (k - 1)) ((k - 1) + 1) edge := hseg_min
            _ = edge 0 k + seg (xs.length + 1 - k) k edge := by
              congr 2 <;> omega
            _ = edge 0 k + seg ((x :: xs).drop k).length 0
                  (intervalEdge f fee price ((x :: xs).drop k)) := by rw [hseg_shift]
            _ ≤ edge 0 k + objective f fee price tail := Nat.add_le_add_left hih _
            _ = fee + chosen f ((x :: xs).take k) + price * k ^ 2 +
                  objective f fee price tail := by rw [hopt_edge]
            _ = objective f fee price ((x :: xs).take k :: tail) := by
              rw [objective_cons f fee price (x :: xs) k tail hklen']

private theorem seg_le_objective (f : Writer) (fee price : Nat) (xs : List Nat)
    (ps : List (List Nat)) (hps : ps ∈ parts xs) :
    seg xs.length 0 (intervalEdge f fee price xs) ≤ objective f fee price ps :=
  seg_le_objective_aux f fee price xs.length xs rfl ps hps

private theorem exists_part_eq_seg_aux (f : Writer) (fee price : Nat) :
    ∀ n : Nat, ∀ ys : List Nat, ys.length = n →
      ∃ ps ∈ parts ys,
        objective f fee price ps = seg ys.length 0 (intervalEdge f fee price ys) := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro ys hlen
      cases ys with
      | nil =>
          refine ⟨[], by simp [parts], ?_⟩
          simp [seg, objective, charge, seekWork]
      | cons x xs =>
          let edge := intervalEdge f fee price (x :: xs)
          let opts := (List.range (xs.length + 1)).map (fun d =>
            edge 0 (d + 1) + seg (xs.length - d) (d + 1) edge)
          have hne : opts ≠ [] := by
            dsimp [opts]
            simp
          have hmin_ne : opts.min? ≠ none := by
            intro hnone
            have heq : opts = [] := List.min?_eq_none_iff.mp hnone
            exact hne heq
          rcases hmn : opts.min? with _ | M
          · exact (hmin_ne hmn).elim
          · have hmemM : M ∈ opts := (List.min?_eq_some_iff.mp hmn).1
            rcases List.mem_map.mp hmemM with ⟨d, hd, hdM⟩
            have hdle : d ≤ xs.length := by
              have hmem := hd
              simp [List.mem_range] at hmem
              omega
            let k := d + 1
            have hkpos : 0 < k := by dsimp [k]; omega
            have hklen : k ≤ (x :: xs).length := by dsimp [k]; simp; omega
            have hdrop : (x :: xs).drop k = xs.drop (k - 1) := by
              dsimp [k]
              rw [show d + 1 = Nat.succ d by omega]
              simp
            have hdrop_len : (xs.drop (k - 1)).length = xs.length - d := by
              simp [List.length_drop, k]
            have hrest_len : ((x :: xs).drop k).length < n := by
              rw [hdrop, hdrop_len]
              have hlen' : xs.length + 1 = n := by
                rw [← hlen]
                simp only [List.length_cons]
              omega
            obtain ⟨tail, htail, htail_eq⟩ :=
              ih (((x :: xs).drop k).length) hrest_len ((x :: xs).drop k) rfl
            have hprepend : (x :: xs).take k :: tail ∈ parts (x :: xs) :=
              parts_prepend (x :: xs) k tail hkpos hklen htail
            refine ⟨(x :: xs).take k :: tail, hprepend, ?_⟩
            have hobj : objective f fee price ((x :: xs).take k :: tail) =
                edge 0 k + objective f fee price tail := by
              rw [objective_cons f fee price (x :: xs) k tail hklen]
              simp [edge, intervalEdge, k]
            have hshift :
                seg (xs.length - d) (d + 1) edge =
                  seg ((x :: xs).drop k).length 0
                    (intervalEdge f fee price ((x :: xs).drop k)) := by
              rw [hdrop, hdrop_len, ← hdrop]
              exact seg_interval_drop f fee price (x :: xs) (xs.length - d) k
            rw [hshift] at hdM
            rw [← htail_eq] at hdM
            have hseg_eq : seg (x :: xs).length 0 (intervalEdge f fee price (x :: xs)) = M := by
              change seg (xs.length + 1) 0 edge = M
              rw [seg_succ]
              have hmn' :
                  ((List.range (xs.length + 1)).map (fun d =>
                    edge 0 (0 + d + 1) + seg (xs.length - d) (0 + d + 1) edge)).min? = some M := by
                simpa [opts, Nat.zero_add] using hmn
              rw [hmn']
              rfl
            rw [hobj, hseg_eq]
            simpa [k] using hdM

private theorem exists_part_eq_seg (f : Writer) (fee price : Nat) (xs : List Nat) :
    ∃ ps ∈ parts xs,
      objective f fee price ps = seg xs.length 0 (intervalEdge f fee price xs) :=
  exists_part_eq_seg_aux f fee price xs.length xs rfl

theorem sound_ByteFrontier : PatchedOctet.ByteFrontier.Goal := by
  intro xs fee price ps _ hps
  let pick := plan write fee price xs
  let edge := intervalEdge write fee price xs
  have hfun :
      (fun a b => fee + chosen write ((xs.drop a).take (b - a)) + price * (b - a) ^ 2) = edge := by
    funext a b
    rfl
  have hq : quotedOptimum write fee price xs = seg xs.length 0 edge := by
    rw [quotedOptimum, boundaryCost_eq_seg, hfun]
  have hle : ∀ qs ∈ parts xs, seg xs.length 0 edge ≤ objective write fee price qs := by
    intro qs hqs
    simpa [edge] using seg_le_objective write fee price xs qs hqs
  have hmin : ∀ qs ∈ parts xs, objective write fee price pick ≤ objective write fee price qs := by
    intro qs hqs
    simpa [pick] using plan_min write fee price xs qs hqs
  have hpick_mem : pick ∈ parts xs := by
    simpa [pick] using plan_mem_parts write fee price xs
  obtain ⟨qs, hqs_mem, hqs_eq⟩ := exists_part_eq_seg write fee price xs
  have hpick_le : objective write fee price pick ≤ seg xs.length 0 edge := by
    rw [← hqs_eq]
    exact hmin qs hqs_mem
  have hseg_le : seg xs.length 0 edge ≤ objective write fee price pick := hle pick hpick_mem
  have heq : seg xs.length 0 edge = objective write fee price pick :=
    Nat.le_antisymm hseg_le hpick_le
  constructor
  · simpa [objective, hq] using heq
  · simpa [objective, hq] using hle ps hps

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_ByteFrontier
