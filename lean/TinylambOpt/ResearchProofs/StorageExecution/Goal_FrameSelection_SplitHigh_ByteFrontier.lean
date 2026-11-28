import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1a47c8085c

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SplitHigh.ByteFrontier` — Use the actual codec and raw fallback in the size/seek
  optimum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_ByteFrontier
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1a47c8085c.V1 (bcBody bcRun bcStep bc_loop blockCost blockCost_segCost_of_flatten mergeSort_head_min min?_attained min?_getD_le_mem_nat minObj_le nil_mem_parts_nil obj parts_append parts_exists parts_flatten parts_ne_nil plan_mem_parts plan_min segCost)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SplitHigh

-- Small-input truth check: no counterexample among short lists, fees and prices.
private def check (xs : List Nat) (fee price : Nat) : Bool :=
  let pick := plan write fee price xs
  let q := quotedOptimum write fee price xs
  q == charge write fee pick + price * seekWork pick &&
    (parts xs).all (fun ps => q ≤ charge write fee ps + price * seekWork ps)

#eval check [] 0 0
#eval check [0, 1] 3 5
#eval check [256, 1, 256] 1 9








private theorem parts_single {xs : List Nat} (hxs : xs ≠ []) : [xs] ∈ parts xs := by
  induction xs with
  | nil => exact (hxs rfl).elim
  | cons x xs ih =>
      rw [parts]
      by_cases hnil : xs = []
      · subst xs
        simp [parts]
      · exact List.mem_flatMap.mpr ⟨[xs], ih hnil, by simp⟩

private theorem parts_decompose (xs : List Nat) (hxs : xs ≠ []) (ps : List (List Nat))
    (h : ps ∈ parts xs) :
    ∃ k, 0 < k ∧ k ≤ xs.length ∧ ∃ tail,
      ps = xs.take k :: tail ∧ tail ∈ parts (xs.drop k) := by
  induction xs generalizing ps with
  | nil => exact (hxs rfl).elim
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      cases ps' with
      | nil =>
          have hxsnil : xs = [] := by simpa using parts_flatten xs [] hps'
          subst xs
          dsimp only at hmem
          have hsing : ps = [[x]] := by simpa using hmem
          subst ps
          exact ⟨1, by decide, by simp, [], by simp,
            by change ([] : List (List Nat)) ∈ [[]]; simp⟩
      | cons a rest =>
          have hxsne : xs ≠ [] := by
            intro hnil
            subst xs
            simp [parts] at hps'
          have hcases : ps = [x] :: a :: rest ∨ ps = (x :: a) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hcases with rfl | rfl
          · exact ⟨1, by decide, by simp, a :: rest, by simp, hps'⟩
          · obtain ⟨k, hk, hklen, tail, hps, htail⟩ := ih hxsne (a :: rest) hps'
            have hcons : a :: rest = xs.take k :: tail := hps
            have ha : a = xs.take k := (List.cons.inj hcons).1
            have hrt : rest = tail := (List.cons.inj hcons).2
            subst a
            subst tail
            refine ⟨k + 1, by omega, by simp only [List.length_cons]; omega,
              rest, ?_, htail⟩
            simp [List.take_succ_cons, List.drop_succ_cons]

private def seg (n off : Nat) (edge : Nat → Nat → Nat) : Nat :=
  match n with
  | 0 => 0
  | m + 1 =>
      ((List.range (m + 1)).map (fun d =>
        edge off (off + d + 1) + seg (m - d) (off + d + 1) edge)).min?.getD 0





private theorem bcStep_val (n : Nat) (edge : Nat → Nat → Nat) (done : Nat)
    (suffix : Array Nat) (hdone : done < n)
    (hval : ∀ i, i ≤ done → suffix[i]? = some (seg i (n - i) edge)) :
    bcStep n edge done suffix =
      suffix.push (seg (done + 1) (n - (done + 1)) edge) := by
  unfold bcStep
  rw [seg]
  apply congrArg (Array.push suffix)
  apply congrArg (fun l : List Nat => l.min?.getD 0)
  apply List.map_congr_left
  intro d hd
  have hd' : d ≤ done := by
    have := List.mem_range.mp hd
    omega
  rw [hval (done - d) (by omega)]
  simp only [Option.getD_some]
  have hoff : n - (done + 1) + d + 1 = n - (done - d) := by omega
  rw [hoff]
  have hstart : n - (done + 1) = n - done - 1 := by omega
  have hend : n - done - 1 + d + 1 = n - (done - d) := by omega
  rw [hstart, hend]

private theorem bcRun_spec (n : Nat) (edge : Nat → Nat → Nat) (done r : Nat)
    (suffix : Array Nat) (hsum : done + r = n)
    (hsize : suffix.size = done + 1)
    (hval : ∀ i, i ≤ done → suffix[i]? = some (seg i (n - i) edge)) :
    (bcRun n edge done r suffix).size = n + 1 ∧
      ∀ i, i ≤ n → (bcRun n edge done r suffix)[i]? = some (seg i (n - i) edge) := by
  induction r generalizing done suffix with
  | zero =>
      have hdn : done = n := by omega
      subst done
      simpa only [bcRun] using
        (show suffix.size = n + 1 ∧ ∀ i, i ≤ n →
          suffix[i]? = some (seg i (n - i) edge) from ⟨hsize, fun i hi => hval i hi⟩)
  | succ r ih =>
      have hs' : (bcStep n edge done suffix).size = done + 2 := by
        simp [bcStep, Array.size_push, hsize]
      have hv' : ∀ i, i ≤ done + 1 →
          (bcStep n edge done suffix)[i]? = some (seg i (n - i) edge) := by
        intro i hi
        rw [bcStep_val n edge done suffix (by omega) hval, Array.getElem?_push]
        by_cases heq : i = suffix.size
        · simp [heq, hsize]
        · simp [heq]
          exact hval i (by omega)
      simpa only [bcRun] using
        ih (done + 1) (bcStep n edge done suffix) (by omega) hs' hv'

private theorem boundaryCost_eq_seg (n : Nat) (edge : Nat → Nat → Nat) :
    boundaryCost n edge = seg n 0 edge := by
  unfold boundaryCost
  rw [List.range_eq_range']
  change (Id.run (do
    let s ← forIn (List.range' 0 n) #[0] (bcBody n edge)
    pure (s.back?.getD 0))) = seg n 0 edge
  rw [bc_loop n edge 0 n #[0] (by omega)]
  change (bcRun n edge 0 n #[0]).back?.getD 0 = seg n 0 edge
  have hspec := bcRun_spec n edge 0 n #[0] (by omega) (by simp)
    (by intro i hi; simp [Nat.le_zero.mp hi, seg])
  obtain ⟨hsize, hval⟩ := hspec
  have hb : (bcRun n edge 0 n #[0]).back? = some (seg n (n - n) edge) := by
    rw [Array.back?_eq_getElem?, hsize]
    simpa using hval n (by omega)
  simp [hb]


private theorem dp_le_obj (edge : Nat → Nat → Nat) (start : Nat) (xs : List Nat)
    (ps : List (List Nat)) (hps : ps ∈ parts xs) :
    seg xs.length start edge ≤ blockCost edge start ps := by
  induction hlen : xs.length using Nat.strongRecOn generalizing xs start ps with
  | ind n ih =>
      subst n
      cases xs with
      | nil =>
          simp [parts] at hps
          subst ps
          simp [seg, blockCost]
      | cons x ys =>
          obtain ⟨k, hkpos, hkle, tail, hps_eq, htail⟩ :=
            parts_decompose (x :: ys) (by simp) ps hps
          subst ps
          change seg (ys.length + 1) start edge ≤ blockCost edge start ((x :: ys).take k :: tail)
          simp only [seg]
          have hkle' : k ≤ ys.length + 1 := by simpa using hkle
          have hdm : k - 1 ∈ List.range (ys.length + 1) := by
            simp
            omega
          have hm := min?_getD_le_mem_nat
            ((List.range (ys.length + 1)).map (fun d =>
              edge start (start + d + 1) + seg (ys.length - d) (start + d + 1) edge))
            (edge start (start + (k - 1) + 1) +
              seg (ys.length - (k - 1)) (start + (k - 1) + 1) edge)
            (List.mem_map.mpr ⟨k - 1, hdm, rfl⟩)
          have hdrop_eq : (x :: ys).drop k = ys.drop (k - 1) := by
            cases k with
            | zero => omega
            | succ k' => simp
          have hlen_eq : ys.length - (k - 1) = ((x :: ys).drop k).length := by
            rw [hdrop_eq]
            simp
          have hoff_eq : start + (k - 1) + 1 = start + k := by omega
          rw [hlen_eq, hoff_eq] at hm
          have hih := ih ((x :: ys).drop k).length (by simp; omega)
            (start + k) ((x :: ys).drop k) tail htail rfl
          have hblock : blockCost edge start ((x :: ys).take k :: tail) =
              edge start (start + k) + blockCost edge (start + k) tail := by
            simp [blockCost, List.length_take, Nat.min_eq_left hkle']
          rw [hblock]
          omega

private theorem dp_attained (edge : Nat → Nat → Nat) (start : Nat) (xs : List Nat) :
    ∃ ps ∈ parts xs, blockCost edge start ps = seg xs.length start edge := by
  induction hlen : xs.length using Nat.strongRecOn generalizing xs start with
  | ind n ih =>
      subst n
      cases xs with
      | nil =>
          refine ⟨[], by simp [parts], ?_⟩
          simp [blockCost, seg]
      | cons x ys =>
          change ∃ ps ∈ parts (x :: ys),
            blockCost edge start ps = seg (ys.length + 1) start edge
          simp only [seg]
          let opts := (List.range (ys.length + 1)).map (fun d =>
            edge start (start + d + 1) + seg (ys.length - d) (start + d + 1) edge)
          have hmem0 : opts[0]?.getD 0 ∈ opts := by
            simp [opts]
            exact ⟨0, by simp, by simp⟩
          obtain ⟨v, hvopts, hvmin⟩ := min?_attained opts (opts[0]?.getD 0) hmem0
          simp only [opts, List.mem_map] at hvopts
          rcases hvopts with ⟨d, hd, rfl⟩
          have hdle : d ≤ ys.length := by
            have := List.mem_range.mp hd
            omega
          have hlenlt : (ys.drop d).length < (x :: ys).length := by
            simp
            omega
          obtain ⟨ps, hps, hpscost⟩ := ih (ys.drop d).length hlenlt
            (start + d + 1) (ys.drop d) rfl
          let pre := x :: ys.take d
          have hprelen : pre.length = d + 1 := by simp [pre, hdle]
          have hdecomp : x :: ys = pre ++ ys.drop d := by
            simp [pre]
          refine ⟨pre :: ps, ?_, ?_⟩
          · rw [hdecomp]
            exact parts_append pre (ys.drop d) [pre] ps
              (parts_single (by simp [pre])) hps
          · simp only [blockCost, hprelen]
            have hadd : start + (d + 1) = start + d + 1 := by omega
            rw [hadd]
            rw [hpscost]
            have hlen_drop : (ys.drop d).length = ys.length - d := by simp
            rw [hlen_drop]
            exact hvmin


private theorem quoted_eq_seg (f : Writer) (fee price : Nat) (xs : List Nat) :
    quotedOptimum f fee price xs = seg xs.length 0 (segCost f fee price xs) := by
  unfold quotedOptimum
  rw [boundaryCost_eq_seg]
  rfl


private theorem sum_price_length (price : Nat) (ps : List (List Nat)) :
    price * (ps.map (fun p => p.length ^ 2)).sum =
      (ps.map (fun p => price * p.length ^ 2)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, Nat.mul_add, ih]

private theorem obj_eq_sum (f : Writer) (fee price : Nat) (ps : List (List Nat)) :
    obj f fee price ps =
      (ps.map (fun p => fee + chosen f p + price * p.length ^ 2)).sum := by
  unfold obj charge seekWork
  rw [sum_price_length]
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons]
      omega


private theorem obj_eq_blockCost (f : Writer) (fee price : Nat) (xs : List Nat)
    (ps : List (List Nat)) (hps : ps ∈ parts xs) :
    obj f fee price ps = blockCost (segCost f fee price xs) 0 ps := by
  have hflatten : ps.flatten = xs := parts_flatten xs ps hps
  rw [blockCost_segCost_of_flatten f fee price xs 0 ps (by simpa using hflatten)]
  exact obj_eq_sum f fee price ps


private theorem minObj_attained (f : Writer) (fee price : Nat) (xs : List Nat) :
    ∃ ps ∈ parts xs, obj f fee price ps = ((parts xs).map (obj f fee price)).min?.getD 0 := by
  obtain ⟨ps0, hps0⟩ := parts_exists xs
  obtain ⟨v, hv, hveq⟩ := min?_attained ((parts xs).map (obj f fee price))
    (obj f fee price ps0) (List.mem_map.mpr ⟨ps0, hps0, rfl⟩)
  rcases List.mem_map.mp hv with ⟨ps, hps, rfl⟩
  exact ⟨ps, hps, hveq⟩

private theorem minObj_le_quoted (f : Writer) (fee price : Nat) (xs : List Nat) :
    ((parts xs).map (obj f fee price)).min?.getD 0 ≤ quotedOptimum f fee price xs := by
  rw [quoted_eq_seg]
  obtain ⟨ps, hps, hpscost⟩ := dp_attained (segCost f fee price xs) 0 xs
  have hobj := obj_eq_blockCost f fee price xs ps hps
  rw [← hobj] at hpscost
  rw [← hpscost]
  exact minObj_le f fee price xs ps hps

private theorem quoted_le_minObj (f : Writer) (fee price : Nat) (xs : List Nat) :
    quotedOptimum f fee price xs ≤ ((parts xs).map (obj f fee price)).min?.getD 0 := by
  rw [quoted_eq_seg]
  obtain ⟨ps0, hps0⟩ := parts_exists xs
  obtain ⟨v, hv, hveq⟩ := min?_attained ((parts xs).map (obj f fee price))
    (obj f fee price ps0) (List.mem_map.mpr ⟨ps0, hps0, rfl⟩)
  rcases List.mem_map.mp hv with ⟨ps, hps, rfl⟩
  have hdple := dp_le_obj (segCost f fee price xs) 0 xs ps hps
  have hobj := obj_eq_blockCost f fee price xs ps hps
  rw [← hobj] at hdple
  rw [← hveq]
  exact hdple




theorem sound_ByteFrontier : SplitHigh.ByteFrontier.Goal := by
  intro xs fee price ps hadm hps
  dsimp only
  have hpmem := plan_mem_parts write fee price xs
  have hplan_eq_min : obj write fee price (plan write fee price xs) =
      ((parts xs).map (obj write fee price)).min?.getD 0 := by
    apply Nat.le_antisymm
    · obtain ⟨ps, hps, hpsmin⟩ := minObj_attained write fee price xs
      rw [← hpsmin]
      exact plan_min write fee price xs ps hps
    · exact minObj_le write fee price xs (plan write fee price xs) hpmem
  have hmin_eq_q : ((parts xs).map (obj write fee price)).min?.getD 0 =
      quotedOptimum write fee price xs := by
    apply Nat.le_antisymm
    · exact minObj_le_quoted write fee price xs
    · exact quoted_le_minObj write fee price xs
  constructor
  · change quotedOptimum write fee price xs = obj write fee price (plan write fee price xs)
    rw [← hmin_eq_q, ← hplan_eq_min]
  · change quotedOptimum write fee price xs ≤ obj write fee price ps
    rw [← hmin_eq_q]
    exact minObj_le write fee price xs ps hps

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SplitHigh_ByteFrontier
