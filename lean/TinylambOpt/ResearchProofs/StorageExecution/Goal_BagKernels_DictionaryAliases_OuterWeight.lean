import TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.OuterWeight` — LEFT JOIN contributes one unmatched right
  placeholder or the complete right multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_OuterWeight
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c6a1112933.V1 (dedup_weight_sum length_filter_eq_sum max_one_eq split_count sum_count_of_sub sum_count_of_sub_aux sum_map_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

private def lhs (a c : List Nat × List Nat) : Nat :=
  weighted bag a (fun x => max 1 (bag.mass c x))

private def rhs (a c : List Nat × List Nat) : Nat :=
  (pairs (bag.expand a) (bag.expand c) (· == ·)).length +
  ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).length

#eval lhs ([3, 5, 3], [0, 1, 2, 1, 7, 0]) ([5, 3], [1, 0, 1, 2])
#eval rhs ([3, 5, 3], [0, 1, 2, 1, 7, 0]) ([5, 3], [1, 0, 1, 2])
#eval lhs ([], [0]) ([1], [])
#eval rhs ([], [0]) ([1], [])

private def cands : List (List Nat) := [[], [0], [1], [0, 0], [2, 1], [0, 1, 2], [3, 0, 3], [1, 1, 0, 2]]
private def checkAll : Bool :=
  (cands.flatMap fun d => cands.map fun ids => (d, ids)).all fun a =>
    (cands.flatMap fun d => cands.map fun ids => (d, ids)).all fun c =>
      lhs a c == rhs a c

example : checkAll := by decide

private theorem countP_comp_succ (p : Nat × Nat → Bool) (l : List (Nat × Nat)) :
    List.countP (p ∘ fun e : Nat × Nat => (e.1, e.2 + 1)) l =
      List.countP (fun e => p (e.1, e.2 + 1)) l := by
  induction l with
  | nil => simp
  | cons e l ih => simp [List.countP_cons, ih, Function.comp_apply]

private theorem zipIdx_countP (d : List Nat) (k i : Nat) :
    d.zipIdx.countP (fun e => (e.1 == k) && (e.2 == i)) =
      (decide (d[i]? == some k)).toNat := by
  induction d generalizing i with
  | nil => simp
  | cons x d ih =>
      cases i with
      | zero =>
          rw [List.zipIdx_cons, List.zipIdx_succ, List.countP_cons, List.countP_map]
          rw [countP_comp_succ]
          have hpred : (fun e : Nat × Nat => (e.1 == k) && (e.2 + 1 == 0)) =
              (fun _ : Nat × Nat => false) := by
            funext e
            simp
          rw [hpred]
          by_cases hx : x = k <;> simp [hx]
      | succ i =>
          have hpred : (fun e : Nat × Nat => (e.1 == k) && (e.2 + 1 == i + 1)) =
              (fun e : Nat × Nat => (e.1 == k) && (e.2 == i)) := by
            funext e
            by_cases h : e.2 = i
            · subst h
              simp
            · simp
          rw [List.zipIdx_cons, List.zipIdx_succ, List.countP_cons, List.countP_map]
          rw [countP_comp_succ, hpred, ih]
          simp [List.getElem?_cons_succ]

private theorem slots_count (d : List Nat) (k i : Nat) :
    (((d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd).count i) =
      (decide (d[i]? == some k)).toNat := by
  rw [List.count_eq_countP, List.countP_map, List.countP_filter]
  have hp : (fun a : Nat × Nat => ((fun x => x == i) ∘ Prod.snd) a && a.1 == k) =
      (fun a : Nat × Nat => (a.1 == k) && (a.2 == i)) := by
    funext a
    cases a with
    | mk x y => simp [Bool.and_comm]
  rw [hp]
  exact zipIdx_countP d k i

private theorem sum_count_cons (s : List Nat) (ids : List Nat) (i : Nat) :
    (s.map fun j => (i :: ids).count j).sum =
      (s.map fun j => ids.count j).sum + s.count i := by
  induction s with
  | nil => simp
  | cons j s ih =>
      have h1 : (i :: ids).count j = ids.count j + if i == j then 1 else 0 := by
        rw [List.count_cons]
      have h2 : (j :: s).count i = s.count i + if j == i then 1 else 0 := by
        rw [List.count_cons]
      simp only [List.map_cons, List.sum_cons]
      rw [h1, h2]
      have hbeq : (i == j) = (j == i) := BEq.comm
      rw [hbeq]
      omega

private theorem sum_map_zero_pair (l : List (Nat × Nat)) :
    (l.map ((fun _ : Nat => 0) ∘ Prod.snd)).sum = 0 := by
  induction l with
  | nil => simp
  | cons e l ih => simp [ih]

private theorem mass_eq_count (d ids : List Nat) (k : Nat) :
    bag.mass (d, ids) k = (bag.expand (d, ids)).count k := by
  change (((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum) =
    (ids.filterMap (fun i => d[i]?)).count k
  rw [List.count_filterMap]
  let s := (d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd
  rw [show List.map (fun e : Nat × Nat => ids.count e.2) (d.zipIdx.filter (fun e => e.1 == k)) =
      List.map (fun j => ids.count j) s by
    dsimp [s]
    rw [List.map_map]
    rfl]
  change (s.map fun j => ids.count j).sum = ids.countP (fun i => d[i]? == some k)
  induction ids with
  | nil =>
      simpa [s, List.map_map] using sum_map_zero_pair (d.zipIdx.filter (fun e => e.1 == k))
  | cons i ids ih =>
      rw [List.countP_cons]
      rw [sum_count_cons, ih, slots_count]
      by_cases h : d[i]? == some k <;> simp [h]








private theorem weighted_eq_sum_expand (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨d, ids⟩
  unfold weighted
  change (((bag.keys (d, ids)).eraseDups.map fun k => bag.mass (d, ids) k * f k).sum) =
    ((bag.expand (d, ids)).map f).sum
  have hmass :
      ((bag.keys (d, ids)).eraseDups.map fun k => bag.mass (d, ids) k * f k) =
        ((bag.keys (d, ids)).eraseDups.map fun k => (bag.expand (d, ids)).count k * f k) := by
    apply List.map_congr_left
    intro k hk
    rw [mass_eq_count]
  rw [hmass]
  exact sum_count_of_sub (bag.expand (d, ids)) (bag.keys (d, ids)) f (by
    intro x hx
    exact mem_keys_of_mem_expand d ids x hx)




theorem sound_OuterWeight : DictionaryAliases.OuterWeight.Goal := by
  change outerWeight bag
  intro a c
  let xs := bag.expand a
  let ys := bag.expand c
  have hleft : weighted bag a (fun x => max 1 (bag.mass c x)) =
      ((xs.map fun x => max 1 (ys.count x)).sum) := by
    rw [weighted_eq_sum_expand]
    change ((xs.map fun x => max 1 (bag.mass c x)).sum) =
      ((xs.map fun x => max 1 (ys.count x)).sum)
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [mass_eq_count]
  have hpairs : (pairs xs ys (· == ·)).length = (xs.map fun x => ys.count x).sum := by
    unfold pairs
    rw [List.length_flatMap]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    rw [List.length_map]
    simpa [BEq.comm] using (List.count_eq_length_filter (a := x) (l := ys)).symm
  have hunmatched : (xs.filter fun x => !(ys.contains x)).length =
      (xs.map fun x => if ys.count x = 0 then 1 else 0).sum := by
    rw [length_filter_eq_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    by_cases h : ys.contains x = true
    · have hmem : x ∈ ys := List.contains_iff_mem.mp h
      have hnzero : ys.count x ≠ 0 := by
        intro hz
        exact (List.count_eq_zero.mp hz) hmem
      simp [hnzero, hmem]
    · have hnotmem : x ∉ ys := by
        intro hmem
        exact h (List.contains_iff_mem.mpr hmem)
      have hz : ys.count x = 0 := List.count_eq_zero.mpr hnotmem
      simp [hz, hnotmem]
  have hdecomp : (xs.map fun x => max 1 (ys.count x)).sum =
      (xs.map fun x => ys.count x + if ys.count x = 0 then 1 else 0).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    exact max_one_eq (ys.count x)
  rw [hleft, hdecomp, sum_map_add, ← hpairs, ← hunmatched]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_OuterWeight
