import TinylambOpt.ResearchProofs.SharedPairs.Pair_62e9007a9f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec8f4bab0d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec55f3f5f3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4663e709c5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SharedPrefix.MaskedJoin` — A point-delete bitmap on the right can subtract removed
  multiplicities from the offset count.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_MaskedJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_62e9007a9f.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter lower_sub_eq_zero_of_ge)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec8f4bab0d.V1 (searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec55f3f5f3.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4663e709c5.V1 (countP_eraseDups_eq nodup_eraseDups nodup_eraseDups_aux nodup_filter zipIdx_snd_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_interval_nil_of_ge filter_lt_prefix_filter_lt getD_eq_getElem getD_toArray pow)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix

/-! Self-contained certificate for `SharedPrefix.MaskedJoin`.
The shared-prefix span is a single half-open interval; the binary lower bound
on the sorted right key column cuts exactly at its boundary, so the fan equals
the number of matching keys. Deleting right positions by index subtracts
exactly the matching deleted positions. -/

/-! ## Small-input truth check (valid sorted right lists over [0,u)) -/


private def eqcase (u t x : Nat) (ys ds : List Nat) : Bool :=
  fan search u t x ys - ds.eraseDups.countP (fun i => ys[i]?.any (search.test t x)) ==
    ((ys.zipIdx.filter (fun p => !ds.contains p.2)).map Prod.fst).countP (search.test t x)

private def check : Bool :=
  (List.range 7).all fun u =>
  (List.range 4).all fun t =>
  (List.range (u + 2)).all fun x =>
  (pow (List.range u)).all fun ys =>
  (pow (List.range (u + 2))).all fun ds =>
    eqcase u t x ys ds

#eval check
example : check := by native_decide

/-! ## The binary lower bound on a sorted right column -/
















/-! ## The shared-prefix span describes exactly the matching right keys -/

private theorem sharedPrefix_interval_spec (u t x y : Nat) (hyu : y < u) :
    x / 2 ^ t * 2 ^ t ≤ y ∧
        y < min u (x / 2 ^ t * 2 ^ t + 2 ^ t) ↔
      search.test t x y = true := by
  let w := 2 ^ t
  let q := x / w
  have hw : 0 < w := by
    dsimp [w]
    exact Nat.two_pow_pos t
  constructor
  · intro h
    have hlo : q * w ≤ y := by simpa [q, w] using h.1
    have hyupper : y < x / 2 ^ t * 2 ^ t + 2 ^ t := (Nat.lt_min.mp h.2).2
    have hhi : y < (q + 1) * w := by
      simpa [q, w, Nat.add_mul, Nat.one_mul] using hyupper
    have hdiv : y / w = q := Nat.div_eq_of_lt_le hlo hhi
    simp [search, w, q, hdiv]
  · intro ht
    have ht' : q = y / w := by simpa [search, w, q, beq_iff_eq] using ht
    have hya : q * w ≤ y := by
      rw [ht']
      exact Nat.div_mul_le_self y w
    have hyb0 : y < y / w * w + w := Nat.lt_div_mul_add (a := y) hw
    rw [← ht'] at hyb0
    constructor
    · simpa [q, w] using hya
    · exact Nat.lt_min.mpr ⟨hyu, by simpa [q, w] using hyb0⟩

private theorem fan_search_eq_filter (u t x : Nat) {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) :
    fan search u t x ys =
      (ys.filter (fun y => decide (x / 2 ^ t * 2 ^ t ≤ y &&
        y < min u (x / 2 ^ t * 2 ^ t + 2 ^ t)))).length := by
  unfold fan search
  dsimp
  let a := x / 2 ^ t * 2 ^ t
  let b := min u (a + 2 ^ t)
  change ((TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
    (ys.filter (fun y => decide (a ≤ y && y < b))).length
  by_cases h : a < b
  · rw [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, ite_eq_left h]
    have hz := lower_sub_eq_filter (ys := ys) hs (Nat.le_of_lt h)
    simpa [Bool.and_eq_true] using hz
  · have hba : b ≤ a := by omega
    rw [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, ite_eq_right h]
    rw [filter_interval_nil_of_ge ys hba]
    simp

private theorem fan_search_eq_countP (u t x : Nat) {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  rw [fan_search_eq_filter u t x hv.1, List.countP_eq_length_filter]
  apply congrArg List.length
  apply List.filter_congr
  intro y hy
  have hyu : y < u := hv.2 y hy
  have hiff := sharedPrefix_interval_spec u t x y hyu
  let a := x / 2 ^ t * 2 ^ t
  let b := min u (a + 2 ^ t)
  have hiff' : a ≤ y ∧ y < b ↔ search.test t x y = true := by simpa [a, b] using hiff
  change decide (a ≤ y && y < b) = search.test t x y
  by_cases hp : a ≤ y ∧ y < b
  · have ht : search.test t x y = true := hiff'.mp hp
    simp [hp, ht]
  · have ht : search.test t x y = false := by
      cases h : search.test t x y <;> simp_all
    have hdec : decide (a ≤ y && y < b) = false := by
      cases hd' : decide (a ≤ y && y < b)
      · rfl
      · exfalso
        have hp' : a ≤ y ∧ y < b := by simpa [Bool.and_eq_true] using hd'
        have httrue : search.test t x y = true := hiff'.mp hp'
        simp [ht] at httrue
    rw [hdec, ht]

/-! ## Deleting right positions by index -/






private theorem mem_matching_indices (ys : List Nat) (p : Nat → Bool) (i : Nat) :
    i ∈ ((ys.zipIdx.filter (fun e => p e.1)).map Prod.snd) ↔ ys[i]?.any p = true := by
  constructor
  · intro h
    rcases List.mem_map.mp h with ⟨e, he, heq⟩
    obtain ⟨y, j⟩ := e
    simp only at heq
    subst j
    have hf := List.mem_filter.mp he
    have hp : p y = true := hf.2
    have hzip := List.mem_zipIdx (k := 0) hf.1
    have ha : i < ys.length := by simpa using hzip.2.1
    have hy : y = ys[i] := by simpa using hzip.2.2
    rw [List.getElem?_eq_getElem ha]
    rw [← hy]
    exact hp
  · intro h
    by_cases hi : i < ys.length
    · have hy : p (ys[i]) = true := by
        simpa [List.getElem?_eq_getElem hi] using h
      apply List.mem_map.mpr
      refine ⟨(ys[i], i), ?_, rfl⟩
      apply List.mem_filter.mpr
      constructor
      · have hzget : (ys.zipIdx)[i]? = some (ys[i], i) := by
          rw [List.getElem?_zipIdx]
          simp [List.getElem?_eq_getElem hi]
        obtain ⟨hidx, hidxval⟩ := List.getElem?_eq_some_iff.mp hzget
        rw [← hidxval]
        exact List.getElem_mem hidx
      · exact hy
    · have hnone : ys[i]? = none := List.getElem?_eq_none (by omega : ys.length ≤ i)
      simp [hnone] at h

private theorem filter_map_snd (zs : List (Nat × Nat)) (p : Nat × Nat → Bool) (q : Nat → Bool) :
    ((zs.filter p).map Prod.snd).filter q =
      ((zs.filter (fun e => p e && q e.2)).map Prod.snd) := by
  induction zs with
  | nil => simp
  | cons e es ih =>
      by_cases hpe : p e = true <;> by_cases hqe : q e.2 = true <;> simp [hpe, hqe, ih]

private theorem deleted_count_eq (ys ds : List Nat) (p : Nat → Bool) :
    ds.eraseDups.countP (fun i => ys[i]?.any p) =
      (ys.zipIdx.filter (fun e => ds.contains e.2 && p e.1)).length := by
  let l := (ys.zipIdx.filter (fun e => p e.1)).map Prod.snd
  have hl : l.Nodup := by
    dsimp [l]
    apply List.Sublist.nodup
    · exact List.Sublist.map Prod.snd List.filter_sublist
    · exact zipIdx_snd_nodup ys 0
  have hP : ∀ i : Nat, ys[i]?.any p ↔ i ∈ l := by
    intro i
    simpa [l] using (mem_matching_indices ys p i).symm
  have h := countP_eraseDups_eq ds l hl (fun i => ys[i]?.any p) hP
  rw [h, List.countP_eq_length_filter]
  change (l.filter (fun i => ds.contains i)).length = _
  have hfl := filter_map_snd ys.zipIdx (fun e => p e.1) (fun i => ds.contains i)
  dsimp [l] at hfl ⊢
  rw [hfl, List.length_map]
  apply congrArg List.length
  apply List.filter_congr
  intro e he
  by_cases hp : p e.1 <;> by_cases hd : ds.contains e.2 <;> simp [hp, hd, Bool.and_comm]

private theorem countP_zipIdx (ys : List Nat) (p : Nat → Bool) (o : Nat) :
    ys.countP p = (ys.zipIdx o).countP (fun e => p e.1) := by
  induction ys generalizing o with
  | nil => simp [List.zipIdx]
  | cons y ys ih =>
      rw [List.zipIdx_cons, List.countP_cons, List.countP_cons]
      simp only [Function.comp_def]
      rw [ih (o + 1)]

private theorem countP_map_fst (zs : List (Nat × Nat)) (p : Nat → Bool) :
    (zs.map Prod.fst).countP p = zs.countP (fun e => p e.1) := by
  induction zs with
  | nil => simp
  | cons e es ih =>
      by_cases h : p e.1 <;> simp [h, ih]

private theorem countP_filter_partition {α : Type} (l : List α) (q p : α → Bool) :
    l.countP p = (l.filter q).countP p + (l.filter (fun e => !q e)).countP p := by
  induction l with
  | nil => simp
  | cons e es ih =>
      by_cases hq : q e = true <;> by_cases hp : p e = true <;> simp [hq, hp, ih] <;> omega

private theorem countP_filter_eq_length_filter_and {α : Type} (l : List α) (q p : α → Bool) :
    (l.filter q).countP p = (l.filter (fun e => q e && p e)).length := by
  rw [List.countP_eq_length_filter, List.filter_filter]
  simp [Bool.and_comm]

theorem sound_MaskedJoin :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SharedPrefix.MaskedJoin.Goal := by
  intro u t x ys ds hv
  rw [fan_search_eq_countP u t x hv]
  let p := search.test t x
  change ys.countP p - ds.eraseDups.countP (fun i => ys[i]?.any p) =
    ((ys.zipIdx.filter (fun e => !ds.contains e.2)).map Prod.fst).countP p
  rw [deleted_count_eq ys ds p, countP_zipIdx ys p 0,
    countP_filter_partition ys.zipIdx (fun e => ds.contains e.2) (fun e => p e.1),
    countP_map_fst (ys.zipIdx.filter (fun e => !ds.contains e.2)) p,
    countP_filter_eq_length_filter_and ys.zipIdx (fun e => ds.contains e.2) (fun e => p e.1)]
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SharedPrefix_MaskedJoin
