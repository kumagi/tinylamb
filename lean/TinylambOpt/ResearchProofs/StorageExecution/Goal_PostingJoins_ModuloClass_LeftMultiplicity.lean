import TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ModuloClass.LeftMultiplicity` — Charge one left placeholder when zero right keys
  match, including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f.V1 (lower_cut lower_eq_filter_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6.V1 (SpansOrdered SpansSpec member_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b.V1 (Cut array_mono cut_unique filter_count_cut filter_lt_prefix_filter_lt searchBound_cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## Lower bound on a sorted key column -/










/-! ## The cut at the filter length -/






private theorem length_filter_or_append {α : Type} (p q : α → Bool) (xs : List α)
    (hdisj : ∀ x ∈ xs, p x = true → q x = false) :
    (xs.filter (fun x => p x || q x)).length =
      (xs.filter p).length + (xs.filter q).length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have htail : ∀ y ∈ xs, p y = true → q y = false :=
        fun y hy => hdisj y (by simp [hy])
      by_cases hp : p x = true
      · have hq : q x = false := hdisj x (by simp) hp
        simp [hp, hq, ih htail] <;> omega
      · have hp' : p x = false := by cases hpx : p x <;> simp_all
        by_cases hq : q x = true
        · simp [hp', hq, ih htail] <;> omega
        · have hq' : q x = false := by cases hqx : q x <;> simp_all
          simp [hp', hq', ih htail] <;> omega

private theorem length_filter_member_cons {ys : List Nat} {a b : Nat} {rs : Ranges}
    (hdisj : ∀ y ∈ ys, (decide (a ≤ y && y < b)) = true → member rs y = false) :
    (ys.filter (fun y => member ((a, b) :: rs) y)).length =
      (ys.filter (fun y => decide (a ≤ y && y < b))).length +
        (ys.filter (fun y => member rs y)).length := by
  change (ys.filter (fun y => (a ≤ y && y < b) || member rs y)).length =
    (ys.filter (fun y => decide (a ≤ y && y < b))).length +
      (ys.filter (fun y => member rs y)).length
  exact length_filter_or_append _ _ _ hdisj

private theorem length_filter_member_eq_sum (ys : List Nat) (rs : Ranges)
    (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1)) :
    (ys.filter (fun y => member rs y)).length =
      ((rs.map (fun p => (ys.filter (fun y => decide (p.1 ≤ y && y < p.2))).length))).sum := by
  induction rs with
  | nil => simp [member]
  | cons p rs ih =>
      obtain ⟨a, b⟩ := p
      have hb : ∀ q ∈ rs, b ≤ q.1 := (List.pairwise_cons.mp hrs).1
      have hrs' : rs.Pairwise (fun p q => p.2 ≤ q.1) := (List.pairwise_cons.mp hrs).2
      have hdisj : ∀ y ∈ ys, (decide (a ≤ y && y < b)) = true → member rs y = false := by
        intro y hy hp
        simp only [decide_eq_true_eq, Bool.and_eq_true] at hp
        by_cases hm : member rs y = true
        · unfold member at hm
          rw [List.any_eq_true] at hm
          rcases hm with ⟨q, hqr, hqpred⟩
          have hbq := hb q hqr
          simp only [decide_eq_true_eq, Bool.and_eq_true] at hqpred
          omega
        · cases h : member rs y <;> simp_all
      rw [length_filter_member_cons hdisj, ih hrs']
      simp

/-! ## Interval membership for the modulo-class spans -/



private theorem lt_range_div (u t x y : Nat) (hyu : y < u)
    (hmod : y % (t + 1) = x % (t + 1)) :
    y / (t + 1) < (u + (t + 1) - 1 - x % (t + 1)) / (t + 1) := by
  let w := t + 1
  change y / w < (u + w - 1 - x % w) / w
  have hw : 0 < w := by omega
  have hdecomp : w * (y / w) + y % w = y := Nat.div_add_mod y w
  have hmod' : x % w = y % w := by simpa [w] using hmod.symm
  have hru : y % w ≤ u := by omega
  have harith : u + w - 1 - x % w - (w - 1) = u - y % w := by
    rw [hmod']
    omega
  rw [Nat.lt_div_iff_mul_lt hw]
  rw [harith]
  rw [Nat.mul_comm (y / w) w]
  omega

private theorem spec : SpansSpec search := by
  intro u t x y hyu
  let w := t + 1
  let r := x % w
  let n := (u + w - 1 - r) / w
  change member ((List.range n).map (fun i => (r + i * w, r + i * w + 1))) y ↔
    (r == y % w) = true
  constructor
  · intro hm
    unfold member at hm
    rw [List.any_eq_true] at hm
    rcases hm with ⟨p, hp, hpred⟩
    rw [List.mem_map] at hp
    rcases hp with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, Bool.and_eq_true] at hpred
    have hyr : y = r + i * w := by omega
    subst y
    have hw : 0 < w := by omega
    have hrlt : r < w := by simpa [r, w] using Nat.mod_lt x hw
    have hmod : (r + i * w) % w = r := by
      rw [Nat.mul_comm i w, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hrlt]
    simp [hmod]
  · intro ht
    have hrt : r = y % w := by simpa using ht
    have hi : y / w < n := by
      dsimp [n, r]
      exact lt_range_div u t x y hyu hrt.symm
    unfold member
    rw [List.any_eq_true]
    refine ⟨(r + (y / w) * w, r + (y / w) * w + 1), ?_, ?_⟩
    · rw [List.mem_map]
      refine ⟨y / w, by simpa using hi, rfl⟩
    · simp only [decide_eq_true_eq, Bool.and_eq_true]
      have hdecomp : w * (y / w) + y % w = y := Nat.div_add_mod y w
      rw [Nat.mul_comm (y / w) w]
      constructor <;> omega

private theorem ordered : SpansOrdered search := by
  intro u t x
  let w := t + 1
  let r := x % w
  let n := (u + w - 1 - r) / w
  change ((List.range n).map (fun i => (r + i * w, r + i * w + 1))).Pairwise
      (fun p q => p.2 ≤ q.1) ∧
    ∀ p ∈ (List.range n).map (fun i => (r + i * w, r + i * w + 1)), p.1 ≤ p.2
  constructor
  · rw [List.pairwise_map]
    rw [List.pairwise_iff_getElem]
    intro i j hi hj hij
    rw [List.getElem_range (by simpa using hi : i < (List.range n).length),
        List.getElem_range (by simpa using hj : j < (List.range n).length)]
    have hw : 1 ≤ w := by omega
    have hijle : i + 1 ≤ j := by omega
    have hmul := Nat.mul_le_mul_right w hijle
    have hsucc : (i + 1) * w = i * w + w := by rw [Nat.succ_mul]
    rw [hsucc] at hmul
    omega
  · intro p hp
    rw [List.mem_map] at hp
    rcases hp with ⟨i, hi, rfl⟩
    omega

private theorem fan_eq_countP {u t v : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t v ys = ys.countP (search.test t v) := by
  have hlen_fan :
      (ys.filter (fun y => member (search.spans u t v) y)).length =
        fan search u t v ys := by
    unfold fan
    rw [length_filter_member_eq_sum ys (search.spans u t v) (ordered u t v).1]
    congr 1
    apply List.map_congr_left
    intro p hp
    obtain ⟨a, b⟩ := p
    exact (lower_sub_eq_filter hv.1 a b).symm
  rw [← hlen_fan, List.countP_eq_length_filter]
  apply congrArg List.length
  apply List.filter_congr
  intro y hy
  apply Bool.eq_iff_iff.mpr
  exact spec u t v y (hv.2 y hy)

theorem sound_LeftMultiplicity : LeftMultiplicity.Goal := by
  intro u t xs ys hv
  let zs := ys.filterMap id
  have hfan : ∀ v : Nat, fan search u t v zs = zs.countP (search.test t v) := by
    intro v
    exact fan_eq_countP hv
  unfold zipOuter
  rw [List.length_flatMap]
  congr 1
  apply List.map_congr_left
  intro x hx
  cases x with
  | none =>
      simp [Option.any]
  | some v =>
      simp only [Option.any, Option.map_some, Option.getD_some]
      let L := zs.filter (search.test t v)
      have houter :
          (let hits := zs.filter (search.test t v);
             if hits.isEmpty then [(some v, none)] else hits.map (fun y => (some v, some y))).length =
            (if L.isEmpty then 1 else L.length) := by
        dsimp [L]
        by_cases he : (zs.filter (search.test t v)).isEmpty <;> simp [he]
      have hcount : L.length = fan search u t v zs := by
        dsimp [L]
        rw [← List.countP_eq_length_filter, ← hfan v]
      rw [houter, ← hcount]
      change (if L.isEmpty then 1 else L.length) = max 1 L.length
      by_cases he : L.isEmpty
      · have hz : L.length = 0 := by simpa using he
        simp [he, hz]
      · have hp : 0 < L.length := by
          apply Nat.pos_of_ne_zero
          intro hz
          apply he
          simpa using hz
        rw [if_neg he, Nat.max_eq_right (by omega)]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ModuloClass_LeftMultiplicity
