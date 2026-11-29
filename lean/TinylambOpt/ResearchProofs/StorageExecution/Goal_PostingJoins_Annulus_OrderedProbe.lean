import TinylambOpt.ResearchProofs.SharedPairs.Pair_54d90f74d8
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e9dd80bbe3

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Annulus.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Annulus_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e9dd80bbe3.V1 (searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_54d90f74d8.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V9 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (member_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (member_optional_iff optional_append_ordered)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec drop_take_eq_take_drop getD_eq_getElem getD_toArray member_append opt take_filter_prefix valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus
open TinylambOpt.ResearchGoals.Compression.Wire


-- Generic certificate machinery for sorted-range posting probes.










private theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) ∧ lower ys v ≤ ys.length := by
  unfold lower
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    have := width_pow_bound ys.length
    omega
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by simp) hf
    (by intro j hj; omega)
    (by intro j hj hjlen
        have hjl : j < ys.length := by simpa using hjlen
        omega)
    (by simpa using hs)
  simpa using h

private theorem lower_le_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v ≤ ys.length := (lower_cut hs v).2

private theorem lower_lt_of_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : i < lower ys v) : ys.getD i 0 < v := (lower_cut hs v).1.1 i hi

private theorem lower_le_of_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hj : lower ys v ≤ i) (hi : i < ys.length) : v ≤ ys.getD i 0 :=
  (lower_cut hs v).1.2 i hj hi

private theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hb := lower_lt_of_lt hs a h
  have ha := lower_le_of_ge hs b (Nat.le_refl _)
    (Nat.lt_of_lt_of_le h (lower_le_length hs a))
  omega

private theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  have hle : lower ys v ≤ ys.length := lower_le_length hs v
  have htake : (ys.take (lower ys v)).filter (fun x => decide (x < v)) = ys.take (lower ys v) := by
    rw [List.filter_eq_self]
    intro x hx
    rw [List.mem_take_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_take]
    have hiys : i < ys.length := by omega
    have : ys.getD i 0 < v := lower_lt_of_lt hs v (Nat.lt_of_lt_of_le hi (Nat.min_le_left _ _))
    rwa [getD_eq_getElem hiys] at this
  have hdrop : (ys.drop (lower ys v)).filter (fun x => decide (x < v)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_drop]
    have hiys : lower ys v + i < ys.length := by
      have hlen : i < (ys.drop (lower ys v)).length := hi
      rw [List.length_drop] at hlen
      omega
    intro hlt
    have hge := lower_le_of_ge hs v (Nat.le_add_right _ _) hiys
    rw [getD_eq_getElem hiys] at hge
    omega
  have hsplit := (List.take_append_drop (lower ys v) ys).symm
  calc
    lower ys v = (ys.take (lower ys v)).length := by
      rw [List.length_take]; simp [Nat.min_eq_left hle]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v)) ++
          (ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [hdrop, List.append_nil]
    _ = ((ys.take (lower ys v) ++ ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [List.filter_append]
    _ = (ys.filter (fun x => decide (x < v))).length := by rw [← hsplit]




private theorem slice_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    slice ys a b = ys.filter (fun y => (decide (a ≤ y) && decide (y < b))) := by
  unfold slice
  by_cases hab : a ≤ b
  · rw [drop_take_eq_take_drop ys (lower ys a) (lower ys b) (lower_mono hs hab),
      lower_eq_filter_lt_length hs a, lower_eq_filter_lt_length hs b,
      take_filter_prefix hs b, filter_lt_prefix_filter_lt hs hab, List.drop_left]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz, List.take_zero]
    symm
    apply List.filter_eq_nil_iff.mpr
    intro y hy
    simp only [decide_eq_true_eq, Bool.and_eq_true]
    intro hay
    omega




private theorem filter_member_cons_of_ordered {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} {rs : Ranges}
    (hb : ∀ p ∈ rs, b ≤ p.1) (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1)) :
    ys.filter (fun y => member ((a, b) :: rs) y) =
      ys.filter (fun y => (decide (a ≤ y) && decide (y < b))) ++ ys.filter (fun y => member rs y) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hsx : ∀ y ∈ xs, x ≤ y := fun y hy => List.rel_of_pairwise_cons hs hy
    have hrec := ih hs.tail
    have hrec' : xs.filter (fun y => (decide (a ≤ y) && decide (y < b)) || member rs y) =
        xs.filter (fun y => (decide (a ≤ y) && decide (y < b))) ++ xs.filter (fun y => member rs y) := by
      simpa [member_cons] using hrec
    by_cases hq : member rs x = true
    · have hxb : b ≤ x := by
        unfold member at hq
        rw [List.any_eq_true] at hq
        rcases hq with ⟨p, hpm, hpred⟩
        have hbp := hb p hpm
        simp only [decide_eq_true_eq, Bool.and_eq_true] at hpred
        omega
      have hxnotp : (decide (a ≤ x) && decide (x < b)) = false := by
        simp [Bool.and_eq_true, Nat.not_lt.mpr hxb]
      have htailp : xs.filter (fun y => (decide (a ≤ y) && decide (y < b))) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro y hy
        simp only [decide_eq_true_eq, Bool.and_eq_true]
        intro hay
        have hxy := hsx y hy
        omega
      simp [member_cons, hxnotp, hq, hrec', htailp]
    · by_cases hp : (decide (a ≤ x) && decide (x < b)) = true
      · simp [member_cons, hp, hq, hrec']
      · simp [member_cons, hp, hq, hrec']

private theorem filter_member_eq_flatMap {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {rs : Ranges} (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1))
    (hrs_wf : ∀ p ∈ rs, p.1 ≤ p.2) :
    ys.filter (fun y => member rs y) =
      rs.flatMap (fun (a, b) => ys.filter (fun y => (decide (a ≤ y) && decide (y < b)))) := by
  induction rs with
  | nil => simp [member]
  | cons p rs ih =>
    obtain ⟨a, b⟩ := p
    simp only [List.flatMap_cons]
    have hb : ∀ q ∈ rs, b ≤ q.1 := fun q hq => (List.pairwise_cons.mp hrs).1 q hq
    have hrs' := (List.pairwise_cons.mp hrs).2
    have hrs_wf' : ∀ q ∈ rs, q.1 ≤ q.2 :=
      fun q hq => hrs_wf q (List.mem_cons_of_mem _ hq)
    rw [filter_member_cons_of_ordered hs hb hrs', ih hrs' hrs_wf']

private theorem seek_eq_filter_member {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {rs : Ranges} (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1))
    (hrs_wf : ∀ p ∈ rs, p.1 ≤ p.2) :
    rs.flatMap (fun (a, b) => slice ys a b) = ys.filter (fun y => member rs y) := by
  rw [filter_member_eq_flatMap hs hrs hrs_wf]
  congr 1
  funext p
  obtain ⟨a, b⟩ := p
  exact slice_eq_filter hs a b

private theorem orderedProbe_of_spec {s : Search}
    (hspec : SpansSpec s) (hord : SpansOrdered s) : orderedProbe s := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  have ⟨hrs, hwf⟩ := hord u t x
  unfold seek
  rw [seek_eq_filter_member hs hrs hwf]
  apply List.filter_congr
  intro y hy
  have h := hspec u t x y (valid_lt hv hy)
  by_cases hm : member (s.spans u t x) y = true <;>
    by_cases ht : s.test t x y = true <;> simp [hm, ht] at h ⊢

-- Annulus: the predicate is |x-y| ∈ (t, 2*t+1]; its spans are the two
-- disjoint half-open intervals on either side of x.

private theorem annulus_spec : SpansSpec search := by
  intro u t x y hyu
  simp only [search, member_append, member_optional_iff, Bool.or_eq_true]
  constructor
  · intro h
    rcases h with ⟨h1, h2⟩ | ⟨h1, h2⟩
    · have hdy : x - y + (y - x) = x - y := by omega
      simp only [Bool.and_eq_true, decide_eq_true_eq, hdy]; omega
    · have hdy : x - y + (y - x) = y - x := by omega
      simp only [Bool.and_eq_true, decide_eq_true_eq, hdy]; omega
  · intro ht
    simp only [Bool.and_eq_true, decide_eq_true_eq] at ht
    rcases ht with ⟨hgt, hle⟩
    by_cases hxy : y ≤ x
    · left
      have hdy : x - y + (y - x) = x - y := by omega
      rw [hdy] at hgt hle
      constructor <;> omega
    · right
      have hdy : x - y + (y - x) = y - x := by omega
      rw [hdy] at hgt hle
      constructor <;> omega

private theorem annulus_ordered : SpansOrdered search := by
  intro u t x
  simp only [search]
  exact optional_append_ordered (x - (2 * t + 1)) (x - t) (x + t + 1) (x + 2 * t + 2) u (by omega)

theorem sound_OrderedProbe : Annulus.OrderedProbe.Goal :=
  orderedProbe_of_spec annulus_spec annulus_ordered

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Annulus_OrderedProbe
