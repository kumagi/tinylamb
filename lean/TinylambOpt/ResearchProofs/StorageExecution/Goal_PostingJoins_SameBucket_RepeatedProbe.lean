import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0e7b517384

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `SameBucket.RepeatedProbe` — Cache one interval query per distinct left key when
  aggregating without output expansion.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_RepeatedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0e7b517384.V1 (sum_map_add_nat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (eraseDups_nodup filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (count_cons_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut drop_take_eq_take_drop getD_eq_getElem getD_toArray optional_none optional_some searchBound_cut sum_map_filter_ne_count sum_map_perm sum_zero_map take_filter_prefix valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.SameBucket








private theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn : n = 0 := by simpa using h
    subst hn
    simp
  · have hne : n ≠ 0 := by intro hz; simp [hz] at h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) :=
      (Nat.log2_lt hne).mp (Nat.lt_succ_self _)
    have hpow : (2 : Nat) ^ (n.log2 + 1 + 1) = 2 * 2 ^ (n.log2 + 1) := by
      rw [Nat.pow_succ]; omega
    rw [hpow]
    omega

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
    slice ys a b = ys.filter (fun y => decide (a ≤ y && y < b)) := by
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

private theorem slice_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    (slice ys a b).length = lower ys b - lower ys a := by
  unfold slice
  rw [List.length_take, List.length_drop]
  have hla := lower_le_length hs a
  have hlb := lower_le_length hs b
  by_cases hab : a ≤ b
  · have hmono := lower_mono hs hab
    rw [Nat.min_eq_left (by omega : lower ys b - lower ys a ≤ ys.length - lower ys a)]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz]
    simp





private theorem sum_indicator_nodup {α : Type} [DecidableEq α] (xs : List α)
    (hnd : xs.Nodup) (a : α) (v : Nat) (ha : a ∈ xs) :
    (xs.map (fun x => if x = a then v else 0)).sum = v := by
  induction xs with
  | nil => simp at ha
  | cons b bs ih =>
    have hnd' := List.nodup_cons.mp hnd
    by_cases hba : b = a
    · subst b
      have hz := sum_zero_map bs (fun x => if x = a then v else 0)
        (fun x hx => by
          have hxa : x ≠ a := by
            intro heq
            subst x
            exact hnd'.1 hx
          simp [hxa])
      simp [hz]
    · have hba' : a ≠ b := Ne.symm hba
      have hmem : a ∈ bs := by simpa [hba'] using ha
      simp [hba, hba', ih hnd'.2 hmem]



private theorem sum_map_eraseDups_count_mul {α : Type} [DecidableEq α] [LawfulBEq α]
    (xs : List α) (f : α → Nat) :
    (xs.eraseDups.map (fun x => xs.count x * f x)).sum = (xs.map f).sum := by
  let P : Nat → Prop := fun n => ∀ xs : List α, xs.length = n →
      (xs.eraseDups.map (fun x => xs.count x * f x)).sum = (xs.map f).sum
  have hP : ∀ n, P n := by
    intro n
    refine Nat.strongRecOn n ?_
    intro n ih xs hlen
    cases xs with
    | nil => simp
    | cons a xs =>
        let ys := xs.filter (fun b => ! b == a)
        have hylen : ys.length < n := by
          dsimp [ys]
          rw [← hlen, List.length_cons]
          have hle := List.length_filter_le (fun b => ! b == a) xs
          omega
        have ihys := ih ys.length hylen ys rfl
        have hcount : ∀ x ∈ ys.eraseDups, (a :: xs).count x = ys.count x := by
          intro x hx
          have hxys : x ∈ ys := List.mem_eraseDups.mp hx
          have hxmem := List.mem_filter.mp hxys
          have hxne : x ≠ a := by
            intro hxa
            subst x
            simp at hxmem
          have hp : (fun b : α => ! b == a) x = true := by
            simp [beq_iff_eq, hxne]
          calc
            (a :: xs).count x = xs.count x := List.count_cons_of_ne (Ne.symm hxne)
            _ = ys.count x := (List.count_filter (p := fun b : α => ! b == a) (a := x) (l := xs) hp).symm
        have hmap : ((ys.eraseDups).map (fun x => (a :: xs).count x * f x)).sum =
            ((ys.eraseDups).map (fun x => ys.count x * f x)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro x hx
          rw [hcount x hx]
        have hfilter := sum_map_filter_ne_count xs a f
        rw [List.eraseDups_cons]
        change ((a :: ys.eraseDups).map (fun x => (a :: xs).count x * f x)).sum =
          ((a :: xs).map f).sum
        simp only [List.map_cons, List.sum_cons]
        rw [List.count_cons_self]
        change ((xs.count a + 1) * f a + ((ys.eraseDups).map (fun x => (a :: xs).count x * f x)).sum) = _
        rw [hmap, ihys, hfilter]
        change (xs.count a + 1) * f a + (ys.map f).sum =
          f a + (xs.count a * f a + (ys.map f).sum)
        rw [Nat.add_mul, Nat.one_mul]
        omega
  exact hP xs.length xs rfl

/-! ## The goal: one bucket-interval query per distinct left key, weighted by multiplicity. -/

theorem sound_RepeatedProbe : SameBucket.RepeatedProbe.Goal := by
  intro u t xs ys hv
  have hs : ys.Pairwise (· ≤ ·) := valid_pairwise hv
  have hw : 0 < t + 1 := by omega
  have hfan : ∀ x, fan search u t x ys = (ys.filter (search.test t x)).length := by
    intro x
    let a := x / (t + 1) * (t + 1)
    unfold fan
    dsimp [search]
    change ((optional a (min u (a + t + 1))).map
        (fun (p : Nat × Nat) => lower ys p.2 - lower ys p.1)).sum = _
    by_cases h : a < min u (a + t + 1)
    · rw [optional_some h]
      simp only [List.map_cons, List.sum_cons, List.map_nil, List.sum_nil, Nat.add_zero]
      rw [← slice_length hs a (min u (a + t + 1)),
          slice_eq_filter hs a (min u (a + t + 1))]
      apply congrArg List.length
      apply List.filter_congr
      intro y hy
      have hyu : y < u := valid_lt hv hy
      apply Bool.eq_iff_iff.mpr
      simp only [search, decide_eq_true_eq, Bool.and_eq_true, beq_iff_eq]
      constructor
      · rintro ⟨hay, hyb⟩
        have hylt : y < a + (t + 1) := Nat.lt_of_lt_of_le hyb (Nat.min_le_right _ _)
        have hhi : y < (x / (t + 1) + 1) * (t + 1) := by
          rw [Nat.add_mul, Nat.one_mul]
          simpa [a] using hylt
        have hydiv : y / (t + 1) = x / (t + 1) :=
          Nat.div_eq_of_lt_le (by simpa [a] using hay) hhi
        exact hydiv.symm
      · intro heq
        have hay : a ≤ y := by
          dsimp [a]
          rw [heq]
          exact Nat.div_mul_le_self y (t + 1)
        have hylt : y < (x / (t + 1) + 1) * (t + 1) := by
          rw [← Nat.div_lt_iff_lt_mul hw]
          rw [heq]
          omega
        have hylt' : y < a + (t + 1) := by
          rw [Nat.add_mul, Nat.one_mul] at hylt
          simpa [a] using hylt
        exact ⟨hay, (Nat.lt_min).2 ⟨hyu, hylt'⟩⟩
    · rw [optional_none h]
      simp only [List.map_nil, List.sum_nil]
      have hnil : ys.filter (search.test t x) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy
        have hyu : y < u := valid_lt hv hy
        simp only [search, beq_iff_eq]
        intro heq
        have hay : a ≤ y := by
          dsimp [a]
          rw [heq]
          exact Nat.div_mul_le_self y (t + 1)
        have hylt : y < (x / (t + 1) + 1) * (t + 1) := by
          rw [← Nat.div_lt_iff_lt_mul hw]
          rw [heq]
          omega
        have hylt' : y < a + (t + 1) := by
          rw [Nat.add_mul, Nat.one_mul] at hylt
          simpa [a] using hylt
        exact h (Nat.lt_of_le_of_lt hay ((Nat.lt_min).2 ⟨hyu, hylt'⟩))
      exact (congrArg List.length hnil).symm
  simp only [hfan]
  rw [List.length_flatMap]
  exact sum_map_eraseDups_count_mul xs (fun x => (ys.filter (search.test t x)).length)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_SameBucket_RepeatedProbe
