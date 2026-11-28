import TinylambOpt.ResearchProofs.SharedPairs.Pair_e1ea1a7f73
import TinylambOpt.ResearchProofs.SharedPairs.Pair_836d081d7e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `AdjacentBucket.IntegralSum` — Subtraction on a stored prefix-sum column yields the
  right payload sum.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_IntegralSum
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e1ea1a7f73.V1 (filter_lt_prefix_filter_lt searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_836d081d7e.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec filter_member_cons_of_ordered filter_member_eq_flatMap getD_eq_getElem getD_toArray inR lt_min_iff_of_ltu member_append member_cons member_lower_bound member_opt_iff opt_append_ordered opt_eq opt_ordered optional_eq_opt sum_flatMap_nat take_sum_split valid_lt valid_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket
open TinylambOpt.ResearchGoals.Compression.Wire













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
    have hi' : i < lower ys v := by simpa [Nat.min_eq_left hle] using hi
    simp only [decide_eq_true_eq, List.getElem_take]
    have hiys : i < ys.length := by omega
    have hlt : ys.getD i 0 < v := lower_lt_of_lt hs v hi'
    rwa [getD_eq_getElem hiys] at hlt
  have hdrop : (ys.drop (lower ys v)).filter (fun x => decide (x < v)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_drop]
    have hiys : lower ys v + i < ys.length := by
      have hlen : i < (ys.drop (lower ys v)).length := by simpa using hi
      rw [List.length_drop] at hlen
      omega
    intro hlt
    have hge := lower_le_of_ge hs v (Nat.le_add_right _ _) hiys
    rw [getD_eq_getElem hiys] at hge
    omega
  have hsplit := (List.take_append_drop (lower ys v) ys).symm
  calc
    lower ys v = (ys.take (lower ys v)).length := by
      rw [List.length_take]
      simp [Nat.min_eq_left hle]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v)) ++
          (ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [hdrop, List.append_nil]
    _ = ((ys.take (lower ys v) ++ ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [List.filter_append]
    _ = (ys.filter (fun x => decide (x < v))).length := by rw [← hsplit]





private theorem slice_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    slice ys a b = ys.filter (fun y => inR a b y) := by
  unfold slice
  by_cases hab : a ≤ b
  · rw [drop_take_eq_take_drop ys (lower ys a) (lower ys b) (lower_mono hs hab),
      lower_eq_filter_lt_length hs a, lower_eq_filter_lt_length hs b,
      take_filter_prefix hs b, filter_lt_prefix_filter_lt hs hab, List.drop_left]
    simp [inR]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz, List.take_zero]
    symm
    apply List.filter_eq_nil_iff.mpr
    intro y hy
    simp only [inR, decide_eq_true_eq, Bool.and_eq_true]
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



private theorem slice_sum {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    (slice ys a b).sum = sumAt ys (lower ys b) - sumAt ys (lower ys a) := by
  unfold slice sumAt
  by_cases hab : a ≤ b
  · have hmono := lower_mono hs hab
    have hsplit := take_sum_split ys (lower ys a) (lower ys b) hmono
    omega
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz, List.take_zero, List.sum_nil]
    have hsplit := take_sum_split ys (lower ys b) (lower ys a) hmono
    omega

private theorem total_eq_seek_sum {s : Search} {u t x : Nat} {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) :
    total s u t x ys = (seek s u t x ys).sum := by
  unfold total seek
  rw [sum_flatMap_nat]
  congr 1
  apply List.map_congr_left
  intro p hp
  obtain ⟨a, b⟩ := p
  simp [slice_sum hs]







private theorem seek_eq_filter_member {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {rs : Ranges} (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1))
    (hrs_wf : ∀ p ∈ rs, p.1 ≤ p.2) :
    rs.flatMap (fun (a, b) => slice ys a b) = ys.filter (fun y => member rs y) := by
  rw [filter_member_eq_flatMap hs hrs hrs_wf]
  congr 1
  funext p
  obtain ⟨a, b⟩ := p
  exact slice_eq_filter hs a b

private theorem integralSum_of_spec {s : Search}
    (hspec : SpansSpec s) (hord : SpansOrdered s) : integralSum s := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  rw [total_eq_seek_sum hs]
  unfold seek
  obtain ⟨hrs, hwf⟩ := hord u t x
  rw [seek_eq_filter_member hs hrs hwf]
  congr 1
  apply List.filter_congr
  intro y hy
  by_cases hm : member (s.spans u t x) y
  · have ht := (hspec u t x y (valid_lt hv hy)).mp hm
    simp [hm, ht]
  · have ht : s.test t x y ≠ true := by
      intro ht
      exact hm ((hspec u t x y (valid_lt hv hy)).mpr ht)
    simp [hm, ht]






/-! For `AdjacentBucket`, the left bucket is `[a, a+w)` with `a = (x/w)*w`.
The two stored intervals are exactly the buckets `[a-w, a)` and
`[a+w, a+2*w)`, clipped to `[0,u)`. -/
private theorem spec : SpansSpec search := by
  intro u t x y hyu
  let w := t + 1
  let q := x / w
  let a := q * w
  have hw : 0 < w := by omega
  have hs : search.spans u t x = optional (a - w) (min u a) ++
      optional (a + w) (min u (a + 2 * w)) := by
    simp [search, a, q, w]
  have ht : search.test t x y = true ↔
      ((q + 1 == y / w) || (y / w + 1 == q)) = true := by
    simp [search, q, w]
  rw [hs, ht]
  rw [member_append]
  simp only [Bool.or_eq_true]
  have hmin1 : y < min u a ↔ y < a := lt_min_iff_of_ltu hyu
  have hmin2 : y < min u (a + 2 * w) ↔ y < a + 2 * w := lt_min_iff_of_ltu hyu
  constructor
  · intro h
    rcases h with h | h
    · have h' := member_opt_iff.mp h
      have hlo : a - w ≤ y := h'.1
      have hhi : y < a := hmin1.mp h'.2
      have hqpos : 0 < q := by
        by_cases hqz : q = 0
        · have ha0 : a = 0 := by simp [a, hqz]
          omega
        · exact Nat.pos_of_ne_zero hqz
      have hsub : (q - 1) * w = a - w := by
        simp [a, Nat.sub_mul]
      have hge : q - 1 ≤ y / w := by
        rw [Nat.le_div_iff_mul_le hw, hsub]
        exact hlo
      have hlt : y / w < q := by
        rw [Nat.div_lt_iff_lt_mul hw]
        simpa [a] using hhi
      have hyq : y / w + 1 = q := by omega
      right
      simp [beq_iff_eq, hyq]
    · have h' := member_opt_iff.mp h
      have hlo : a + w ≤ y := h'.1
      have hhi : y < a + 2 * w := hmin2.mp h'.2
      have hge : q + 1 ≤ y / w := by
        rw [Nat.le_div_iff_mul_le hw]
        simpa [a, Nat.succ_mul] using hlo
      have hlt : y / w < q + 2 := by
        rw [Nat.div_lt_iff_lt_mul hw]
        simpa [a, Nat.add_mul] using hhi
      have hyq : q + 1 = y / w := by omega
      left
      simp [beq_iff_eq, hyq]
  · intro ht'
    simp only [Bool.or_eq_true, beq_iff_eq] at ht'
    rcases ht' with ht' | ht'
    · right
      rw [optional_eq_opt, member_opt_iff]
      constructor
      · have hmul : (y / w) * w ≤ y := Nat.div_mul_le_self y w
        rw [← ht'] at hmul
        rw [Nat.succ_mul] at hmul
        simpa [a] using hmul
      · have hybound : y < (y / w) * w + w := Nat.lt_div_mul_add hw
        rw [← ht'] at hybound
        have hbound : (q + 1) * w + w = a + 2 * w := by
          simp [a, Nat.succ_mul, Nat.two_mul, Nat.add_assoc]
        rw [hbound] at hybound
        exact hmin2.mpr hybound
    · left
      rw [optional_eq_opt, member_opt_iff]
      have hqpos : 0 < q := by
        rw [← ht']
        exact Nat.succ_pos _
      have hyq : y / w = q - 1 := by omega
      constructor
      · have hsub : (q - 1) * w = a - w := by
          simp [a, Nat.sub_mul]
        rw [← hsub, ← hyq]
        exact Nat.div_mul_le_self y w
      · have hybound : y < (y / w) * w + w := Nat.lt_div_mul_add hw
        rw [hyq] at hybound
        have hadd : (q - 1) * w + w = a := by
          calc
            (q - 1) * w + w = (q - 1) * w + 1 * w := by rw [Nat.one_mul]
            _ = ((q - 1) + 1) * w := (Nat.add_mul (q - 1) 1 w).symm
            _ = q * w := by rw [Nat.sub_add_cancel (by omega : 1 ≤ q)]
            _ = a := rfl
        rw [hadd] at hybound
        exact hmin1.mpr hybound

private theorem ordered : SpansOrdered search := by
  intro u t x
  simp only [search]
  rw [optional_eq_opt, optional_eq_opt]
  exact opt_append_ordered (x / (t + 1) * (t + 1) - (t + 1))
    (x / (t + 1) * (t + 1))
    (x / (t + 1) * (t + 1) + (t + 1))
    (x / (t + 1) * (t + 1) + 2 * (t + 1)) u (by omega)

theorem sound_IntegralSum :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket.IntegralSum.Goal :=
  integralSum_of_spec spec ordered


end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_AdjacentBucket_IntegralSum
