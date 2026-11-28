import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd549e9783.V1 (fuel_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt opt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut cut_unique div_eq_iff_in_bucket filter_length_ge_succ_of_sorted_lt filter_prefix getD_eq_getElem)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem searchBound_cut {xs : Array Nat} (v fuel lo hi : Nat)
    (hlo : lo ≤ hi) (hhi : hi ≤ xs.size) (hf : hi - lo < 2 ^ fuel)
    (hbelow : ∀ j, j < lo → xs.toList.getD j 0 < v)
    (habove : ∀ j, hi ≤ j → j < xs.toList.length → v ≤ xs.toList.getD j 0)
    (hs : xs.toList.Pairwise (· ≤ ·)) :
    Cut xs.toList v (searchBound xs v fuel lo hi) ∧
      lo ≤ searchBound xs v fuel lo hi ∧ searchBound xs v fuel lo hi ≤ hi := by
  induction fuel generalizing lo hi with
  | zero =>
      simp at hf
      have heq : lo = hi := by omega
      subst hi
      simp only [searchBound]
      exact ⟨⟨hbelow, fun j hj hjlen => habove j (by omega) hjlen⟩,
        Nat.le_refl lo, Nat.le_refl lo⟩
  | succ fuel ih =>
      by_cases hge : lo ≥ hi
      · have heq : lo = hi := by omega
        subst hi
        simp only [searchBound, hge, ↓reduceIte]
        exact ⟨⟨hbelow, fun j hj hjlen => habove j (by omega) hjlen⟩,
          trivial, trivial⟩
      · have hlt : lo < hi := by omega
        let mid := (lo + hi) / 2
        have hml : lo ≤ mid := by omega
        have hmh : mid < hi := by omega
        have hmid : mid < xs.size := Nat.lt_of_lt_of_le hmh hhi
        have hmidlen : mid < xs.toList.length := by simpa using hmid
        have hval : xs[mid]?.getD 0 = xs[mid] := by
          rw [Array.getElem?_eq_getElem hmid, Option.getD_some]
        have hlistval : xs.toList.getD mid 0 = xs[mid] := by
          rw [← getD_toArray xs.toList mid, Array.getElem?_eq_getElem hmid, Option.getD_some]
        rw [searchBound]
        simp only [hge, ↓reduceIte]
        change Cut xs.toList v
            (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
              else searchBound xs v fuel lo mid) ∧
          lo ≤ (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
            else searchBound xs v fuel lo mid) ∧
          (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
            else searchBound xs v fuel lo mid) ≤ hi
        rw [hval]
        by_cases hv : xs[mid] < v
        · rw [if_pos hv]
          have hbelow' : ∀ j, j < mid + 1 → xs.toList.getD j 0 < v := by
            intro j hj
            by_cases heq : j = mid
            · subst j
              rw [hlistval]
              exact hv
            · have hjm : j < mid := by omega
              have hjlen : j < xs.toList.length := by
                simpa using (by omega : j < xs.size)
              have hrel : xs.toList.getD j 0 ≤ xs.toList.getD mid 0 := by
                rw [getD_eq_getElem hjlen, getD_eq_getElem hmidlen]
                exact hs.rel_getElem_of_lt hjlen hmidlen hjm
              rw [hlistval] at hrel
              by_cases hjlo : j < lo
              · exact hbelow j hjlo
              · omega
          have hf2 : hi - lo < 2 * 2 ^ fuel := by
            simpa [Nat.pow_succ, Nat.mul_comm] using hf
          have hf' : hi - (mid + 1) < 2 ^ fuel := by omega
          clear hf
          have hres := ih (mid + 1) hi (by omega) (by omega) hf' hbelow' habove
          obtain ⟨hc, hlb, hub⟩ := hres
          exact ⟨hc, by omega, hub⟩
        · rw [if_neg hv]
          have habove' : ∀ j, mid ≤ j → j < xs.toList.length → v ≤ xs.toList.getD j 0 := by
            intro j hj hjlen
            by_cases heq : j = mid
            · subst j
              rw [hlistval]
              omega
            · have hmj : mid < j := by omega
              have hrel : xs.toList.getD mid 0 ≤ xs.toList.getD j 0 := by
                rw [getD_eq_getElem hmidlen, getD_eq_getElem hjlen]
                exact hs.rel_getElem_of_lt hmidlen hjlen hmj
              rw [hlistval] at hrel
              by_cases hjhi : hi ≤ j
              · exact habove j hjhi hjlen
              · omega
          have hf2 : hi - lo < 2 * 2 ^ fuel := by
            simpa [Nat.pow_succ, Nat.mul_comm] using hf
          have hf' : mid - lo < 2 ^ fuel := by omega
          clear hf
          have hres := ih lo mid hml (by omega) hf' hbelow habove'
          obtain ⟨hc, hlb, hub⟩ := hres
          exact ⟨hc, hlb, by omega⟩

theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) ∧ lower ys v ≤ ys.length := by
  unfold lower
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    have := fuel_bound ys.length
    simpa using this
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by simp) hf
    (by intro j hj; omega)
    (by
      intro j hj hjlen
      have hj' : j < ys.length := by simpa using hjlen
      omega)
    (by simpa using hs)
  simpa [getD_toArray] using h

theorem lower_le_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v ≤ ys.length := (lower_cut hs v).2

theorem lower_lt_of_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : i < lower ys v) : ys.getD i 0 < v := (lower_cut hs v).1.1 i hi

theorem lower_le_of_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hj : lower ys v ≤ i) (hi : i < ys.length) : v ≤ ys.getD i 0 :=
  (lower_cut hs v).1.2 i hj hi

theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hba : lower ys b < lower ys a := h
  have hb_lt := lower_lt_of_lt hs a hba
  have hb_len : lower ys b < ys.length :=
    Nat.lt_of_lt_of_le hba (lower_le_length hs a)
  have hb_ge := lower_le_of_ge hs b (Nat.le_refl _) hb_len
  omega

theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  let p : Nat → Bool := fun x => decide (x < v)
  have hcut : Cut ys v (ys.filter p).length := by
    constructor
    · intro j hj
      obtain ⟨l, hl, hjl, hp⟩ := filter_prefix p ys j hj
      have hjys : j < ys.length := Nat.lt_of_le_of_lt hjl hl
      have hrel : ys.getD j 0 ≤ ys.getD l 0 := by
        by_cases hjl_eq : j = l
        · subst l
          exact Nat.le_refl _
        · have hjlt : j < l := by omega
          rw [getD_eq_getElem hjys, getD_eq_getElem hl]
          exact hs.rel_getElem_of_lt hjys hl hjlt
      have hval : ys[l]'hl < v := by simpa [p] using hp
      rw [getD_eq_getElem hl] at hrel
      omega
    · intro j hj hjl
      by_cases hvle : v ≤ ys.getD j 0
      · exact hvle
      · exfalso
        have hylt : ys.getD j 0 < v := by omega
        have hjv : ys[j]'hjl < v := by
          rw [← getD_eq_getElem hjl]
          exact hylt
        have hjfilter := filter_length_ge_succ_of_sorted_lt hs v hjl hjv
        change (ys.filter (fun x => decide (x < v))).length ≤ j at hj
        omega
  exact cut_unique (lower_le_length hs v) (List.length_filter_le p ys) (lower_cut hs v).1 hcut

theorem slice_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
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
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_4008cb0e14
