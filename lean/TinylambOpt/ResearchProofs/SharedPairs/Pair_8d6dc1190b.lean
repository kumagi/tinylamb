import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
def Cut (ys : List Nat) (v i : Nat) : Prop :=
  i ≤ ys.length ∧
  (∀ j, j < i → ys.getD j 0 < v) ∧
  (∀ j, i ≤ j → j < ys.length → v ≤ ys.getD j 0)

def opt (a b : Nat) : Ranges :=
  TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b

theorem array_mono {xs : Array Nat} (hs : xs.toList.Pairwise (· ≤ ·))
    {i j : Nat} (hi : i < xs.size) (hj : j < xs.size) (hij : i < j) :
    xs[i]?.getD 0 ≤ xs[j]?.getD 0 := by
  rw [← Array.getElem?_toList (xs := xs) (i := i),
    ← Array.getElem?_toList (xs := xs) (i := j)]
  have hi' : i < xs.toList.length := by simpa using hi
  have hj' : j < xs.toList.length := by simpa using hj
  have hrel : xs.toList[i] ≤ xs.toList[j] := hs.rel_getElem_of_lt hi' hj' hij
  simpa [List.getD, List.getElem?_eq_getElem hi', List.getElem?_eq_getElem hj'] using hrel

theorem searchBound_cut {xs : Array Nat} (v fuel lo hi : Nat)
    (hlo : lo ≤ hi) (hhi : hi ≤ xs.size) (hf : hi - lo < 2 ^ fuel)
    (hbelow : ∀ j, j < lo → xs[j]?.getD 0 < v)
    (habove : ∀ j, hi ≤ j → j < xs.size → v ≤ xs[j]?.getD 0)
    (hs : xs.toList.Pairwise (· ≤ ·)) :
    Cut xs.toList v (searchBound xs v fuel lo hi) ∧
      lo ≤ searchBound xs v fuel lo hi ∧ searchBound xs v fuel lo hi ≤ hi := by
  induction fuel generalizing lo hi with
  | zero =>
      have heq : lo = hi := by omega
      subst hi
      simp [searchBound]
      refine ⟨by simpa using hhi, ?_, ?_⟩
      · intro j hj
        simpa [List.getD, Array.getElem?_toList] using hbelow j hj
      · intro j hj hjlen
        simpa [List.getD, Array.getElem?_toList] using habove j hj (by simpa using hjlen)
  | succ fuel ih =>
      by_cases hge : lo ≥ hi
      · have heq : lo = hi := by omega
        subst hi
        simp [searchBound]
        refine ⟨by simpa using hhi, ?_, ?_⟩
        · intro j hj
          simpa [List.getD, Array.getElem?_toList] using hbelow j hj
        · intro j hj hjlen
          simpa [List.getD, Array.getElem?_toList] using habove j hj (by simpa using hjlen)
      · have hlt : lo < hi := by omega
        let mid := (lo + hi) / 2
        have hml : lo ≤ mid := by omega
        have hmh : mid < hi := by omega
        have hmid : mid < xs.size := by omega
        rw [searchBound]
        simp only [hge, ↓reduceIte]
        by_cases hv : xs[mid]?.getD 0 < v
        · rw [if_pos hv]
          have hbelow' : ∀ j, j < mid + 1 → xs[j]?.getD 0 < v := by
            intro j hj
            by_cases hjmid : j = mid
            · subst j
              exact hv
            · have hjlt : j < mid := by omega
              by_cases hjlo : j < lo
              · exact hbelow j hjlo
              · have hjltSize : j < xs.size := by omega
                have hmono := array_mono hs hjltSize hmid hjlt
                omega
          have hf' : hi - (mid + 1) < 2 ^ fuel := by
            have hp : 2 ^ (fuel + 1) = 2 * 2 ^ fuel := by
              rw [Nat.pow_succ, Nat.mul_comm]
            rw [hp] at hf
            omega
          have hres := ih (mid + 1) hi (by omega) (by omega) hf' hbelow' habove
          obtain ⟨hc, hlb, hub⟩ := hres
          refine ⟨hc, ?_, hub⟩
          exact Nat.le_trans hml (Nat.le_trans (Nat.le_succ mid) hlb)
        · rw [if_neg hv]
          have habove' : ∀ j, mid ≤ j → j < xs.size → v ≤ xs[j]?.getD 0 := by
            intro j hj hjlen
            by_cases hjmid : j = mid
            · subst j
              omega
            · have hmj : mid < j := by omega
              by_cases hjhi : hi ≤ j
              · exact habove j hjhi hjlen
              · have hmono := array_mono hs hmid hjlen hmj
                omega
          have hf' : mid - lo < 2 ^ fuel := by
            have hp : 2 ^ (fuel + 1) = 2 * 2 ^ fuel := by
              rw [Nat.pow_succ, Nat.mul_comm]
            rw [hp] at hf
            omega
          have hres := ih lo mid hml (by omega) hf' hbelow habove'
          obtain ⟨hc, hlb, hub⟩ := hres
          refine ⟨hc, hlb, ?_⟩
          exact Nat.le_trans hub (Nat.le_of_lt hmh)

theorem filter_count_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v ((ys.filter (fun y => decide (y < v))).length) := by
  induction ys with
  | nil => simp [Cut]
  | cons a tl ih =>
      have hs' : tl.Pairwise (· ≤ ·) := hs.tail
      have hcut := ih hs'
      by_cases ha : a < v
      · simp only [List.filter_cons, decide_eq_true_eq, ha, ↓reduceIte, List.length_cons]
        have hfl : (tl.filter (fun y => decide (y < v))).length ≤ tl.length :=
          List.length_filter_le _ _
        refine ⟨?_, ?_, ?_⟩
        · simpa [List.length_cons, Nat.add_comm] using (Nat.add_le_add_right hfl 1)
        · intro j hj
          cases j with
          | zero => simpa using ha
          | succ j =>
            have hj' : j < (tl.filter (fun y => decide (y < v))).length := by omega
            simpa using hcut.2.1 j hj'
        · intro j hj hjlen
          cases j with
          | zero => omega
          | succ j =>
            have hj' : j < tl.length := by simpa using hjlen
            have hge : (tl.filter (fun y => decide (y < v))).length ≤ j := by omega
            simpa using hcut.2.2 j hge hj'
      · have hgeav : v ≤ a := by omega
        have hnil : tl.filter (fun y => decide (y < v)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hay : a ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp only [List.filter_cons, decide_eq_true_eq, ha, ↓reduceIte, hnil, List.length_nil, Nat.zero_add]
        refine ⟨by omega, ?_, ?_⟩
        · intro j hj
          omega
        · intro j hj hjlen
          cases j with
          | zero => simpa using hgeav
          | succ j =>
            have hj' : j < tl.length := by simpa using hjlen
            have hge : (tl.filter (fun y => decide (y < v))).length ≤ j := by
              simpa [hnil]
            simpa using hcut.2.2 j hge hj'

theorem cut_unique {ys : List Nat} {v i k : Nat}
    (hi : Cut ys v i) (hk : Cut ys v k) : i = k := by
  have hil := hi.1
  have hkl := hk.1
  apply Nat.le_antisymm
  · apply Nat.le_of_not_gt
    intro hki
    have hl := hi.2.1 k hki
    have hg := hk.2.2 k (Nat.le_refl _) (by omega)
    omega
  · apply Nat.le_of_not_gt
    intro hik
    have hl := hk.2.1 i hik
    have hg := hi.2.2 i (Nat.le_refl _) (by omega)
    omega

theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun y => decide (y < b)) =
      ys.filter (fun y => decide (y < a)) ++
        ys.filter (fun y => decide (a ≤ y && y < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs']
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnil : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hax, hnil, ih hs']
        · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq, Bool.and_eq_true]
            intro hay
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
