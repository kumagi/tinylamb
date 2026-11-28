import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_45e419a8db
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V6 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut arr_getD countP_partition countP_zipIdx_aux deleted_count_eq getD_eq_getElem range_filter_shift zipIdx_filter_length_aux)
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
      have heq : lo = hi := by simp at hf; omega
      subst hi
      simp only [searchBound]
      exact ⟨⟨hbelow, habove⟩, ⟨Nat.le_refl _, Nat.le_refl _⟩⟩
  | succ fuel ih =>
      by_cases hge : lo ≥ hi
      · have heq : lo = hi := by omega
        subst hi
        rw [searchBound]
        simp only [if_pos (Nat.le_refl lo)]
        exact ⟨⟨hbelow, habove⟩, ⟨Nat.le_refl _, Nat.le_refl _⟩⟩
      · have hlt : lo < hi := by omega
        let mid := (lo + hi) / 2
        have hml : lo ≤ mid := by omega
        have hmh : mid < hi := by omega
        have hmid : mid < xs.size := by omega
        have hmidlen : mid < xs.toList.length := by simpa using hmid
        have hval : xs[mid]?.getD 0 = xs.toList.getD mid 0 := arr_getD xs mid
        have hpow : 2 ^ (fuel + 1) = 2 * 2 ^ fuel := by rw [Nat.pow_succ]; omega
        rw [searchBound]
        simp only [hge, ↓reduceIte]
        rw [hval]
        by_cases hv : xs.toList.getD mid 0 < v
        · rw [if_pos hv]
          have hbelow' : ∀ j, j < mid + 1 → xs.toList.getD j 0 < v := by
            intro j hj
            by_cases hjmid : j = mid
            · subst j; exact hv
            · have hjlt : j < mid := by omega
              have hjlen : j < xs.toList.length := by omega
              by_cases hjlo : j < lo
              · exact hbelow j hjlo
              · have hrel : xs.toList.getD j 0 ≤ xs.toList.getD mid 0 := by
                  have hpair := hs.rel_getElem_of_lt hjlen hmidlen hjlt
                  rw [← getD_eq_getElem hjlen, ← getD_eq_getElem hmidlen] at hpair
                  exact hpair
                omega
          have hf' : hi - (mid + 1) < 2 ^ fuel := by
            rw [hpow] at hf
            omega
          obtain ⟨hc, hlb, hub⟩ := ih (mid + 1) hi (by omega) (by omega) hf' hbelow' habove
          exact ⟨hc, Nat.le_trans (Nat.le_trans hml (Nat.le_succ mid)) hlb, hub⟩
        · rw [if_neg hv]
          have habove' : ∀ j, mid ≤ j → j < xs.toList.length → v ≤ xs.toList.getD j 0 := by
            intro j hj hjlen
            by_cases hjmid : j = mid
            · subst j; omega
            · have hmj : mid < j := by omega
              by_cases hjhi : hi ≤ j
              · exact habove j hjhi hjlen
              · have hrel : xs.toList.getD mid 0 ≤ xs.toList.getD j 0 := by
                  have hpair := hs.rel_getElem_of_lt hmidlen hjlen hmj
                  rw [← getD_eq_getElem hmidlen, ← getD_eq_getElem hjlen] at hpair
                  exact hpair
                omega
          have hf' : mid - lo < 2 ^ fuel := by
            rw [hpow] at hf
            omega
          obtain ⟨hc, hlb, hub⟩ := ih lo mid (by omega) (by omega) hf' hbelow habove'
          exact ⟨hc, hlb, Nat.le_trans hub (Nat.le_of_lt hmh)⟩

theorem width_pow_bound (n : Nat) : n < 2 ^ (width n + 1) := by
  unfold width
  by_cases h : n == 0
  · have hn : n = 0 := by simpa using h
    subst n
    simp
  · have hne : n ≠ 0 := by intro hz; simp [hz] at h
    simp [h]
    have hlt : n < 2 ^ (n.log2 + 1) := (Nat.log2_lt hne).mp (Nat.lt_succ_self _)
    have hp : 2 ^ (n.log2 + 1 + 1) = 2 * 2 ^ (n.log2 + 1) := by rw [Nat.pow_succ]; omega
    rw [hp]
    omega

theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) ∧ lower ys v ≤ ys.length := by
  unfold lower
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    simpa using width_pow_bound ys.length
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by simp) hf
    (by intro j hj; omega)
    (by intro j hj hjlen
        have hjl : j < ys.length := by simpa using hjlen
        omega)
    (by simpa using hs)
  simpa [arr_getD] using h

theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  let i := lower ys v
  have hcut : Cut ys v i := by simpa [i] using (lower_cut hs v).1
  have hle : i ≤ ys.length := by simpa [i] using (lower_cut hs v).2
  have htake : (ys.take i).filter (fun x => decide (x < v)) = ys.take i := by
    apply List.filter_eq_self.mpr
    intro x hx
    rw [List.mem_take_iff_getElem] at hx
    rcases hx with ⟨j, hj, rfl⟩
    simp only [decide_eq_true_eq]
    have hji : j < i := by omega
    have hjys : j < ys.length := by omega
    have hlt : ys.getD j 0 < v := hcut.1 j hji
    rwa [getD_eq_getElem hjys] at hlt
  have hdrop : (ys.drop i).filter (fun x => decide (x < v)) = [] := by
    apply List.filter_eq_nil_iff.mpr
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨j, hj, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_drop]
    intro hlt
    have hjlen : i + j < ys.length := by
      have ht : j < (ys.drop i).length := hj
      rw [List.length_drop] at ht
      omega
    have hge : v ≤ ys.getD (i + j) 0 := hcut.2 (i + j) (Nat.le_add_right _ _) hjlen
    rw [getD_eq_getElem hjlen] at hge
    omega
  have hsplit := (List.take_append_drop i ys).symm
  calc
    i = (ys.take i).length := by rw [List.length_take]; simp [Nat.min_eq_left hle]
    _ = ((ys.take i).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = ((ys.take i).filter (fun x => decide (x < v)) ++
          (ys.drop i).filter (fun x => decide (x < v))).length := by rw [hdrop, List.append_nil]
    _ = ((ys.take i ++ ys.drop i).filter (fun x => decide (x < v))).length := by rw [List.filter_append]
    _ = (ys.filter (fun x => decide (x < v))).length := by
        exact congrArg (fun l : List Nat => (l.filter (fun x => decide (x < v))).length) hsplit.symm

theorem lower_interval {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) :
    lower ys b - lower ys a = (ys.filter (fun y => decide (a ≤ y && y < b))).length := by
  rw [lower_eq_filter_lt_length hs b, lower_eq_filter_lt_length hs a]
  have hsplit := filter_lt_prefix_filter_lt hs (ys := ys) hab
  rw [hsplit, List.length_append]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_45e419a8db
