import TinylambOpt.ResearchProofs.SharedPairs.Pair_6bbfd35884
import TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

/-!
Join summaries and statistics must retain the multiplicity or bounds that the SQL
planner derives from them.

Proved

- `EmptyCertificate` — Semijoin pruning can drop residuals when the *certified* upper
  bound is zero.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_EmptyCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6bbfd35884.V1 (cap_filter_le contained_len_le_fanout count_eq_sum_boole count_le_cap fanout_cons_right fanout_le_len_cap_left fanout_le_len_cap_right fanout_le_residualBound filter_not_count_length le_max_getD le_sum_of_mem matched_cons_not_mem max_getD_le nodup_add_point nodup_sum_eq_of_mem nodup_sum_update sum_map_add sum_map_count_cons_eq_of_ne sum_map_eraseP_of_mem sum_map_if_eq_zero_of_not_mem sum_map_zero sum_tailKeys_count tailKeys_cons_mem tailKeys_cons_not_mem)

open TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics
open TinylambOpt.ResearchGoals.SearchBounds (fanout)








private theorem eraseDups_nodup (l : List Nat) : l.eraseDups.Nodup := by
  match l with
  | [] => simp
  | x :: xs =>
      rw [List.eraseDups_cons]
      exact List.nodup_cons.mpr ⟨by simp, eraseDups_nodup (xs.filter (fun y => !y == x))⟩
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_of_le_of_lt (List.length_filter_le _ xs) (Nat.lt_succ_self _)




private theorem eraseDups_filter_erase_sum (l : List Nat) (k : Nat) (f : Nat → Nat) :
    ((l.filter (fun y => !y == k)).eraseDups.map f).sum =
      (l.eraseDups.map (fun y => if y = k then 0 else f y)).sum := by
  rw [sum_map_if_eq_zero_of_not_mem l.eraseDups k f]
  symm
  apply nodup_sum_eq_of_mem
  · exact (eraseDups_nodup l).filter _
  · exact eraseDups_nodup (l.filter (fun y => !y == k))
  · intro x
    simp [List.mem_filter]



private theorem matched_cons (hot a b : List Nat) (x : Nat) :
    (hot.eraseDups.map (fun k => (x :: a).count k * b.count k)).sum =
      (hot.eraseDups.map (fun k => a.count k * b.count k)).sum +
        if x ∈ hot then b.count x else 0 := by
  rw [nodup_sum_update hot.eraseDups (eraseDups_nodup hot) x a b]
  simp [List.mem_eraseDups]

private theorem matched_cons_mem (hot a b : List Nat) (k : Nat) (hk : k ∈ hot) :
    (hot.eraseDups.map (fun y => a.count y * b.count y)).sum =
      ((k :: hot).eraseDups.map (fun y => a.count y * b.count y)).sum := by
  apply nodup_sum_eq_of_mem
  · exact eraseDups_nodup hot
  · exact eraseDups_nodup (k :: hot)
  · intro x
    constructor
    · intro hx
      apply List.mem_eraseDups.mpr
      have hx' : x ∈ hot := List.mem_eraseDups.mp hx
      exact List.mem_cons_of_mem k hx'
    · intro hx
      apply List.mem_eraseDups.mpr
      have hx' : x ∈ k :: hot := List.mem_eraseDups.mp hx
      simp only [List.mem_cons] at hx'
      rcases hx' with rfl | hx'
      · exact hk
      · exact hx' 


private theorem split_heavy (hot a b : List Nat) :
    (a.map b.count).sum =
      (hot.eraseDups.map (fun k => a.count k * b.count k)).sum +
        ((a.filter (fun x => !hot.contains x)).map
          (fun x => (b.filter (fun y => !hot.contains y)).count x)).sum := by
  induction a with
  | nil =>
      simp only [List.map_nil, List.sum_nil, List.count_nil, Nat.zero_mul, List.filter_nil]
      clear b
      induction hot.eraseDups with
      | nil => rfl
      | cons k ks ih =>
          simpa using ih
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [matched_cons hot xs b x]
      by_cases hx : x ∈ hot
      · have htail : (x :: xs).filter (fun y => !hot.contains y) =
            xs.filter (fun y => !hot.contains y) := by
          simp [List.contains_eq_mem, hx]
        rw [htail]
        rw [ih]
        simp [hx]
        omega
      · have htail : (x :: xs).filter (fun y => !hot.contains y) =
            x :: xs.filter (fun y => !hot.contains y) := by
          simp [List.contains_eq_mem, hx]
        rw [htail]
        simp only [List.map_cons, List.sum_cons]
        rw [ih]
        have hcount : (b.filter (fun y => !hot.contains y)).count x = b.count x := by
          simpa [List.contains_eq_mem, hx] using sum_tailKeys_count hot b x
        rw [hcount]
        simp [hx]
        omega




private theorem eraseDups_sublist (l : List Nat) : List.Sublist l.eraseDups l := by
  match l with
  | [] => exact List.Sublist.refl []
  | x :: xs =>
      rw [List.eraseDups_cons]
      exact ((eraseDups_sublist (xs.filter (fun y => !y == x))).trans
        (List.filter_sublist (p := fun y => !y == x) (l := xs))).cons_cons x
termination_by l.length
decreasing_by
  simp_wf
  exact Nat.lt_of_le_of_lt (List.length_filter_le _ xs) (Nat.lt_succ_self _)


private theorem support_le_fanout (a b : List Nat) :
    (a.eraseDups.filter (b.contains ·)).length ≤ (a.map b.count).sum := by
  exact Nat.le_trans ((eraseDups_sublist a).filter (b.contains ·)).length_le
    (contained_len_le_fanout a b)









private theorem group_by (l : List Nat) (f : Nat → Nat) :
    (l.map f).sum = (l.eraseDups.map (fun k => l.count k * f k)).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      rw [List.eraseDups_cons]
      simp only [List.map_cons, List.sum_cons]
      rw [show ((xs.filter (fun y => !y == x)).eraseDups.map
            (fun k => (x :: xs).count k * f k)).sum =
            ((xs.filter (fun y => !y == x)).eraseDups.map
            (fun k => xs.count k * f k)).sum by
          apply sum_map_count_cons_eq_of_ne
          intro k hk
          have hkf : k ∈ xs.filter (fun y => !y == x) := List.mem_eraseDups.mp hk
          have hb : (!k == x) = true := (List.mem_filter.mp hkf).2
          intro hkx
          subst k
          simp at hb]
      rw [eraseDups_filter_erase_sum xs x (fun k => xs.count k * f k)]
      have hpoint := nodup_add_point xs.eraseDups (eraseDups_nodup xs) x (fun k => xs.count k * f k)
      rw [hpoint]
      rw [List.count_cons]
      by_cases hmem : x ∈ xs.eraseDups
      · have hxmem : x ∈ xs := List.mem_eraseDups.mp hmem
        have hcnt : 0 < xs.count x := by
          exact Nat.pos_of_ne_zero (by
            intro hz
            exact (List.count_eq_zero.mp hz) hxmem)
        simp [hmem]
        rw [Nat.add_mul]
        simp [Nat.one_mul]
        omega
      · have hxnot : x ∉ xs := by simpa using hmem
        have hcnt : xs.count x = 0 := List.count_eq_zero.mpr hxnot
        simp [hmem, hcnt]


theorem empty : EmptyCertificate.Goal := by
  intro hot a b hup
  apply List.length_eq_zero_iff.mp
  by_cases hzero : (a.filter (b.contains ·)).length = 0
  · exact hzero
  · have hpos : 0 < (a.filter (b.contains ·)).length := Nat.pos_of_ne_zero hzero
    obtain ⟨k, hkf⟩ := List.length_pos_iff_exists_mem.mp hpos
    have hka : k ∈ a := (List.mem_filter.mp hkf).1
    have hkb : b.contains k = true := (List.mem_filter.mp hkf).2
    have hkbin : k ∈ b := by
      have : decide (k ∈ b) = true := by simpa [List.contains_eq_mem] using hkb
      exact of_decide_eq_true this
    have hcap_pos : ∀ l : Keys, 0 < l.length → 0 < cap l := by
      intro l hl
      obtain ⟨x, hx⟩ := List.length_pos_iff_exists_mem.mp hl
      exact Nat.lt_of_lt_of_le (by simp [hx] : 1 ≤ l.count x) (count_le_cap l x)
    by_cases hkhot : k ∈ hot
    · have hca : 0 < a.count k := Nat.pos_of_ne_zero (by
        intro hz
        exact (List.count_eq_zero.mp hz) hka)
      have hcb : 0 < b.count k := Nat.pos_of_ne_zero (by
        intro hz
        exact (List.count_eq_zero.mp hz) hkbin)
      have hterm : 0 < a.count k * b.count k := Nat.mul_pos hca hcb
      have hkD : k ∈ hot.eraseDups := List.mem_eraseDups.mpr hkhot
      have hle : a.count k * b.count k ≤
          (hot.eraseDups.map (fun y => a.count y * b.count y)).sum :=
        le_sum_of_mem (List.mem_map.mpr ⟨k, hkD, rfl⟩)
      have hup' : (hot.eraseDups.map (fun y => a.count y * b.count y)).sum +
          residualBound (tailKeys hot a) (tailKeys hot b) = 0 := by
        simpa [upper, matched] using hup
      have hupos : 0 < upper hot a b := by
        unfold upper matched
        omega
      omega
    · have hkA : k ∈ tailKeys hot a := by simp [tailKeys, List.contains_eq_mem, hkhot, hka]
      have hkB : k ∈ tailKeys hot b := by simp [tailKeys, List.contains_eq_mem, hkhot, hkbin]
      have hApos : 0 < (tailKeys hot a).length := List.length_pos_of_mem hkA
      have hBpos : 0 < (tailKeys hot b).length := List.length_pos_of_mem hkB
      have hcapB : 0 < cap (tailKeys hot b) := hcap_pos _ hBpos
      have hcapA : 0 < cap (tailKeys hot a) := hcap_pos _ hApos
      have hm1 : 0 < (tailKeys hot a).length * cap (tailKeys hot b) := Nat.mul_pos hApos hcapB
      have hm2 : 0 < (tailKeys hot b).length * cap (tailKeys hot a) := Nat.mul_pos hBpos hcapA
      have hmin : 0 < residualBound (tailKeys hot a) (tailKeys hot b) := by
        unfold residualBound
        rcases Nat.le_total ((tailKeys hot a).length * cap (tailKeys hot b))
            ((tailKeys hot b).length * cap (tailKeys hot a)) with hle | hle
        · rw [Nat.min_eq_left hle]
          exact hm1
        · rw [Nat.min_eq_right hle]
          exact hm2
      have hupos : 0 < upper hot a b := by
        unfold upper
        omega
      omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_EmptyCertificate
