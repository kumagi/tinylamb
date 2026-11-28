import TinylambOpt.ResearchProofs.SharedPairs.Pair_6bbfd35884
import TinylambOpt.ResearchGoals.EngineBoundaries.JoinStatistics

/-!
Join summaries and statistics must retain the multiplicity or bounds that the SQL
planner derives from them.

Proved

- `PromoteKey` — Tracking an additional exact hot key should never loosen this
  two-sided bound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_PromoteKey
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


theorem promote : PromoteKey.Goal := by
  intro hot a b k
  by_cases hk : k ∈ hot
  · have hm : matched hot a b = matched (k :: hot) a b := by
      simpa [matched] using matched_cons_mem hot a b k hk
    have htA : tailKeys (k :: hot) a = tailKeys hot a := by
      simpa [tailKeys] using tailKeys_cons_mem hot a k hk
    have htB : tailKeys (k :: hot) b = tailKeys hot b := by
      simpa [tailKeys] using tailKeys_cons_mem hot b k hk
    unfold upper
    rw [← hm, htA, htB]
    exact Nat.le_refl _
  · let A : Keys := tailKeys hot a
    let B : Keys := tailKeys hot b
    let A' : Keys := tailKeys (k :: hot) a
    let B' : Keys := tailKeys (k :: hot) b
    have hA' : A' = A.filter (fun x => !x == k) := by
      dsimp [A', A]
      simpa [tailKeys] using tailKeys_cons_not_mem hot a k hk
    have hB' : B' = B.filter (fun x => !x == k) := by
      dsimp [B', B]
      simpa [tailKeys] using tailKeys_cons_not_mem hot b k hk
    have hcountA : A.count k = a.count k := by
      dsimp [A]
      simpa [tailKeys, hk] using sum_tailKeys_count hot a k
    have hcountB : B.count k = b.count k := by
      dsimp [B]
      simpa [tailKeys, hk] using sum_tailKeys_count hot b k
    have hlenA : A'.length + a.count k = A.length := by
      rw [hA', ← hcountA]
      exact filter_not_count_length A k
    have hlenB : B'.length + b.count k = B.length := by
      rw [hB', ← hcountB]
      exact filter_not_count_length B k
    have hcapA' : cap A' ≤ cap A := by
      rw [hA']
      simpa [cap] using cap_filter_le A (fun x => !x == k)
    have hcapB' : cap B' ≤ cap B := by
      rw [hB']
      simpa [cap] using cap_filter_le B (fun x => !x == k)
    have hM : matched (k :: hot) a b = matched hot a b + a.count k * b.count k := by
      simpa [matched] using matched_cons_not_mem hot a b k hk
    have hdcapB : b.count k ≤ cap B := by
      rw [← hcountB]
      exact count_le_cap B k
    have hccapA : a.count k ≤ cap A := by
      rw [← hcountA]
      exact count_le_cap A k
    have hN1 : A'.length * cap B' + a.count k * b.count k ≤ A.length * cap B := by
      have h1 : A'.length * cap B' ≤ A'.length * cap B := Nat.mul_le_mul_left _ hcapB'
      have h2 : a.count k * b.count k ≤ a.count k * cap B := Nat.mul_le_mul_left _ hdcapB
      have h3 : A'.length * cap B + a.count k * cap B = A.length * cap B := by
        rw [← Nat.add_mul, hlenA]
      omega
    have hN2 : B'.length * cap A' + a.count k * b.count k ≤ B.length * cap A := by
      have h1 : B'.length * cap A' ≤ B'.length * cap A := Nat.mul_le_mul_left _ hcapA'
      have h2 : a.count k * b.count k ≤ cap A * b.count k := Nat.mul_le_mul_right _ hccapA
      have h3 : B'.length * cap A + cap A * b.count k = B.length * cap A := by
        rw [Nat.mul_comm (cap A) (b.count k), ← Nat.add_mul, hlenB]
      omega
    have hleA' : residualBound A' B' ≤ A'.length * cap B' := by
      unfold residualBound
      exact Nat.min_le_left _ _
    have hleB' : residualBound A' B' ≤ B'.length * cap A' := by
      unfold residualBound
      exact Nat.min_le_right _ _
    have hRB1 : residualBound A' B' + a.count k * b.count k ≤ A.length * cap B := by omega
    have hRB2 : residualBound A' B' + a.count k * b.count k ≤ B.length * cap A := by omega
    have hminbound : residualBound A' B' + a.count k * b.count k ≤ residualBound A B := by
      exact (Nat.le_min).2 ⟨hRB1, hRB2⟩
    unfold upper
    dsimp [A, B, A', B'] at hM hminbound ⊢
    rw [hM]
    omega

end TinylambOpt.ResearchProofs.EngineBoundaries.Goal_JoinStatistics_PromoteKey
