import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
def SpansSpec (s : Search) : Prop :=
  ∀ u t x y, y < u → (member (s.spans u t x) y ↔ s.test t x y = true)

def SpansOrdered (s : Search) : Prop :=
  ∀ u t x, (s.spans u t x).Pairwise (fun p q => p.2 ≤ q.1) ∧
    ∀ p ∈ s.spans u t x, p.1 ≤ p.2

theorem member_cons {a b : Nat} {rs : Ranges} {y : Nat} :
    member ((a, b) :: rs) y = (decide (a ≤ y && y < b) || member rs y) := by
  simp [member]

theorem filter_member_cons_of_ordered {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} {rs : Ranges}
    (hb : ∀ p ∈ rs, b ≤ p.1) :
    ys.filter (fun y => member ((a, b) :: rs) y) =
      ys.filter (fun y => decide (a ≤ y && y < b)) ++ ys.filter (fun y => member rs y) := by
  induction ys with
  | nil => simp [member]
  | cons y ys ih =>
    have hfilter := ih hs.tail
    have htailfilter :
        ys.filter (fun z => (decide (a ≤ z && z < b)) || member rs z) =
          ys.filter (fun z => member ((a, b) :: rs) z) := by
      apply List.filter_congr
      intro z hz
      rw [member_cons]
    have hq_b : member rs y = true → b ≤ y := by
      intro hm
      simp only [member, List.any_eq_true] at hm
      rcases hm with ⟨p, hpm, hp⟩
      have hbp := hb p hpm
      simp only [decide_eq_true_eq, Bool.and_eq_true] at hp
      omega
    simp only [member_cons, List.filter_cons]
    by_cases hq : member rs y = true
    · have hby : b ≤ y := hq_b hq
      have hp_y : (decide (a ≤ y && y < b)) = false := by
        have hnlt : ¬ y < b := Nat.not_lt_of_ge hby
        simp [hnlt, hby]
      have hp_tail : ys.filter (fun z => decide (a ≤ z && z < b)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro z hz
        intro h
        simp only [decide_eq_true_eq, Bool.and_eq_true] at h
        have hyz : y ≤ z := List.rel_of_pairwise_cons hs hz
        omega
      rw [htailfilter, hfilter, hp_tail]
      simp [hp_y, hq, hby]
    · have hqf : member rs y = false := by
        cases hmy : member rs y <;> simp_all
      by_cases hp : (decide (a ≤ y && y < b)) = true
      · have hpProp : a ≤ y ∧ y < b := by
          simpa only [decide_eq_true_eq, Bool.and_eq_true] using hp
        rw [htailfilter, hfilter]
        simp [hpProp, hqf]
      · have hpProp : ¬ (a ≤ y ∧ y < b) := by
          intro h
          apply hp
          simp [h]
        rw [htailfilter, hfilter]
        simp [hpProp, hqf]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_0819af34d6
