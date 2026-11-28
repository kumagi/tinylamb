import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_52c2f7e545
open TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

namespace V1
theorem filter_filter_comm {α : Type} (l : List α) (p q : α → Bool) :
    (l.filter p).filter q = (l.filter q).filter p := by
  rw [List.filter_filter, List.filter_filter]
  apply List.filter_congr
  intro x hx
  cases hp : p x <;> cases hq : q x <;> simp [hp, hq, Bool.and_comm]

theorem count_filter_of_pred_true {α : Type} [BEq α] [LawfulBEq α]
    (xs : List α) (p : α → Bool) (x : α) (h : p x = true) :
    (xs.filter p).count x = xs.count x := by
  induction xs with
  | nil => simp
  | cons y ys ih =>
      by_cases hyx : y == x
      · have heq : y = x := beq_iff_eq.mp hyx
        have hpy : p y = true := by simp [heq, h]
        simp [List.count_cons, hpy, hyx, ih]
      · by_cases hpy : p y
        · simp [List.count_cons, hpy, hyx, ih]
        · simp [List.count_cons, hpy, hyx, ih]

theorem count_pair_le_fst : ∀ (rs : List (Nat × Nat)) a b,
    rs.count (a, b) ≤ (rs.map Prod.fst).count a
  | [], a, b => by simp
  | (c, d) :: rs, a, b => by
      by_cases hca : c == a
      · have heq : c = a := beq_iff_eq.mp hca
        have hrec := count_pair_le_fst rs a b
        by_cases hdb : d == b
        · have heq2 : d = b := beq_iff_eq.mp hdb
          simp [List.count_cons, heq, heq2]
          omega
        · have hne : d ≠ b := by
            intro hd
            exact hdb (by simp [hd])
          simp [List.count_cons, heq, hne]
          omega
      · have hne : c ≠ a := by
          intro hc
          exact hca (by simp [hc])
        simp [List.count_cons, hne]
        have hrec := count_pair_le_fst rs a b
        omega

theorem count_pair_le_snd : ∀ (rs : List (Nat × Nat)) a b,
    rs.count (a, b) ≤ (rs.map Prod.snd).count b
  | [], a, b => by simp
  | (c, d) :: rs, a, b => by
      by_cases hda : d == b
      · have heq : d = b := beq_iff_eq.mp hda
        have hrec := count_pair_le_snd rs a b
        by_cases hca : c == a
        · have heq2 : c = a := beq_iff_eq.mp hca
          simp [List.count_cons, heq, heq2]
          omega
        · have hne : c ≠ a := by
            intro hc
            exact hca (by simp [hc])
          simp [List.count_cons, heq, hne]
          omega
      · have hne : d ≠ b := by
          intro hd
          exact hda (by simp [hd])
        simp [List.count_cons, hne]
        have hrec := count_pair_le_snd rs a b
        omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_52c2f7e545
