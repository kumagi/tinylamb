import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.Atlas.Goal_TiePairs_Multiplicity

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_af59fc0c04
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
def riseNat (x : Series) : Nat := (pairs x).countP rising

def tieNat (x : Series) : Nat := (pairs x).countP (fun p => p.1 == p.2)

theorem pairs_cons (a : Int) (xs : Series) :
    pairs (a :: xs) = xs.map (fun b => (a, b)) ++ pairs xs := by
  simp only [pairs, List.zipIdx_cons', List.flatMap_cons, List.flatMap_map,
    List.drop_succ_cons, List.drop_zero]
  rfl

theorem countP_map_comp {α β : Type} (P : β → Bool) (g : α → β) (xs : List α) :
    (xs.map g).countP P = xs.countP (fun x => P (g x)) := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      by_cases h : P (g x) = true <;> simp [h, ih]

theorem riseNat_cons (a : Int) (xs : Series) :
    riseNat (a :: xs) = riseNat xs + xs.countP (fun b => a < b) := by
  unfold riseNat
  rw [pairs_cons, List.countP_append, countP_map_comp]
  simp only [rising]
  omega

theorem beq_comm_int (a b : Int) : (a == b) = (b == a) := by
  apply Bool.eq_iff_iff.mpr
  simpa only [beq_iff_eq] using eq_comm

theorem tieNat_cons (a : Int) (xs : Series) :
    tieNat (a :: xs) = tieNat xs + xs.count a := by
  unfold tieNat
  rw [pairs_cons, List.countP_append, countP_map_comp]
  have hc : xs.countP (fun b => a == b) = xs.count a := by
    rw [List.count_eq_countP]
    congr 1
    funext b
    exact beq_comm_int a b
  rw [hc]
  omega

theorem trichotomy_count (a : Int) (xs : Series) :
    xs.countP (fun b => a < b) + xs.countP (fun b => b < a) + xs.count a = xs.length := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
      simp only [List.countP_cons, List.count_cons, List.length_cons]
      by_cases hab : a < b
      · have hba : ¬ b < a := by omega
        have hne : b ≠ a := by omega
        simp [hab, hba, hne]
        omega
      · by_cases hba : b < a
        · have hne : b ≠ a := by omega
          simp [hab, hba, hne]
          omega
        · have heq : b = a := by omega
          subst b
          simp
          omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_af59fc0c04
