import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_a6593ed023
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem map_sum_mul_left (xs : List Int) (n : Nat) (f : Int → Nat) :
    (xs.map (fun a => n * f a)).sum = n * (xs.map f).sum := by
  induction xs with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons, ih, Nat.mul_add]

theorem countP_replicate_flatten (a : Int) (x : Series) (n : Nat) :
    ((List.replicate n x).flatten).countP (a < ·) = n * x.countP (a < ·) := by
  induction n with
  | zero => simp
  | succ n ih =>
      simp [List.replicate_succ, List.countP_append, ih, Nat.succ_mul]
      omega

theorem nodup_eraseDups (l : List Int) : l.eraseDups.Nodup := by
  let motive : Nat → Prop := fun n => ∀ l : List Int, l.length = n → l.eraseDups.Nodup
  have H : motive l.length := by
    apply Nat.strongRecOn
    intro n ih l hlen
    cases l with
    | nil => simp
    | cons a as =>
        rw [List.eraseDups_cons]
        apply List.nodup_cons.mpr
        constructor
        · intro ha
          have hfa : a ∈ as.filter (fun b => !b == a) := List.mem_eraseDups.mp ha
          simp at hfa
        · have hle : (as.filter (fun b => !b == a)).length ≤ as.length :=
            List.length_filter_le (fun b => !b == a) as
          have hlt : (as.filter (fun b => !b == a)).length < n := by
            simp at hlen
            omega
          exact ih _ hlt _ rfl
  exact H l rfl

theorem trichotomy_count (a : Int) (xs : Series) :
    xs.countP (a < ·) + xs.countP (· < a) + xs.count a = xs.length := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
      simp only [List.countP_cons, List.count_cons, List.length_cons]
      by_cases hab : a < b
      · have hba : ¬ b < a := by omega
        have hne : (b == a) = false := by
          simp
          omega
        simp [hab, hba, hne]
        omega
      · by_cases hba : b < a
        · have hne : (b == a) = false := by
            simp
            omega
          simp [hab, hba, hne]
          omega
        · have heq : b = a := by omega
          subst b
          simp
          omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_a6593ed023
