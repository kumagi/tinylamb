import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
def rsum (n : Nat) (f : Nat → Int) : Int := ((List.range n).map f).sum

theorem sum_map_congr {α} (l : List α) (f g : α → Int)
    (h : ∀ x ∈ l, f x = g x) : (l.map f).sum = (l.map g).sum := by
  induction l with
  | nil => rfl
  | cons a l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [h a (by simp), ih (fun x hx => h x (by simp [hx]))]

theorem sum_add {α} (l : List α) (f g : α → Int) :
    (l.map (fun x => f x + g x)).sum = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih, Int.add_assoc, Int.add_left_comm]

theorem sum_mul_right {α} (l : List α) (f : α → Int) (c : Int) :
    (l.map (fun x => f x * c)).sum = (l.map f).sum * c := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih, Int.add_mul]

theorem sum_mul_left {α} (l : List α) (c : Int) (f : α → Int) :
    (l.map (fun x => c * f x)).sum = c * (l.map f).sum := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih, Int.mul_add]

theorem sum_zero {α} (l : List α) : (l.map (fun _ => (0 : Int))).sum = 0 := by
  induction l with
  | nil => rfl
  | cons a l ih => simp [ih]

theorem sum_swap {α β} (l : List α) (l' : List β) (F : α → β → Int) :
    (l.map (fun a => (l'.map (fun b => F a b)).sum)).sum =
      (l'.map (fun b => (l.map (fun a => F a b)).sum)).sum := by
  induction l with
  | nil =>
      simp only [List.map_nil, List.sum_nil]
      exact (sum_zero l').symm
  | cons a l ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih, sum_add]

theorem rsum_succ (n : Nat) (f : Nat → Int) :
    rsum (n+1) f = rsum n f + f n := by
  simp [rsum, List.range_succ, List.sum_append]

theorem rsum_congr (n : Nat) {f g : Nat → Int}
    (h : ∀ i, i < n → f i = g i) : rsum n f = rsum n g := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ, rsum_succ, ih (fun i hi => h i (Nat.lt_succ_of_lt hi)),
        h n (Nat.lt_succ_self n)]

theorem rsum_const_mul (n : Nat) (c : Int) (f : Nat → Int) :
    rsum n (fun i => c * f i) = c * rsum n f := by
  exact sum_mul_left (List.range n) c f

theorem rsum_mul_const (n : Nat) (f : Nat → Int) (c : Int) :
    rsum n (fun i => f i * c) = rsum n f * c := by
  exact sum_mul_right (List.range n) f c

theorem rsum_comm (n m : Nat) (f : Nat → Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i j)) =
      rsum m (fun j => rsum n (fun i => f i j)) := by
  exact sum_swap (List.range n) (List.range m) f

theorem rsum_swap34 (n : Nat) (f : Nat → Nat → Nat → Nat → Int) :
    rsum n (fun i => rsum n (fun j => rsum n (fun k => rsum n (fun l => f i j k l)))) =
      rsum n (fun i => rsum n (fun j => rsum n (fun l => rsum n (fun k => f i j k l)))) := by
  apply rsum_congr
  intro i hi
  apply rsum_congr
  intro j hj
  exact rsum_comm n n (fun k l => f i j k l)

theorem rsum_prod3 (n m k : Nat) (f g h : Nat → Int) :
    rsum n (fun i => rsum m (fun j => rsum k (fun l => f i * g j * h l))) =
      rsum n f * rsum m g * rsum k h := by
  calc
    rsum n (fun i => rsum m (fun j => rsum k (fun l => f i * g j * h l)))
        = rsum n (fun i => rsum m (fun j => (f i * g j) * rsum k h)) := by
            apply rsum_congr; intro i hi
            apply rsum_congr; intro j hj
            rw [rsum_const_mul]
    _ = rsum n (fun i => (rsum m (fun j => f i * g j)) * rsum k h) := by
            apply rsum_congr; intro i hi
            rw [rsum_mul_const]
    _ = rsum n (fun i => (f i * rsum m g) * rsum k h) := by
            apply rsum_congr; intro i hi
            rw [rsum_const_mul]
    _ = rsum n (fun i => f i * rsum m g) * rsum k h := rsum_mul_const n _ _
    _ = (rsum n f * rsum m g) * rsum k h := by rw [rsum_mul_const]

theorem rsum_nonneg (n : Nat) (f : Nat → Int)
    (h : ∀ i, i < n → 0 ≤ f i) : 0 ≤ rsum n f := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ]
      have hn := h n (Nat.lt_succ_self n)
      have hi := ih (fun i hi => h i (Nat.lt_succ_of_lt hi))
      omega

theorem rsum_pos_iff (n : Nat) (f : Nat → Int)
    (h : ∀ i, i < n → 0 ≤ f i) :
    0 < rsum n f ↔ ∃ i, i < n ∧ 0 < f i := by
  induction n with
  | zero => simp [rsum]
  | succ n ih =>
      rw [rsum_succ]
      have htail := ih (fun i hi => h i (Nat.lt_succ_of_lt hi))
      constructor
      · intro hp
        have hnon := h n (Nat.lt_succ_self n)
        by_cases hn : 0 < f n
        · exact ⟨n, Nat.lt_succ_self n, hn⟩
        · have hz : f n = 0 := by omega
          have hp' : 0 < rsum n f := by simpa [hz] using hp
          rcases htail.mp hp' with ⟨i, hi, hfi⟩
          exact ⟨i, Nat.lt_succ_of_lt hi, hfi⟩
      · rintro ⟨i, hi, hfi⟩
        have hlast := h n (Nat.lt_succ_self n)
        have hr := rsum_nonneg n f (fun j hj => h j (Nat.lt_succ_of_lt hj))
        rcases Nat.lt_succ_iff_lt_or_eq.mp hi with hi | rfl
        · have hp := htail.mpr ⟨i, hi, hfi⟩
          omega
        · omega

theorem int_mul_pos_of_nonneg {a b : Int} (ha : 0 ≤ a) (hb : 0 ≤ b) :
    0 < a * b ↔ 0 < a ∧ 0 < b := by
  constructor
  · intro h
    by_cases hza : a = 0
    · simp [hza] at h
    · by_cases hzb : b = 0
      · simp [hzb] at h
      · exact ⟨by omega, by omega⟩
  · rintro ⟨ha', hb'⟩
    by_cases hza : a = 0
    · simp [hza] at ha'
    · by_cases hzb : b = 0
      · simp [hzb] at hb'
      · exact Int.mul_pos ha' hb'

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3e3dee0efe
