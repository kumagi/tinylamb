import TinylambOpt.ResearchGoals.JitKernels.DivergentWaves

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1d15010000
open TinylambOpt.ResearchGoals.JitKernels.DivergentWaves

namespace V1
theorem div_step (n w : Nat) (hw : 0 < w) : (n + w) / w = n / w + 1 := by
  rw [Nat.add_comm, Nat.add_div hw]
  rw [Nat.mod_self, Nat.div_self hw]
  have hlt : n % w < w := Nat.mod_lt n hw
  rw [if_neg (by omega)]
  omega

theorem map_range_split {α : Type} (f : Nat → α) :
    ∀ m : Nat, List.map f (List.range (m + 1)) =
      f 0 :: List.map (fun j => f (j + 1)) (List.range m) := by
  intro m
  induction m with
  | zero => rw [Nat.zero_add, List.range_one]; simp
  | succ m ih =>
      rw [List.range_succ, List.map_append, ih,
        List.range_succ, List.map_append, List.map_cons]
      simp

theorem map_range_eq_cons {α : Type} :
    ∀ (f g : Nat → α) (a : α), f 0 = a → (∀ j, f (j + 1) = g j) →
      ∀ m : Nat, List.map f (List.range (m + 1)) = a :: List.map g (List.range m) := by
  intro f g a h0 h1 m
  rw [map_range_split, h0]
  refine congrArg (a :: ·) (List.map_congr_left (fun j _ => ?_))
  exact h1 j

theorem waves_nil (w : Nat) (hw : 0 < w) : waves w [] = [] := by
  unfold waves
  rw [List.length_nil, Nat.div_eq_of_lt (by omega), List.range_zero, List.map_nil]

theorem waves_short (w : Nat) (xs : List Nat) (hw : 0 < w) (h1 : 0 < xs.length)
    (h2 : xs.length ≤ w) : waves w xs = [peak xs] := by
  unfold waves
  have hsub : xs.length + w - 1 = w + (xs.length - 1) := by omega
  rw [hsub, Nat.add_comm, div_step (xs.length - 1) w hw, Nat.div_eq_of_lt (by omega),
    Nat.zero_add, List.range_one]
  simp [List.drop_zero, List.take_of_length_le h2]

theorem waves_long (w : Nat) (xs : List Nat) (hw : 0 < w) (h : w < xs.length) :
    waves w xs = peak (xs.take w) :: waves w (xs.drop w) := by
  have hlen : (xs.drop w).length = xs.length - w := List.length_drop
  have hdiv : (xs.length + w - 1) / w = (xs.length - w + w - 1) / w + 1 := by
    have h1 : xs.length - w + w - 1 = xs.length - 1 := by omega
    rw [h1, show xs.length + w - 1 = xs.length - 1 + w by omega, div_step _ _ hw]
  unfold waves
  rw [hlen, hdiv, map_range_eq_cons
    (fun j => peak ((xs.drop (j * w)).take w))
    (fun j => peak (((xs.drop w).drop (j * w)).take w))
    (peak (xs.take w)) (by simp [List.drop_zero])
    (fun j => by
      rw [List.drop_drop,
        show (j + 1) * w = w + j * w by rw [Nat.add_mul, Nat.one_mul, Nat.add_comm]])]

theorem le_foldl_max :
    ∀ (as : List Nat) (init : Nat), init ≤ as.foldl max init := by
  intro as
  induction as with
  | nil => intro init; exact Nat.le_refl init
  | cons a as ih =>
      intro init
      show init ≤ as.foldl max (max init a)
      exact Nat.le_trans (Nat.le_max_left init a) (ih (max init a))

theorem mem_foldl_max :
    ∀ (as : List Nat) (init x : Nat), x ∈ as → x ≤ as.foldl max init := by
  intro as
  induction as with
  | nil => intro init x h; cases h
  | cons a as ih =>
      intro init x h
      show x ≤ as.foldl max (max init a)
      rw [List.mem_cons] at h
      cases h with
      | inl he =>
          rw [he]
          exact Nat.le_trans (Nat.le_max_right init a) (le_foldl_max as (max init a))
      | inr hx => exact ih (max init a) x hx

theorem peak_le_mem : ∀ (x : Nat) (xs : List Nat), x ∈ xs → x ≤ peak xs := by
  intro x xs h
  cases xs with
  | nil => cases h
  | cons a as =>
      rw [List.mem_cons] at h
      cases h with
      | inl he => rw [he]; exact le_foldl_max as a
      | inr hx => exact mem_foldl_max as a x hx

theorem foldlMaxLE :
    ∀ (as : List Nat) (init c : Nat), init ≤ c → (∀ x ∈ as, x ≤ c) → as.foldl max init ≤ c := by
  intro as
  induction as with
  | nil => intro init c h1 _; exact h1
  | cons b as ih =>
      intro init c h1 h2
      show as.foldl max (max init b) ≤ c
      exact ih (max init b) c (Nat.max_le.mpr ⟨h1, h2 b (by simp)⟩)
        (fun x hx => h2 x (by simp [hx]))

theorem peak_le_bound :
    ∀ (xs : List Nat) (c : Nat), (∀ x ∈ xs, x ≤ c) → peak xs ≤ c := by
  intro xs c h
  cases xs with
  | nil => exact Nat.zero_le c
  | cons a as =>
      show as.foldl max a ≤ c
      exact foldlMaxLE as a c (h a (by simp)) (fun x hx => h x (by simp [hx]))

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1d15010000
