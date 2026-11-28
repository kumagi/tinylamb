
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2d899ea9b2

namespace V1
def nnCount : List (Option Int) → Nat
  | [] => 0
  | none :: xs => nnCount xs
  | some _ :: xs => nnCount xs + 1

def nnSum : List (Option Int) → Int
  | [] => 0
  | none :: xs => nnSum xs
  | some v :: xs => v + nnSum xs

def sumStep (a v : Option Int) : Option Int :=
  match a, v with
  | none, y => y
  | x, none => x
  | some a, some b => some (a + b)

theorem cons_append_perm_h2 {α : Type} (a : α) : ∀ (l₁ l₂ : List α),
    (a :: (l₁ ++ l₂)).Perm (l₁ ++ (a :: l₂))
  | [], l₂ => by simp
  | b :: l₁, l₂ =>
      (List.Perm.swap a b (l₁ ++ l₂)).symm.trans ((cons_append_perm_h2 a l₁ l₂).cons b)

theorem split_filter_perm_h2 {β : Type} (p q : β → Bool) (rows : List β)
    (hd : ∀ r ∈ rows, ¬(p r = true ∧ q r = true)) :
    (rows.filter fun r => p r || q r).Perm ((rows.filter p) ++ (rows.filter q)) := by
  induction rows with
  | nil => simp
  | cons r rows ih =>
      have ih' := ih (by intro z hz; exact hd z (by simp [hz]))
      by_cases hp : p r
      · by_cases hq : q r
        · exact False.elim (hd r (by simp) ⟨hp, hq⟩)
        · simpa [hp, hq] using ih'.cons r
      · by_cases hq : q r
        · simpa [hp, hq] using (ih'.cons r).trans (cons_append_perm_h2 r (rows.filter p) (rows.filter q))
        · simpa [hp, hq] using ih'

theorem beq_int_comm_h5 (a b : Int) : (a == b) = (b == a) := by
  apply Bool.eq_iff_iff.mpr
  constructor
  · intro h
    have : a = b := by simpa using h
    simp [this]
  · intro h
    have : b = a := by simpa using h
    simp [this]

theorem filterMap_none_nil {α β : Type} : ∀ xs : List α,
    xs.filterMap (fun _ => (none : Option β)) = []
  | [] => rfl
  | a :: xs => by simp [filterMap_none_nil xs]

theorem nnSum_eq_zero_of_nnCount_eq_zero {xs : List (Option Int)}
    (h : nnCount xs = 0) : nnSum xs = 0 := by
  induction xs with
  | nil => simp [nnSum]
  | cons x xs ih =>
      cases x with
      | none => simpa [nnCount, nnSum] using ih h
      | some v => simp [nnCount] at h

theorem sumOptListAux (acc : Option Int) (xs : List (Option Int)) :
    xs.foldl sumStep acc =
      match acc with
      | none => if nnCount xs = 0 then none else some (nnSum xs)
      | some a => if nnCount xs = 0 then some a else some (a + nnSum xs) := by
  induction xs generalizing acc with
  | nil => cases acc <;> simp [nnCount, nnSum]
  | cons x xs ih =>
      cases acc with
      | none =>
          cases x with
          | none =>
              change xs.foldl sumStep none = (if nnCount xs = 0 then none else some (nnSum xs))
              exact ih (acc := none)
          | some v =>
              simp [sumStep, nnCount, nnSum]
              rw [ih (acc := some v)]
              by_cases h : nnCount xs = 0
              · rw [nnSum_eq_zero_of_nnCount_eq_zero h]
                simp [h]
              · simp [h]
      | some a =>
          cases x with
          | none =>
              change xs.foldl sumStep (some a) =
                (if nnCount xs = 0 then some a else some (a + nnSum xs))
              exact ih (acc := some a)
          | some v =>
              simp [sumStep, nnCount, nnSum]
              rw [ih (acc := some (a + v))]
              by_cases h : nnCount xs = 0
              · rw [nnSum_eq_zero_of_nnCount_eq_zero h]
                simp [h]
              · simp [h]
                omega

theorem nnCount_eq_length (xs : List (Option Int)) :
    nnCount xs = (xs.filterMap id).length := by
  induction xs with
  | nil => simp [nnCount]
  | cons x xs ih => cases x <;> simp [nnCount, ih]

theorem nnSum_eq_sum (xs : List (Option Int)) :
    nnSum xs = (xs.map fun v => v.getD 0).sum := by
  induction xs with
  | nil => simp [nnSum]
  | cons x xs ih => cases x <;> simp [nnSum, ih]

theorem if_beq_zero_eq (n : Nat) (x : Int) :
    (if (n == 0) = true then (none : Option Int) else some x) = (if n = 0 then none else some x) := by
  by_cases hn : n = 0 <;> simp [hn]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2d899ea9b2
