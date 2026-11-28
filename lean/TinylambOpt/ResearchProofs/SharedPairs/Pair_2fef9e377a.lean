
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2fef9e377a

namespace V1
abbrev flag (n : Nat) : Nat := (n != 0).toNat

theorem foldl_add (ys : List Nat) (s : Nat) : ys.foldl (· + ·) s = s + ys.sum := by
  induction ys generalizing s with
  | nil => simp
  | cons y ys ih =>
    simp only [List.foldl_cons, List.sum_cons]
    rw [ih (s + y)]
    omega

theorem scanl_get (ys : List Nat) (i : Nat) (hi : i ≤ ys.length) :
    (ys.scanl (· + ·) 0)[i]? = some ((ys.take i).sum) := by
  rw [List.getElem?_scanl, if_pos hi, foldl_add]
  simp

theorem drop_take_sum (ys : List Nat) (a k : Nat) :
    ((ys.drop a).take k).sum = (ys.take (a + k)).sum - (ys.take a).sum := by
  induction ys generalizing a k with
  | nil =>
    cases a <;> cases k <;> rfl
  | cons y ys ih =>
    cases a with
    | zero =>
      cases k with
      | zero => rfl
      | succ l =>
        rw [show ((y :: ys).drop 0).take (l + 1) = (y :: ys).take (l + 1) from rfl]
        rw [show 0 + (l + 1) = l + 1 by omega]
        simp
    | succ j =>
      rw [show (y :: ys).drop (j + 1) = ys.drop j from rfl]
      rw [show (y :: ys).take (j + 1) = y :: ys.take j from rfl]
      rw [show j + 1 + k = (j + k) + 1 from by omega]
      rw [show (y :: ys).take ((j + k) + 1) = y :: ys.take (j + k) from rfl]
      simp only [List.sum_cons]
      rw [ih j k]
      omega

theorem cut_seg (ys : List Nat) (a k : Nat) :
    (ys.take (min ys.length (a + k))).sum - (ys.take (min ys.length a)).sum =
      ((ys.drop a).take k).sum := by
  by_cases hac : a ≤ ys.length
  · have ha : min ys.length a = a := Nat.min_eq_right hac
    rw [ha]
    by_cases hb : a + k ≤ ys.length
    · rw [Nat.min_eq_right hb]
      exact (drop_take_sum ys a k).symm
    · have hmin : min ys.length (a + k) = ys.length := Nat.min_eq_left (by omega)
      rw [hmin]
      have htake : (ys.drop a).take k = ys.drop a := by
        apply List.take_of_length_le
        rw [List.length_drop]
        omega
      have h1 : a + (ys.length - a) = ys.length := by omega
      have hseg := drop_take_sum ys a (ys.length - a)
      rw [h1, List.take_length] at hseg
      have htake' : (ys.drop a).take (ys.length - a) = ys.drop a := by
        apply List.take_of_length_le
        rw [List.length_drop]
        omega
      rw [List.take_length, ← hseg, htake', htake]
  · have ha : min ys.length a = ys.length := Nat.min_eq_left (by omega)
    have hb : min ys.length (a + k) = ys.length := Nat.min_eq_left (by omega)
    rw [ha, hb]
    have hdrop : ys.drop a = [] := List.drop_eq_nil_of_le (by omega)
    rw [hdrop]
    simp

theorem sum_map_flatten {α : Type} (f : α → Nat) : ∀ L : List (List α),
    (L.flatten.map f).sum = (L.map (fun ys => (ys.map f).sum)).sum := by
  intro L
  induction L with
  | nil => rfl
  | cons y L ih =>
    simp only [List.flatten_cons, List.map_append, List.sum_append]
    rw [ih]
    simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2fef9e377a
