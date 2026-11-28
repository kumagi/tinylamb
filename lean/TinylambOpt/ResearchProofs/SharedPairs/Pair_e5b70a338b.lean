
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e5b70a338b

namespace V1
abbrev flag (n : Nat) : Nat := (n != 0).toNat

theorem foldl_add : ∀ (ys : List Nat) (s : Nat), ys.foldl (·+·) s = s + ys.sum := by
  intro ys
  induction ys with
  | nil => intro s; rfl
  | cons y ys ih =>
    intro s
    simp only [List.foldl_cons, List.sum_cons]
    rw [ih (s + y)]
    omega

theorem scanl_get (ys : List Nat) (s i : Nat) (hi : i ≤ ys.length) :
    (ys.scanl (·+·) s)[i]? = some (s + (ys.take i).sum) := by
  rw [List.getElem?_scanl, ite_eq_left hi, foldl_add]

theorem drop_take_sum (ys : List Nat) (a k : Nat) :
    ((ys.drop a).take k).sum = (ys.take (a + k)).sum - (ys.take a).sum := by
  induction ys generalizing a k with
  | nil =>
    cases a with
    | zero => cases k with
      | zero => rfl
      | succ l => rfl
    | succ j => cases k with
      | zero => rfl
      | succ l => rfl
  | cons y ys ih =>
    cases a with
    | zero =>
      cases k with
      | zero => rfl
      | succ l =>
        have hx : ((y :: ys).drop 0).take (l + 1) = (y :: ys).take (l + 1) := rfl
        have hz : ((y :: ys).take 0 : List Nat) = [] := rfl
        rw [hx, hz, List.sum_nil, Nat.sub_zero, Nat.zero_add]
    | succ j =>
      have h1 : ((y :: ys).drop (j + 1)) = ys.drop j := rfl
      rw [h1]
      rw [show ((y :: ys).take (j + 1)) = y :: ys.take j from rfl]
      rw [show (j + 1 + k) = (j + k) + 1 from by omega]
      rw [show ((y :: ys).take ((j + k) + 1)) = y :: ys.take (j + k) from rfl]
      rw [List.sum_cons, List.sum_cons]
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
        have hk : (ys.drop a).length ≤ k := by
          rw [List.length_drop]
          omega
        exact List.take_of_length_le hk
      have h1 : a + (ys.length - a) = ys.length := by omega
      have hseg := drop_take_sum ys a (ys.length - a)
      rw [h1, List.take_length] at hseg
      have hlen : (ys.drop a).length = ys.length - a := List.length_drop
      rw [← hlen, List.take_length] at hseg
      rw [List.take_length, htake, ← hseg]
  · have ha : min ys.length a = ys.length := Nat.min_eq_left (by omega)
    have hb : min ys.length (a + k) = ys.length := Nat.min_eq_left (by omega)
    rw [ha, hb]
    have hdrop : ys.drop a = [] := by
      apply List.drop_eq_nil_of_le
      omega
    rw [hdrop]
    simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e5b70a338b
