
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7

namespace V1
theorem foldl_or_eq_if (f : Nat → Nat) (cond : Nat → Bool) (bs : List Nat) (acc : Nat) :
    bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) acc =
      acc ||| bs.foldl (fun a b => if cond b then a ||| 2 ^ f b else a) 0 := by
  induction bs generalizing acc with
  | nil => simp
  | cons b bs ih =>
      by_cases hc : cond b = true
      · calc
          bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) (if cond b then acc ||| 2 ^ f b else acc)
              = bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) (acc ||| 2 ^ f b) := by rw [if_pos hc]
          _ = (acc ||| 2 ^ f b) ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0 := ih (acc ||| 2 ^ f b)
          _ = acc ||| (2 ^ f b ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0) := Nat.or_assoc _ _ _
          _ = acc ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) (2 ^ f b) := by
                rw [ih (2 ^ f b)]
          _ = acc ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a)
                (if cond b then 0 ||| 2 ^ f b else 0) := by rw [if_pos hc, Nat.zero_or]
          _ = acc ||| (b :: bs).foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0 := rfl
      · have hc' : cond b = false := Bool.eq_false_iff.mpr hc
        calc
          bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) (if cond b then acc ||| 2 ^ f b else acc)
              = bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) acc := by rw [if_neg (by simp [hc'])]
          _ = acc ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0 := ih acc
          _ = acc ||| bs.foldl (fun a c => if cond c then a ||| 2 ^ f c else a)
                (if cond b then 0 ||| 2 ^ f b else 0) := by rw [if_neg (by simp [hc'])]
          _ = acc ||| (b :: bs).foldl (fun a c => if cond c then a ||| 2 ^ f c else a) 0 := rfl

theorem foldl_or_pairs (f : Nat × Nat → Nat) (bs : List (Nat × Nat)) (acc : Nat) :
    bs.foldl (fun a x => a ||| f x) acc = acc ||| bs.foldl (fun a x => a ||| f x) 0 := by
  induction bs generalizing acc with
  | nil => simp
  | cons x xs ih =>
      calc
        xs.foldl (fun a y => a ||| f y) (acc ||| f x)
            = (acc ||| f x) ||| xs.foldl (fun a y => a ||| f y) 0 := ih (acc ||| f x)
        _ = acc ||| (f x ||| xs.foldl (fun a y => a ||| f y) 0) := Nat.or_assoc _ _ _
        _ = acc ||| xs.foldl (fun a y => a ||| f y) (f x) := by rw [ih (f x)]
        _ = acc ||| (x :: xs).foldl (fun a y => a ||| f y) 0 := by rw [List.foldl_cons, Nat.zero_or]

theorem testBit_generic_fold (f : Nat × Nat → Nat) (bs : List (Nat × Nat)) (p : Nat) :
    ((bs.foldl (fun acc x => acc ||| f x) 0).testBit p) = bs.any (fun x => (f x).testBit p) := by
  induction bs with
  | nil => simp
  | cons x xs ih =>
      rw [List.foldl_cons, Nat.zero_or]
      calc
        (xs.foldl (fun acc y => acc ||| f y) (f x)).testBit p
            = (f x ||| xs.foldl (fun acc y => acc ||| f y) 0).testBit p := by rw [foldl_or_pairs f xs (f x)]
        _ = ((f x).testBit p || (xs.foldl (fun acc y => acc ||| f y) 0).testBit p) := Nat.testBit_or _ _ _
        _ = ((f x).testBit p || xs.any (fun y => (f y).testBit p)) := by rw [ih]
        _ = (x :: xs).any (fun y => (f y).testBit p) := by simp [Bool.or_assoc]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_304329e2c7
