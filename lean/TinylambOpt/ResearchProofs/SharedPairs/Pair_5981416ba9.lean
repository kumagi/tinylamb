
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5981416ba9

namespace V1
theorem cmpInt_lt (a b : Int) : compare a b = Ordering.lt ↔ a < b := by
  show compareOfLessAndEq a b = Ordering.lt ↔ a < b
  rw [compareOfLessAndEq_eq_lt]

theorem cmpInt_gt (a b : Int) : compare a b = Ordering.gt ↔ b < a := by
  show compareOfLessAndEq a b = Ordering.gt ↔ b < a
  rw [compareOfLessAndEq_eq_gt (α := Int)
    (by intro x y hx hy; omega) (by intro x y; omega) (by intro x y; omega)]

theorem bneq_gt_true {x : Ordering} : (x != Ordering.gt) = true ↔ ¬ (x = Ordering.gt) := by
  cases x <;> decide

theorem bneq_gt_false {x : Ordering} : (x != Ordering.gt) = false ↔ x = Ordering.gt := by
  cases x <;> decide

theorem beq_lt_true {x : Ordering} : (x == Ordering.lt) = true ↔ x = Ordering.lt := by
  cases x <;> decide

theorem mem_zipIdxN {l : List α} {n : Nat} {p : α × Nat}
    (hp : p ∈ l.zipIdx n) :
    ∃ (i : Nat) (hi : i < l.length), p = (l[i]'hi, i + n) := by
  match l, n, p, hp with
  | [], _, _, h => cases h
  | x :: xs, n, (a, m), hp =>
      simp only [List.zipIdx_cons, List.mem_cons] at hp
      rcases hp with h | h
      · rcases Prod.mk.inj h with ⟨rfl, rfl⟩
        exact ⟨0, by simpa, by simp⟩
      · obtain ⟨i, hi, e⟩ := mem_zipIdxN (l := xs) (n := n + 1) (p := (a, m)) h
        refine ⟨i + 1, by simpa using hi, ?_⟩
        rw [e, List.getElem_cons_succ x xs i (by simpa using hi)]
        rw [show i + 1 + n = i + (n + 1) by omega]

theorem nodup_zipIdx (l : List α) (n : Nat) : (l.zipIdx n).Nodup := by
  match l, n with
  | [], _ => simp
  | x :: xs, n =>
      rw [List.zipIdx_cons, List.nodup_cons]
      refine ⟨?_, nodup_zipIdx xs (n + 1)⟩
      intro hx
      obtain ⟨i, hi, e⟩ := mem_zipIdxN hx
      rcases Prod.mk.inj e with ⟨_, r2⟩
      omega

theorem getElem_congr {l : List α} {i j : Nat} (hij : i = j)
    (hi : i < l.length) (hj : j < l.length) : l[i]'hi = l[j]'hj := by
  cases hij
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5981416ba9
