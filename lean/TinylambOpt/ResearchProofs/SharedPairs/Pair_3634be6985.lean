import TinylambOpt.ResearchProofs.StorageExecution.SE_OrderedFooters_Common

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3634be6985

namespace V1
theorem drop_cons_succ (x : Nat) (l : List Nat) (n : Nat) :
    ((x :: l).drop (n + 1) : List Nat) = l.drop n := by
  rw [List.drop_cons (i := n + 1) (a := x) (l := l) (by omega), Nat.add_sub_cancel]

theorem drop_app_le (b : List Nat) :
    ∀ (a : List Nat) i, i ≤ a.length → (a ++ b).drop i = a.drop i ++ b := by
  intro a
  induction a with
  | nil =>
      intro i hi
      have h0 : i = 0 := by simpa using hi
      subst h0
      rfl
  | cons x r ih =>
      intro i hi
      by_cases hi0 : i = 0
      · subst hi0
        rfl
      · have hex : ∃ j, i = j + 1 := ⟨i - 1, by omega⟩
        obtain ⟨j, rfl⟩ := hex
        rw [show ((x :: r) ++ b : List Nat) = x :: (r ++ b) from rfl]
        rw [drop_cons_succ]
        rw [show ((x :: r : List Nat)).drop (j + 1) = r.drop j from drop_cons_succ x r j]
        rw [ih j (by rw [List.length_cons] at hi; omega)]

theorem drop_app_len (a b : List Nat) :
    ∀ j, (a ++ b).drop (a.length + j) = b.drop j := by
  induction a with
  | nil => intro j; simp
  | cons x r ih =>
      intro j
      have hlen : (x :: r).length = r.length + 1 := by rw [List.length_cons]
      rw [show (x :: r ++ b : List Nat) = x :: (r ++ b) from rfl, hlen,
        Nat.add_right_comm r.length 1 j, drop_cons_succ, ih j]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3634be6985
