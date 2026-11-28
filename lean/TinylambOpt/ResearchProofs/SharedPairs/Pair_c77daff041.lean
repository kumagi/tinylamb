import TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
open TinylambOpt.ResearchGoals.EngineBoundaries.ReplyQueue

namespace V1
theorem take_drop_append (a b : Nat) (p : List UInt8) :
    p.take a ++ (p.drop a).take b = p.take (a+b) := by
  induction a generalizing p with
  | zero => simp
  | succ a ih =>
      cases p with
      | nil => simp
      | cons x xs =>
          simp
          rw [ih xs]
          rw [show a + 1 + b = (a+b)+1 by omega, List.take_succ_cons]

theorem take_all {α} (l : List α) (n : Nat) (h : l.length ≤ n) : l.take n = l := by
  induction l generalizing n with
  | nil => cases n <;> rfl
  | cons x xs ih =>
      cases n with
      | zero => simp at h
      | succ n =>
          simp only [List.take_succ_cons]
          congr 1
          apply ih
          simp at h
          omega

theorem drop_all {α} (l : List α) (n : Nat) (h : l.length ≤ n) : l.drop n = [] := by
  induction l generalizing n with
  | nil => simp
  | cons x xs ih =>
      cases n with
      | zero => simp at h
      | succ n =>
          have h' : xs.length ≤ n := by
            simp at h
            omega
          simp [ih n h']

theorem isEmpty_eq (l : List UInt8) : l.isEmpty = decide (l.length = 0) := by
  cases l <;> simp

theorem foldl_append_eq (q : Queue) (chunks : List Bytes) :
    chunks.foldl append q = {q with pending := q.pending ++ chunks.flatten} := by
  induction chunks generalizing q with
  | nil => simp
  | cons c cs ih =>
      rw [List.foldl_cons, ih]
      simp [append, List.flatten_cons, List.append_assoc]

theorem drain_pending_length (q : Queue) (cs : List Nat) :
    (cs.foldl drain q).pending.length = q.pending.length - cs.sum := by
  induction cs generalizing q with
  | nil => simp
  | cons c cs ih =>
      rw [List.foldl_cons, ih]
      rcases q with ⟨s,p⟩
      simp [drain, List.length_drop, Nat.sub_sub]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c77daff041
