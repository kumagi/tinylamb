import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.LongestHole
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
def z (x : Nat) : Bool := x == 0

def suf (xs : List Nat) : Nat := (xs.reverse.takeWhile z).length

def run (xs : List Nat) (i : Nat) : Nat := ((xs.drop i).takeWhile z).length

def d (x : Nat) : Nat := if z x then 1 else 0

def step (st : Nat × Nat × Nat × Nat) (x : Nat) : Nat × Nat × Nat × Nat :=
  match st with
  | (n, p, t, l) =>
      (n + 1, if p == n then n + d x else p,
        if z x then t + 1 else 0, max l (if z x then t + 1 else 0))

theorem tw_len_eq_iff_all (p : Nat → Bool) (l : List Nat) :
    (l.takeWhile p).length = l.length ↔ l.all p = true := by
  induction l with
  | nil => simp
  | cons y ys ih => by_cases h : p y <;> simp [h, ih]

theorem takeWhile_length_le (p : Nat → Bool) (l : List Nat) :
    (l.takeWhile p).length ≤ l.length := by
  induction l with
  | nil => simp
  | cons y ys ih => by_cases h : p y <;> simp [h] <;> omega

theorem suf_eq_length_iff_all (xs : List Nat) :
    suf xs = xs.length ↔ xs.all z = true := by
  unfold suf
  rw [← List.length_reverse (as := xs)]
  simpa [List.all_reverse] using (tw_len_eq_iff_all z xs.reverse)

theorem suf_le_length (xs : List Nat) : suf xs ≤ xs.length := by
  unfold suf
  rw [← List.length_reverse (as := xs)]
  exact takeWhile_length_le z xs.reverse

theorem max?_none_iff_nil (l : List Nat) : l.max? = none ↔ l = [] := by
  cases l with
  | nil => simp
  | cons y ys => simp [List.max?_cons]

theorem peak_le_of_all_le (l : List Nat) (x : Nat) (h : ∀ b ∈ l, b ≤ x) :
    peak l ≤ x := by
  cases hm : l.max? with
  | none =>
      have hnil : l = [] := (max?_none_iff_nil l).mp hm
      simp [hnil, peak]
  | some m =>
      have hmle : m ≤ x := (List.max?_le_iff hm (x := x)).mpr h
      simpa [peak, hm] using hmle

theorem peak_cons (y : Nat) (ys : List Nat) : peak (y :: ys) = max y (peak ys) := by
  cases h : ys.max? with
  | none =>
      have hnil : ys = [] := (max?_none_iff_nil ys).mp h
      simp [hnil, peak]
  | some m => simp [peak, List.max?_cons, h]

theorem peak_append_singleton (l : List Nat) (x : Nat) :
    peak (l ++ [x]) = max (peak l) x := by
  induction l with
  | nil => simp [peak]
  | cons y ys ih =>
      rw [List.cons_append, peak_cons, ih, peak_cons]
      simp [Nat.max_assoc]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9a41c26eb0
