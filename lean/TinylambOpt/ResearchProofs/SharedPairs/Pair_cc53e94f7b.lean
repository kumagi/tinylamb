import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchGoals.StorageExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_cc53e94f7b
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
def coverMin (f : Price) (xs : List Nat) : Nat :=
  ((covers xs).map (cost f)).min?.getD 0

theorem points_mem (xs : List Nat) (x : Nat) :
    x ∈ points xs ↔ x ∈ xs := by
  simp [points]

theorem pairwise_lt_of_le_nodup {xs : List Nat}
    (hle : xs.Pairwise (fun a b => a ≤ b)) (hnd : xs.Nodup) :
    xs.Pairwise (fun a b => a < b) := by
  induction xs with
  | nil => exact .nil
  | cons x xs ih =>
    rw [List.pairwise_cons] at hle ⊢
    constructor
    · intro b hb
      have hne : x ≠ b := by
        intro heq
        subst b
        exact (List.nodup_cons.mp hnd).1 hb
      have hle' := hle.1 b hb
      omega
    · exact ih hle.2 (List.nodup_cons.mp hnd).2

theorem covers_nonempty (xs : List Nat) : ∃ ps, ps ∈ covers xs := by
  induction xs with
  | nil => exact ⟨[], by simp [covers]⟩
  | cons x xs ih =>
    obtain ⟨q, hq⟩ := ih
    cases q with
    | nil =>
      exact ⟨[(x, x)], by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨[], hq, by simp⟩⟩
    | cons e rest =>
      exact ⟨(x, x) :: e :: rest, by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨e :: rest, hq, by simp⟩⟩

inductive Parts : List Nat → List Extent → Prop
  | nil : Parts [] []
  | singleton : (x : Nat) → (xs : List Nat) → (rest : List Extent) →
      Parts xs rest → Parts (x :: xs) ((x, x) :: rest)
  | bridge : (x : Nat) → (xs : List Nat) → (d : Nat) → (b : Nat) →
      (rest : List Extent) → xs[d]? = some b →
      Parts (xs.drop (d + 1)) rest → Parts (x :: xs) ((x, b) :: rest)

theorem parts_covers_aux (n : Nat) (xs : List Nat) (ps : List Extent)
    (hlen : xs.length = n) (h : Parts xs ps) : ps ∈ covers xs := by
  induction n generalizing xs ps with
  | zero =>
    cases xs with
    | nil =>
      cases h
      simp [covers]
    | cons x xs => simp at hlen
  | succ n ih =>
    cases h with
    | nil => simp [covers]
    | singleton x xs rest hrest =>
      have hr : rest ∈ covers xs := ih xs rest (by simp at hlen; omega) hrest
      rw [covers]
      exact List.mem_flatMap.mpr ⟨rest, hr, by cases rest <;> simp⟩
    | bridge x xs d b rest hget hrest =>
      cases xs with
      | nil => simp at hget
      | cons a tail =>
        have hp : Parts (a :: tail) ((a, b) :: rest) := by
          cases d with
          | zero =>
            simp only [List.getElem?_cons_zero, Option.some.injEq] at hget
            subst b
            exact .singleton a tail rest hrest
          | succ d =>
            exact .bridge a tail d b rest (by simpa using hget) hrest
        have hq : (a, b) :: rest ∈ covers (a :: tail) :=
          ih (a :: tail) ((a, b) :: rest) (by simp at hlen; omega) hp
        rw [covers]
        exact List.mem_flatMap.mpr ⟨(a, b) :: rest, hq, by simp⟩

theorem parts_covers {xs : List Nat} {ps : List Extent}
    (h : Parts xs ps) : ps ∈ covers xs :=
  parts_covers_aux xs.length xs ps rfl h

theorem parts_endpoints {xs : List Nat} {ps : List Extent}
    (h : Parts xs ps) : ∀ e ∈ ps, e.1 ∈ xs ∧ e.2 ∈ xs := by
  cases h with
  | nil => simp
  | singleton x xs rest hrest =>
    intro e he
    simp only [List.mem_cons, Prod.mk.injEq] at he
    rcases he with rfl | he
    · exact ⟨by simp, by simp⟩
    · obtain ⟨h1, h2⟩ := parts_endpoints hrest e he
      exact ⟨List.mem_cons_of_mem x h1, List.mem_cons_of_mem x h2⟩
  | bridge x xs d b rest hget hrest =>
    intro e he
    simp only [List.mem_cons, Prod.mk.injEq] at he
    rcases he with rfl | he
    · exact ⟨by simp, List.mem_cons_of_mem x (List.mem_iff_getElem?.mpr ⟨d, hget⟩)⟩
    · obtain ⟨h1, h2⟩ := parts_endpoints hrest e he
      exact ⟨List.mem_cons_of_mem x (List.mem_of_mem_drop h1),
        List.mem_cons_of_mem x (List.mem_of_mem_drop h2)⟩

theorem coverMin_le {f : Price} {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : coverMin f xs ≤ cost f ps := by
  obtain ⟨q, hq⟩ := covers_nonempty xs
  have hne : (covers xs).map (cost f) ≠ [] := by
    intro he
    have : cost f q ∈ (covers xs).map (cost f) := List.mem_map.mpr ⟨q, hq, rfl⟩
    simp [he] at this
  unfold coverMin
  cases hm : ((covers xs).map (cost f)).min? with
  | none => exact False.elim (hne (List.min?_eq_none_iff.mp hm))
  | some n =>
    have hmin := (List.min?_eq_some_iff.mp hm).2 (cost f ps)
      (List.mem_map.mpr ⟨ps, h, rfl⟩)
    exact hmin

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_cc53e94f7b
