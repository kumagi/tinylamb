import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2587d7cb03
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples

namespace V1
theorem countP_map_comp {α β : Type} (ss : List α) (f : α → β) (p : β → Bool) :
    (ss.map f).countP p = ss.countP (fun s => p (f s)) := by
  induction ss with
  | nil => simp
  | cons s ss ih =>
      simp only [List.map_cons, List.countP_cons]
      rw [ih]

theorem samples_mem_length {α : Type} : ∀ (xs : List α) (k : Nat) (s : List α),
    s ∈ samples k xs → s.length = k
  | [], k, s, hs => by
      cases k with
      | zero => simp [samples] at hs; subst s; rfl
      | succ k => simp [samples] at hs
  | x :: xs, k, s, hs => by
      cases k with
      | zero => simp [samples] at hs; subst s; rfl
      | succ k =>
          rw [samples, List.mem_append] at hs
          rcases hs with hs | hs
          · exact samples_mem_length xs (k + 1) s hs
          · rw [List.mem_map] at hs
            rcases hs with ⟨t, ht, rfl⟩
            simp only [List.length_cons]
            rw [samples_mem_length xs k t ht]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2587d7cb03
