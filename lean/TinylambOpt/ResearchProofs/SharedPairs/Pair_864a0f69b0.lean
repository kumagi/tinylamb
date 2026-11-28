import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_864a0f69b0
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Samples

namespace V1
theorem perm_flatMap_fun {α β : Type} {l : List α} (f g : α → List β)
    (h : ∀ a ∈ l, (f a).Perm (g a)) : (l.flatMap f).Perm (l.flatMap g) := by
  induction l with
  | nil => rfl
  | cons a l ih =>
      simp only [List.flatMap_cons]
      have ha := h a (by simp)
      have ht : ∀ z ∈ l, (f z).Perm (g z) := by intro z hz; exact h z (by simp [hz])
      exact (ha.append_right (l.flatMap f)).trans ((ih ht).append_left (g a))

theorem flatMap_const_nil {α β : Type} (l : List α) :
    l.flatMap (fun _ => ([] : List β)) = [] := by
  induction l with
  | nil => rfl
  | cons a l ih => simp [ih]

theorem perm_prefix_sums (xs bs : List Int) (x : Int) :
    ((xs.map (x + ·)).flatMap fun v => bs.map (v + ·)).Perm
      ((xs.flatMap fun s => bs.map (s + ·)).map (x + ·)) := by
  induction xs with
  | nil => simp
  | cons s ss ih =>
      simp only [List.map_cons, List.flatMap_cons, List.map_append, List.map_map]
      have hhead : (bs.map fun t => (x + s) + t) = bs.map fun t => x + (s + t) := by
        apply List.map_congr_left
        intro t ht
        grind
      rw [hhead]
      exact (List.Perm.refl _).append ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_864a0f69b0
