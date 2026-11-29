import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d6d004c69a
import TinylambOpt.ResearchProofs.SharedPairs.Sig_01ceff0098

/-!
Scan pruning can exploit derived bounds only when every matching row remains covered by
the block summary.

Proved

- `WrappedSum.CrossPageJoin` — Disjoint derived score intervals imply an empty equijoin
  between pages.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_WrappedSum_CrossPageJoin
open TinylambOpt.ResearchProofs.SharedPairs.Sig_01ceff0098.V1 (mod_le_mod_of_div_eq sound)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d6d004c69a.V1 (coversB)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d6d004c69a.V2 (smallBounds)

open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.WrappedSum

-- 真偽確認: t, u と各端点・行を小さい grid で全網羅し、仮説を満たして
-- スコアが衝突する例が無い（真）ことを確認する。

private def smallRows : List (Option Row) :=
  [none, some (0, 0), some (0, 1), some (1, 0), some (1, 1),
    some (2, 1), some (1, 2), some (3, 2), some (2, 3), some (3, 3)]

private def smallPages : List (List (Option Row)) :=
  [[]] ++ (smallRows.map fun r => [r]) ++
    [[some (0, 1), none, some (2, 2)], [some (1, 3), some (3, 1)]]


private def counterexamples :
    List (Nat × Nat × List (Option Row) × List (Option Row) × Bounds × Bounds × Bounds × Bounds) :=
  (List.range 4).flatMap fun t =>
  (List.range 4).flatMap fun u =>
  smallBounds.flatMap fun a =>
  smallBounds.flatMap fun b =>
  smallBounds.flatMap fun c =>
  smallBounds.flatMap fun d =>
  smallPages.flatMap fun p =>
  smallPages.filterMap fun q =>
    if coversB p a b && coversB q c d &&
        decide ((kernel.bounds t a b).hi < (kernel.bounds u c d).lo) &&
          (scores kernel t p).any (fun x => (scores kernel u q).contains x) then
      some (t, u, p, q, a, b, c, d)
    else none

#eval counterexamples


-- WrappedSum.soundInterval と同じ論法（周期内は剰余が単調、またぎなら [0,t]）。

private theorem score_mem {t : Nat} {p : List (Option Row)} {v : Nat}
    (hv : v ∈ scores kernel t p) :
    ∃ r ∈ p, ∃ x y, r = some (x, y) ∧ v = kernel.score t (x, y) := by
  rcases List.mem_filterMap.mp hv with ⟨r, hr, hmap⟩
  rcases Option.map_eq_some_iff.mp hmap with ⟨xy, hrxy, hscore⟩
  rcases xy with ⟨x, y⟩
  exact ⟨r, hr, x, y, hrxy, hscore.symm⟩

private theorem score_bounds {t : Nat} {p : List (Option Row)} {a b : Bounds}
    (hc : covers p a b) {v : Nat} (hv : v ∈ scores kernel t p) :
    inside (kernel.bounds t a b) v := by
  rcases score_mem hv with ⟨r, hr, x, y, hrxy, rfl⟩
  have hcov := hc r hr x y hrxy
  exact sound t a b x y hcov.1 hcov.2

theorem sound_CrossPageJoin : WrappedSum.CrossPageJoin.Goal := by
  intro t u p q a b c d hcp hcq hsep x hx hxq
  have hb1 := score_bounds (t := t) (p := p) (a := a) (b := b) hcp hx
  have hb2 := score_bounds (t := u) (p := q) (a := c) (b := d) hcq hxq
  simp only [inside] at hb1 hb2
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_DerivedZones_WrappedSum_CrossPageJoin
