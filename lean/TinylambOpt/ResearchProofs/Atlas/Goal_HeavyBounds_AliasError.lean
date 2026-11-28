import TinylambOpt.ResearchProofs.SharedPairs.Pair_dc1cd17164
import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

/-!
A query can use a synopsis to avoid inspecting some input only when the claimed bounds
hold for the underlying data.

Proved

- `HeavyBounds.AliasError` — `∀ a b (bucket : Nat → Nat), joinSize (a.map bucket)
  (b.map bucket) - joinSize a b = (a.map (fun x => b.countP (fun y => y != x &&
  bucket x == bucket y))).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_HeavyBounds_AliasError
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dc1cd17164.V1 (beq_comm_nat countP_bucket_split countP_map_count sum_map_add_nat)

open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.HeavyBounds





theorem sound_HeavyBounds_AliasError : HeavyBounds.AliasError.Goal := by
  intro a b f
  have hpoint : ∀ x : Nat, (b.map f).count (f x) =
      b.count x + b.countP (fun y => y != x && f x == f y) := by
    intro x
    rw [countP_map_count, countP_bucket_split]
  have hmap : (a.map fun x => (b.map f).count (f x)).sum =
      (a.map fun x => b.count x + b.countP (fun y => y != x && f x == f y)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro x hx
    exact hpoint x
  have hjoin : joinSize (a.map f) (b.map f) = (a.map fun x => (b.map f).count (f x)).sum := by
    unfold joinSize
    rw [List.map_map]
    rfl
  rw [hjoin]
  change (a.map fun x => (b.map f).count (f x)).sum - (a.map fun x => b.count x).sum =
    (a.map fun x => b.countP (fun y => y != x && f x == f y)).sum
  rw [hmap, sum_map_add_nat]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_HeavyBounds_AliasError
