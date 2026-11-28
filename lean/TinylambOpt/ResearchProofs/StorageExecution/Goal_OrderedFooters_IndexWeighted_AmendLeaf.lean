import TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b5f7f57c98
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `IndexWeighted.AmendLeaf` — Update one cached block using the left and right partial
  states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_AmendLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc.V1 (gen pages)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b5f7f57c98.V1 (amend_general fold_with_acc)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.IndexWeighted

/-! Small-input truth check: `combine` is a left fold of the page summaries,
and the index-weighted join is an associative monoid with identity `(0,0,0)`,
so replacing one page must decompose as prefix join page join suffix. -/


private def probe (n : Nat) : Bool :=
  let psys := pages n
  let reps : List (List Nat) := [[], [0], [1, 2], [3, 4, 5]]
  psys.all (fun ps => (List.range ps.length).all (fun i =>
    reps.all (fun xs =>
      combine agg (ps.set i xs) ==
        agg.join (combine agg (ps.take i))
          (agg.join (agg.reference xs) (combine agg (ps.drop (i + 1)))))))

#eval probe 2
#eval probe 3

private theorem join_left_identity : ∀ x : Nat × Nat × Nat, agg.join (0, 0, 0) x = x := by
  intro x
  rcases x with ⟨a, b, c⟩
  simp [agg]

private theorem join_right_identity : ∀ x : Nat × Nat × Nat, agg.join x (0, 0, 0) = x := by
  intro x
  rcases x with ⟨a, b, c⟩
  simp [agg]

private theorem join_assoc : ∀ a b c : Nat × Nat × Nat,
    agg.join (agg.join a b) c = agg.join a (agg.join b c) := by
  intro a b c
  rcases a with ⟨a₁, a₂, a₃⟩
  rcases b with ⟨b₁, b₂, b₃⟩
  rcases c with ⟨c₁, c₂, c₃⟩
  simp [agg, Nat.mul_add, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm, Nat.mul_comm]



private theorem ref_nil : agg.reference [] = (0, 0, 0) := by
  rfl

theorem sound_AmendLeaf : IndexWeighted.AmendLeaf.Goal := by
  intro ps i xs hi
  simpa [combine, ref_nil] using
    (amend_general agg.join agg.reference (0, 0, 0)
      join_left_identity join_right_identity join_assoc
      (agg.reference []) ps i xs hi)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_AmendLeaf
