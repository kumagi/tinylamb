import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f22e79db4
import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.AmendLeaf` — Update one cached block using the left and right partial
  states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_AmendLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8f22e79db4.V1 (amend_general fold_with_acc)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (gen)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks


private def probe (n : Nat) : Bool :=
  let ls := gen n
  ls.all (fun a => ls.all (fun b => ls.all (fun c =>
    let ps : List (List Nat) := [a, b, c]
    (List.range (ps.length + 1)).all (fun i =>
      ls.all (fun xs =>
        i < ps.length →
        combine agg (ps.set i xs) =
          agg.join (combine agg (ps.take i)) (agg.join (agg.reference xs) (combine agg (ps.drop (i + 1)))))))))

#eval probe 2

private def mix (x y : Nat × Nat × Nat) : Nat × Nat × Nat :=
  (x.1, y.2.1, x.2.2 + y.2.2 + (decide (y.1 < x.2.1)).toNat)

private theorem join_eq : agg.join = optionalJoin mix := by
  rfl

private theorem mix_assoc (x y z : Nat × Nat × Nat) : mix (mix x y) z = mix x (mix y z) := by
  rcases x with ⟨a, b, n⟩
  rcases y with ⟨c, d, m⟩
  rcases z with ⟨e, f, k⟩
  simp [mix]
  ac_rfl

private theorem join_assoc : ∀ a b c : Option (Nat × Nat × Nat),
    agg.join (agg.join a b) c = agg.join a (agg.join b c) := by
  intro a b c
  rw [join_eq]
  cases a <;> cases b <;> cases c <;> simp [optionalJoin, mix_assoc]

private theorem join_left_identity : ∀ x : Option (Nat × Nat × Nat), agg.join none x = x := by
  intro x
  rw [join_eq]
  cases x <;> rfl

private theorem join_right_identity : ∀ x : Option (Nat × Nat × Nat), agg.join x none = x := by
  intro x
  rw [join_eq]
  cases x <;> rfl



private theorem ref_nil : agg.reference [] = none := by
  rfl

theorem sound_AmendLeaf : MonotoneBreaks.AmendLeaf.Goal := by
  intro ps i xs hi
  simpa [combine, ref_nil] using
    (amend_general agg.join agg.reference none
      join_left_identity join_right_identity join_assoc
      (agg.reference []) ps i xs hi)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_AmendLeaf
