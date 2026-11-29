import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f22e79db4
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_beb5b85825
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac92455f2

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `Drawdown.AmendLeaf` — Update one cached block using the left and right partial
  states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_Drawdown_AmendLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0ac92455f2.V1 (max_sub')
open TinylambOpt.ResearchProofs.SharedPairs.Sig_beb5b85825.V1 (gen)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8f22e79db4.V1 (amend_general fold_with_acc)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown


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
  (min x.1 y.1, max x.2.1 y.2.1, max (max x.2.2 y.2.2) (x.2.1 - y.1))

private theorem join_eq : agg.join = optionalJoin mix := by
  rfl

private theorem sub_min' (a b c : Nat) : a - min b c = max (a - b) (a - c) := by omega


private theorem mix_assoc (a b c : Nat × Nat × Nat) : mix (mix a b) c = mix a (mix b c) := by
  rcases a with ⟨lo, hi, d⟩
  rcases b with ⟨l, h, e⟩
  rcases c with ⟨u, v, f⟩
  simp [mix, sub_min', max_sub', Nat.min_left_comm, Nat.max_left_comm,
    Nat.min_comm, Nat.max_comm]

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

theorem sound_AmendLeaf : Drawdown.AmendLeaf.Goal := by
  intro ps i xs hi
  simpa [combine, ref_nil] using
    (amend_general agg.join agg.reference none
      join_left_identity join_right_identity join_assoc
      (agg.reference []) ps i xs hi)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_Drawdown_AmendLeaf
