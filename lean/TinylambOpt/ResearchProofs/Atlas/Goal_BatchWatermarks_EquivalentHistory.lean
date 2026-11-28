import TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance
import TinylambOpt.ResearchProofs.SharedPairs.Sig_214b029ca5

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `BatchWatermarks.EquivalentHistory` — `∀ a b, (∀ t, score t a = score t b) ↔ ∀ t,
  ((a.filter (fun r => r.1 == t)).map Prod.snd).sum = ((b.filter (fun r => r.1 ==
  t)).map Prod.snd).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_BatchWatermarks_EquivalentHistory
open TinylambOpt.ResearchProofs.SharedPairs.Sig_214b029ca5.V1 (score_succ score_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f.V1 (beq_eq_decide score_cons)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.BatchWatermarks

/-! Exhaustive small-input sanity check: enumerate all sub-lists of a small
log and compare `score` with the per-timestamp net contribution. -/

def baseRows : List Row := [(0, 4), (0, -1), (1, -4), (2, 3)]

def sublists : List Row → List (List Row)
  | [] => [[]]
  | r :: rs => (sublists rs).flatMap (fun s => [s, r :: s])

def netAt (xs : List Row) (t : Nat) : Int :=
  ((xs.filter (fun r => r.1 == t)).map Prod.snd).sum

#eval (sublists baseRows).all (fun a =>
  (sublists baseRows).all (fun b =>
    ((List.range 4).all (fun t => score t a == score t b)) ==
      ((List.range 4).all (fun t => netAt a t == netAt b t))))





theorem sound_BatchWatermarks_EquivalentHistory :
    BatchWatermarks.EquivalentHistory.Goal := by
  intro a b
  constructor
  · intro h t
    cases t with
    | zero =>
        have ha := score_zero a
        have hb := score_zero b
        have ht := h 0
        omega
    | succ n =>
        have ha := score_succ a n
        have hb := score_succ b n
        have ht := h (n + 1)
        have hp := h n
        omega
  · intro h t
    induction t with
    | zero =>
        have ha := score_zero a
        have hb := score_zero b
        have ht := h 0
        omega
    | succ n ih =>
        have ha := score_succ a n
        have hb := score_succ b n
        have ht := h (n + 1)
        omega

end TinylambOpt.ResearchProofs.Atlas.Goal_BatchWatermarks_EquivalentHistory
