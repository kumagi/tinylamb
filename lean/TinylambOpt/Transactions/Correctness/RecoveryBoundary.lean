import Std

/-! Recovery chooses an anchor before applying any redo. For a damaged suffix,
classification and the ability to actually truncate are independent. The model
takes validated framing, footer and I/O observations as inputs, not raw WAL bytes. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

def anchor (requested : Nat) (loaded : Option Nat) :=
  match loaded with
  | none => requested
  | some replay => if requested == 0 then replay else min requested replay
def startAt (first requested : Nat) (loaded : Option Nat) :=
  let cut := anchor requested loaded
  if cut < first then none else some (max first cut)

structure Tail where
  fixedFooter : Bool
  finalSegment : Bool
  readable : Bool
  allZero : Bool
  inSegment : Bool
  shortRecord : Bool
  withinRecordLimit : Bool
  laterFrame : Bool
  deriving DecidableEq, Repr
def benign (t : Tail) := !t.fixedFooter && t.finalSegment && t.readable &&
  (if t.allZero then t.inSegment else t.shortRecord && t.withinRecordLimit && !t.laterFrame)
inductive EndStatus where | clean | repaired | corrupt | ioError
  deriving DecidableEq, Repr
def finish (validEnd fileEnd : Nat) (t : Tail) (force hasWriter truncateOK : Bool) :=
  if fileEnd ≤ validEnd then EndStatus.clean else
  if (!force && !benign t) || !hasWriter then .corrupt else
  if truncateOK then .repaired else .ioError

/-- Combining two checkpoint anchors may require an earlier retained WAL segment than either caller first selected. -/
def EarliestUsableCheckpointAnchor.Goal : Prop := ∀ first req snapshot, 0 < req →
  startAt first req (some snapshot) = if first ≤ req && first ≤ snapshot then some (min req snapshot) else none

/-- Without an explicit replay anchor, recycled prefix bytes cannot be treated as an empty database. -/
def RecycledWalNeedsAnchor.Goal : Prop := ∀ first, 0 < first → startAt first 0 none = none

/-- Invalid bytes inside a validated fixed-size footer range are suspect even if they look like a short final record. -/
def FooterEndCannotMaskLostCommit.Goal : Prop := ∀ v n t writer ok, v < n → t.fixedFooter →
  finish v n t false writer ok = .corrupt

/-- A later valid record following a nonzero ambiguous short record blocks normal tail repair. -/
def LaterValidFramePreventsTailTruncation.Goal : Prop := ∀ v n t, v < n → !t.allZero → t.laterFrame →
  finish v n t false true true = .corrupt

/-- The recovery completion flag can request a replacement checkpoint only after a writer actually shortened the log. -/
def RepairFlagRequiresSuccessfulTruncate.Goal : Prop := ∀ v n t forced writer ok,
  (finish v n t forced writer ok = .repaired ↔ v < n ∧ writer ∧ ok ∧ (forced ∨ benign t))

/-- Force mode relaxes classification only; inability to rewrite the backing file still prevents a repaired result. -/
def ForcedRepairWithoutWriterFails.Goal : Prop := ∀ v n t ok, v < n → finish v n t true false ok = .corrupt

/-- Once repaired to the validated boundary, another recovery reports an intact clean end and requires no writer. -/
def ReopenClearsPriorRepairFlag.Goal : Prop := ∀ v n t force writer ok t',
  finish v n t force writer ok = .repaired → finish v v t' false false false = .clean

end TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_EarliestUsableCheckpointAnchor

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : EarliestUsableCheckpointAnchor.Goal := by
  intro first req snapshot hreq
  have hnz : req ≠ 0 := Nat.ne_of_gt hreq
  simp [startAt, anchor, hnz]
  by_cases h : min req snapshot < first
  · have hnot : ¬ (first ≤ req ∧ first ≤ snapshot) := by
      intro hboth
      have hle : first ≤ min req snapshot := Nat.le_min.mpr hboth
      omega
    simp [h, hnot]
  · have hle : first ≤ min req snapshot := Nat.le_of_not_gt h
    have h1 : first ≤ req := Nat.le_trans hle (Nat.min_le_left _ _)
    have h2 : first ≤ snapshot := Nat.le_trans hle (Nat.min_le_right _ _)
    have hmax : max first (min req snapshot) = min req snapshot := Nat.max_eq_right hle
    simp [h, h1, h2, hmax]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_EarliestUsableCheckpointAnchor

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_FooterEndCannotMaskLostCommit

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : FooterEndCannotMaskLostCommit.Goal := by
  intro v n t writer ok hvn ht
  simp [finish, benign, hvn, ht]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_FooterEndCannotMaskLostCommit

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_ForcedRepairWithoutWriterFails

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : ForcedRepairWithoutWriterFails.Goal := by
  intro v n t ok hvn
  simp [finish, hvn]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_ForcedRepairWithoutWriterFails

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_LaterValidFramePreventsTailTruncation

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : LaterValidFramePreventsTailTruncation.Goal := by
  intro v n t hvn hnonzero hlater
  simp [finish, benign, hvn, hnonzero, hlater]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_LaterValidFramePreventsTailTruncation

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_RecycledWalNeedsAnchor

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : RecycledWalNeedsAnchor.Goal := by
  intro first hfirst
  simp [startAt, anchor, hfirst]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_RecycledWalNeedsAnchor

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_ReopenClearsPriorRepairFlag

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : ReopenClearsPriorRepairFlag.Goal := by
  intro v n t force writer ok t' h
  simp [finish]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_ReopenClearsPriorRepairFlag

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_RepairFlagRequiresSuccessfulTruncate

open TinylambOpt.ResearchGoals.DatabaseCorrectness.RecoveryBoundary

theorem sound : RepairFlagRequiresSuccessfulTruncate.Goal := by
  intro v n t forced writer ok
  by_cases hvn : v < n
  · have hnv : ¬ n ≤ v := Nat.not_le_of_gt hvn
    by_cases hf : forced <;> by_cases hw : writer <;>
      by_cases hb : benign t <;> by_cases hok : ok <;>
      simp [finish, hvn, hnv, hf, hw, hb, hok]
  · have hnvle : n ≤ v := by omega
    simp [finish, hvn, hnvle]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.RecoveryBoundary.Goal_RepairFlagRequiresSuccessfulTruncate
