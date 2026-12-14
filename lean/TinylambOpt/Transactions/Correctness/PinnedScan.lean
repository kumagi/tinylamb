import Std

/-! One slot of a read-only full scan. A registered chain contains committed
history (newest first); a writer may change physical bytes only after registration
and after the reader releases its shared page latch. Option values encode deletes. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan
structure Version where
  stamp : Nat
  value : Option Nat
  deriving DecidableEq, Repr

def winner (vs : List Version) (s : Nat) := vs.find? (fun v => v.stamp ≤ s)
def readAt (vs : List Version) (s : Nat) := (winner vs s).bind Version.value
def ordered (vs : List Version) := vs.Pairwise (fun a b => b.stamp < a.stamp)

structure Slot where
  physical : Option Nat
  registered : Bool
  versions : List Version
  deriving DecidableEq, Repr
def resolve (s : Slot) (snapshot : Nat) :=
  if s.registered then readAt s.versions snapshot else s.physical
def pin (s : Slot) := !s.registered
def readWithVerdict (direct : Bool) (s : Slot) (snapshot : Nat) :=
  if direct then s.physical else resolve s snapshot
def stage (s : Slot) (v : Option Nat) := {s with registered := true, physical := v}
def install (s : Slot) (t : Nat) (v : Option Nat) :=
  {s with physical := v, registered := true, versions := ⟨t,v⟩::s.versions}

/-- Registering a chain while the reader holds a shared latch cannot falsify an earlier direct verdict
if the saved committed history agrees with the pinned bytes at that reader's timestamp. -/
def RegisteredBeforePhysicalMutation.Goal : Prop := ∀ s snap, !s.registered →
  readAt s.versions snap = s.physical →
  readWithVerdict (pin s) {s with registered := true} snap = resolve {s with registered := true} snap

/-- A fresh verdict on a re-pin resolves the old snapshot even when the next physical value belongs to an uncommitted writer. -/
def RepinAfterUncommittedOverwrite.Goal : Prop := ∀ s snap v, let next := stage s v
  readWithVerdict (pin next) next snap = readAt s.versions snap

/-- Reusing a positive verdict across an unlatch/re-pin is a stronger condition to try to falsify. -/
def ReusingVerdictAcrossRepin.Goal : Prop := ∀ s snap v, !s.registered → readAt s.versions snap = s.physical →
  readWithVerdict (pin s) (stage s v) snap = readAt s.versions snap

/-- A committed deletion beyond the reader's timestamp must not remove a row from an in-progress scan. -/
def LaterTombstoneDuringScan.Goal : Prop := ∀ s snap t, snap < t →
  resolve (install s t none) snap = readAt s.versions snap

/-- Erasing the chain after its head is stable for all remaining snapshots is observationally safe
only with a matching physical head image and no pending changes. -/
def RetiredChainDirectRead.Goal : Prop := ∀ s (head : Version) rest oldest snap, s.registered →
  s.versions = head::rest → ordered s.versions → s.physical = head.value → head.stamp ≤ oldest → oldest ≤ snap →
  resolve {s with registered := false} snap = resolve s snap

/-- A morsel split may re-pin and resolve each half separately; newer publications between the halves must not fracture the result. -/
def SnapshotScanAcrossMorselBoundary.Goal : Prop := ∀ (a b : List Slot) snap t v, snap < t →
  (∀ s ∈ b, resolve s snap = readAt s.versions snap) →
  a.map (resolve · snap) ++ (b.map (fun s => resolve (install s t v) snap)) = (a++b).map (resolve · snap)

#guard
  let old : Slot := ⟨some 7,false,[⟨1,some 7⟩]⟩
  let changed := stage old (some 8)
  readWithVerdict (pin old) changed 1 == some 8 && readWithVerdict (pin changed) changed 1 == some 7

end TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_LaterTombstoneDuringScan

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan

theorem winner_cons_future (s : List Version) (snap t : Nat) (v : Option Nat) (hlt : snap < t) :
    winner (⟨t, v⟩ :: s) snap = winner s snap := by
  have htn : ¬ t ≤ snap := by omega
  simp [winner, htn]

theorem sound : LaterTombstoneDuringScan.Goal := by
  intro s snap t hlt
  simp [resolve, install, readAt, winner_cons_future s.versions snap t none hlt]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_LaterTombstoneDuringScan

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RegisteredBeforePhysicalMutation

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan


theorem sound : RegisteredBeforePhysicalMutation.Goal := by
  intro s snap hreg hsave
  simp [readWithVerdict, pin, resolve, hreg, hsave]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RegisteredBeforePhysicalMutation

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RepinAfterUncommittedOverwrite

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan


theorem sound : RepinAfterUncommittedOverwrite.Goal := by
  intro s snap v
  simp [readWithVerdict, pin, stage, resolve]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RepinAfterUncommittedOverwrite

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RetiredChainDirectRead

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan


theorem sound : RetiredChainDirectRead.Goal := by
  intro s head rest oldest snap hs hvs hord hphys hle1 hle2
  have hle : head.stamp ≤ snap := by omega
  simp [resolve, hvs, readAt, winner, hle, hphys]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_RetiredChainDirectRead

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_ReusingVerdictAcrossRepin

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan


theorem refute : ¬ ReusingVerdictAcrossRepin.Goal := by
  intro h
  have got := h ⟨some 7, false, [⟨1, some 7⟩]⟩ 1 (some 8) (by simp) (by simp [readAt, winner])
  simp [readWithVerdict, pin, stage, readAt, winner] at got

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_ReusingVerdictAcrossRepin

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_SnapshotScanAcrossMorselBoundary

open TinylambOpt.ResearchGoals.DatabaseCorrectness.PinnedScan

theorem winner_cons_future (s : List Version) (snap t : Nat) (v : Option Nat) (hlt : snap < t) :
    winner (⟨t, v⟩ :: s) snap = winner s snap := by
  have htn : ¬ t ≤ snap := by omega
  simp [winner, htn]

theorem resolve_install_eq (s : Slot) (snap t : Nat) (v : Option Nat) (hlt : snap < t)
    (hreg : resolve s snap = readAt s.versions snap) :
    resolve (install s t v) snap = resolve s snap := by
  have hw := winner_cons_future s.versions snap t v hlt
  by_cases hsr : s.registered = true
  · simp [install, resolve, readAt, hw, hsr]
  · simp [resolve, hsr] at hreg ⊢
    simp [install, readAt, hw, hreg]

theorem sound : SnapshotScanAcrossMorselBoundary.Goal := by
  intro a b snap t v hlt hb
  rw [List.map_append]
  congr 1
  apply List.map_congr_left
  intro s hs
  exact resolve_install_eq s snap t v hlt (hb s hs)

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_PinnedScan_SnapshotScanAcrossMorselBoundary
