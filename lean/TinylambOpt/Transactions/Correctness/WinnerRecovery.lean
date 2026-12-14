import Std

/-! Two-pass replay on validated records for one abstract after-image per key.
Input order is WAL order. The first pass reuses the existing commit-owner summary.
A delete is represented by a present edit with no value, not by skipping the edit.
The cutoff is a record boundary; byte-level damage is modeled separately. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery
inductive Op where
  | write | commit | destroy (page : Nat)
structure Rec where
  owner : Nat
  lsn : Nat
  op : Op
def owners (rs : List Rec) := rs.filterMap fun r =>
  match r.op with | .commit => some r.owner | _ => none

inductive Action where
  | put (key : Nat) (value : Option Nat)
  | commit | abort | marker
  deriving DecidableEq, Repr
structure Entry where
  owner : Nat
  action : Action
  deriving DecidableEq, Repr
def header (r : Entry) : Rec :=
  ⟨r.owner,0,match r.action with | .commit => .commit | _ => .write⟩
def winners (log : List Entry) := owners (log.map header)
def apply (known : List Nat) (k : Nat) (s : Option Nat) (r : Entry) :=
  match r.action with
  | .put key value => if key == k && known.contains r.owner then value else s
  | _ => s
def replay (log : List Entry) (k : Nat) (base : Option Nat) :=
  log.foldl (apply (winners log) k) base
def edits (known : List Nat) (k : Nat) (log : List Entry) : List (Option Nat) :=
  log.filterMap (fun r => match r.action with
    | .put key v => if key == k && known.contains r.owner then some v else none
    | _ => none)

/-- Independently scanning segment headers for winners still replays cross-segment transactions in physical WAL order. -/
def SegmentedWinnerReplayAgreement.Goal : Prop := ∀ (segs : List (List Entry)) k base,
  segs.foldl (fun s seg => seg.foldl (apply (segs.flatMap winners) k) s) base = replay segs.flatten k base

/-- A recovered lookup is the last committed after-image for that key; a final delete shadows earlier inserts. -/
def ReplayLastCommittedImage.Goal : Prop := ∀ log k base,
  replay log k base = ((edits (winners log) k log).getLast?).getD base

/-- A crash before a transaction's commit cannot expose any of its tentative writes, even if they straddle segment cuts. -/
def RemoveCrashLoserWithoutEffect.Goal : Prop := ∀ log k base owner, owner ∉ winners log →
  replay (log.filter (fun r => r.owner != owner)) k base = replay log k base

/-- A checkpoint plus tail replay equals replay from the beginning when no owner of a prefix edit first commits in the tail. -/
def ClosedCheckpointCutReplay.Goal : Prop := ∀ pre post k base,
  (∀ owner key v, Entry.mk owner (.put key v) ∈ pre → owner ∈ winners post → owner ∈ winners pre) →
  (∀ owner key v, Entry.mk owner (.put key v) ∈ post → owner ∈ winners pre → owner ∈ winners post) →
  replay post k (replay pre k base) = replay (pre++post) k base

/-- Restarting twice from the same after-image log cannot apply a logical replacement or tombstone twice. -/
def RestartAfterImageIdempotence.Goal : Prop := ∀ log k base,
  replay log k (replay log k base) = replay log k base

/-- Rearrangements preserving a key's eligible edit order and multiplicity are invisible to a reader of that key. -/
def ReorderedSegmentsPerKeyCriterion.Goal : Prop := ∀ a b k base, a.Perm b →
  edits (winners a) k a = edits (winners b) k b → replay a k base = replay b k base

/-- Seeding the next transaction id must cover losers too, while checkpoint markers do not introduce a transaction id. -/
def RestartAllocatorAboveLosers.Goal : Prop := ∀ (log : List Entry) r, r ∈ log → r.action ≠ .marker →
  r.owner < (((log.filter (fun e => e.action != .marker)).map Entry.owner).max?.getD 0)+1

#guard replay [⟨1,.put 0 (some 4)⟩,⟨2,.put 0 none⟩,⟨1,.commit⟩] 0 none == some 4

end TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon
open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

theorem getLast_cons_getD (a : Option Nat) (l : List (Option Nat)) (base : Option Nat) :
    ((a :: l).getLast?).getD base = (l.getLast?).getD a := by
  rw [List.getLast?_cons]
  cases hl : l.getLast? <;> simp [hl]

theorem replay_fold_eq_last (known : List Nat) (k : Nat) : ∀ (log : List Entry) base,
    log.foldl (apply known k) base = ((edits known k log).getLast?).getD base := by
  intro log
  induction log with
  | nil => intro base; rfl
  | cons r rs ih =>
      intro base
      cases hr : r.action with
      | put key val =>
          by_cases h : key == k && known.contains r.owner
          · have h' := h
            simp only [Bool.and_eq_true] at h'
            have hkey : key = k := beq_iff_eq.mp h'.1
            have hcont : r.owner ∈ known := by simpa using h'.2
            simp only [List.foldl_cons]
            simp [apply, hr, hkey, hcont]
            rw [ih val]
            simp [edits, hr, hkey, hcont, getLast_cons_getD]
          · have h' := h
            simp only [Bool.and_eq_true] at h'
            have hfalse : ¬ (key = k ∧ r.owner ∈ known) := by
              intro hp
              exact h' ⟨by simp [hp.1], by simpa [hp.2]⟩
            simp [edits, apply, hr, hfalse, ih]
      | commit => simp [edits, apply, hr, ih]
      | abort => simp [edits, apply, hr, ih]
      | marker => simp [edits, apply, hr, ih]

theorem getD_append (A B : List (Option Nat)) (base : Option Nat) :
    ((A ++ B).getLast?).getD base = (B.getLast?).getD ((A.getLast?).getD base) := by
  cases B <;> simp

theorem mem_lt_max_getD_add_one (l : List Nat) (x : Nat) (hx : x ∈ l) :
    x < (l.max?.getD 0) + 1 := by
  cases l with
  | nil => simp at hx
  | cons a tl =>
      have hxle : x ≤ (a :: tl).max (by simp) := List.le_max_of_mem hx
      simp [List.max, List.max?] at hxle ⊢
      omega

theorem replay_segments (W : List Nat) k : ∀ (segs : List (List Entry)) base,
    segs.foldl (fun s seg => seg.foldl (apply W k) s) base =
      ((segs.flatMap (edits W k)).getLast?).getD base := by
  intro segs
  induction segs with
  | nil => intro base; simp
  | cons seg segs ih =>
      intro base
      simp only [List.foldl_cons, List.flatMap_cons]
      rw [replay_fold_eq_last W k seg base]
      rw [ih (((edits W k seg).getLast?).getD base)]
      rw [getD_append]

theorem edits_flatten (W : List Nat) k (segs : List (List Entry)) :
    segs.flatMap (edits W k) = edits W k segs.flatten := by
  induction segs with
  | nil => simp [edits]
  | cons seg segs ih => simp [edits, ih]

theorem edits_filter_owner (known : List Nat) (k owner : Nat) (log : List Entry)
    (h : owner ∉ known) :
    edits known k (log.filter (fun r => r.owner != owner)) = edits known k log := by
  let f : Entry → Option (Option Nat) := fun r =>
    match r.action with
    | .put key v => if key == k && known.contains r.owner then some v else none
    | _ => none
  have hfun : ∀ r : Entry, (if (r.owner != owner) = true then f r else none) = f r := by
    intro r
    by_cases hro : r.owner == owner
    · have heq : r.owner = owner := beq_iff_eq.mp hro
      have hdrop : (r.owner != owner) = false := by simp [heq]
      have hf : f r = none := by
        cases hr : r.action with
        | put key val =>
            have hnot : ¬ ((key == k) = true ∧ known.contains r.owner = true) := by
              intro hp
              have hk : key = k := beq_iff_eq.mp hp.1
              have hc : r.owner ∈ known := by simpa using hp.2
              exact h (by simpa [heq] using hc)
            have hb : (key == k && known.contains r.owner) = false := by
              simpa [Bool.and_eq_true] using hnot
            have hnotP : ¬ (key = k ∧ r.owner ∈ known) := by
              intro hp
              exact hnot ⟨by simp [hp.1], by simpa [hp.2]⟩
            simp [f, hr, hnotP]
        | commit => simp [f, hr]
        | abort => simp [f, hr]
        | marker => simp [f, hr]
      simp [hdrop, hf]
    · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
      have hkeep : (r.owner != owner) = true := by simp [hroP]
      simp [hkeep]
  change List.filterMap f (log.filter (fun r => r.owner != owner)) = List.filterMap f log
  rw [List.filterMap_filter]
  induction log with
  | nil => rfl
  | cons r rs ih =>
      rw [List.filterMap_cons, List.filterMap_cons, hfun r, ih]

theorem edits_congr_of_owners (L : List Entry) (W1 W2 : List Nat) (k : Nat)
    (h : ∀ owner key v, Entry.mk owner (.put key v) ∈ L → (owner ∈ W1 ↔ owner ∈ W2)) :
    edits W1 k L = edits W2 k L := by
  let f : List Nat → Entry → Option (Option Nat) := fun W r =>
    match r.action with
    | .put key v => if key == k && W.contains r.owner then some v else none
    | _ => none
  have hfun : ∀ r ∈ L, f W1 r = f W2 r := by
    intro r hrL
    cases hr : r.action with
    | put key val =>
        have hh : Entry.mk r.owner (.put key val) = r := by
          cases r with
          | mk o a =>
              cases hr
              rfl
        have hmem : Entry.mk r.owner (.put key val) ∈ L := by
          rw [hh]
          exact hrL
        have hiff := h r.owner key val hmem
        by_cases hk : key = k
        · by_cases hw1 : r.owner ∈ W1
          · have hw2 : r.owner ∈ W2 := hiff.mp hw1
            simp [f, hr, hk, hw1, hw2]
          · have hw2 : ¬ r.owner ∈ W2 := by intro h2; exact hw1 (hiff.mpr h2)
            simp [f, hr, hk, hw1, hw2]
        · simp [f, hr, hk]
    | commit => simp [f, hr]
    | abort => simp [f, hr]
    | marker => simp [f, hr]
  change List.filterMap (f W1) L = List.filterMap (f W2) L
  induction L with
  | nil => rfl
  | cons r rs ih =>
      have htail : ∀ owner key v, Entry.mk owner (.put key v) ∈ rs → (owner ∈ W1 ↔ owner ∈ W2) := by
        intro o k' v hm
        apply h o k' v
        exact List.mem_cons_of_mem r hm
      have htailpred : ∀ (o k' : Nat) (v : Option Nat), Entry.mk o (.put k' v) ∈ rs → (o ∈ W1 ↔ o ∈ W2) := by
        intro o k' v hm
        apply h o k' v
        exact List.mem_cons_of_mem r hm
      have htailfun : ∀ x ∈ rs, f W1 x = f W2 x := by
        intro x hx
        apply hfun
        exact List.mem_cons_of_mem r hx
      rw [List.filterMap_cons, List.filterMap_cons, hfun r (by simp), ih htailpred htailfun]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ClosedCheckpointCutReplay
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : ClosedCheckpointCutReplay.Goal := by
  intro pre post k base hpre hpost
  unfold replay
  rw [winners_append]
  rw [replay_fold_eq_last (winners post) k post]
  rw [replay_fold_eq_last (winners pre) k pre]
  rw [replay_fold_eq_last (winners pre ++ winners post) k (pre ++ post)]
  have hedpre : edits (winners pre ++ winners post) k pre = edits (winners pre) k pre := by
    apply edits_congr_of_owners
    intro owner key v hm
    constructor
    · intro hw
      rw [List.mem_append] at hw
      rcases hw with hw | hw
      · exact hw
      · exact hpre owner key v hm hw
    · intro hw
      exact List.mem_append_left _ hw
  have hedpost : edits (winners pre ++ winners post) k post = edits (winners post) k post := by
    apply edits_congr_of_owners
    intro owner key v hm
    constructor
    · intro hw
      rw [List.mem_append] at hw
      rcases hw with hw | hw
      · exact hpost owner key v hm hw
      · exact hw
    · intro hw
      exact List.mem_append_right _ hw
  rw [show edits (winners pre ++ winners post) k (pre ++ post) =
        edits (winners pre ++ winners post) k pre ++ edits (winners pre ++ winners post) k post by
          simp [edits, List.filterMap_append]]
  rw [hedpre, hedpost]
  rw [getD_append]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ClosedCheckpointCutReplay

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RemoveCrashLoserWithoutEffect
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : RemoveCrashLoserWithoutEffect.Goal := by
  intro log k base owner hnot
  unfold replay
  rw [winners_filter_owner log owner hnot]
  rw [replay_fold_eq_last]
  rw [replay_fold_eq_last]
  rw [edits_filter_owner (winners log) k owner log hnot]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RemoveCrashLoserWithoutEffect

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ReorderedSegmentsPerKeyCriterion
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : ReorderedSegmentsPerKeyCriterion.Goal := by
  intro a b k base hperm hedits
  unfold replay
  rw [replay_fold_eq_last, replay_fold_eq_last]
  rw [hedits]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ReorderedSegmentsPerKeyCriterion

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ReplayLastCommittedImage
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : ReplayLastCommittedImage.Goal := by
  intro log k base
  unfold replay
  exact replay_fold_eq_last (winners log) k log base
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_ReplayLastCommittedImage

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RestartAfterImageIdempotence
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : RestartAfterImageIdempotence.Goal := by
  intro log k base
  unfold replay
  have h1 := replay_fold_eq_last (winners log) k log
  rw [h1 base, h1 (((edits (winners log) k log).getLast?).getD base)]
  cases h : (edits (winners log) k log).getLast? <;> simp [h]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RestartAfterImageIdempotence

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RestartAllocatorAboveLosers
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : RestartAllocatorAboveLosers.Goal := by
  intro log r hr hmarker
  have hmem : r.owner ∈ (log.filter (fun e => e.action != .marker)).map Entry.owner := by
    rw [List.mem_map]
    exact ⟨r, by simpa [hr, hmarker], rfl⟩
  exact mem_lt_max_getD_add_one _ _ hmem
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RestartAllocatorAboveLosers

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_SegmentedWinnerReplayAgreement
open TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecoveryCommon (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_SegmentedWinnerReplayAgreement
