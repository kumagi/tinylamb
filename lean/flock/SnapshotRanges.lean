import Std

/-!
# Manifest-derived coverage for a snapshot scan

The authoritative scan directory assigns one occurrence ordinal per home slot,
including delta-only inserts. Physical replacement versions retain that ordinal.
The input change stream is committed, in replay order, on the chosen lineage.
The interval checker uses endpoints only. Expanded ordinals exist in the
reference semantics and proofs, not in dispatch-time validation.
-/
namespace Flock.SnapshotRanges

structure Span where
  block : Nat
  lo : Nat
  hi : Nat
  deriving DecidableEq

private def base (sizes : List Nat) (s : Span) := (sizes.take s.block).sum

private def slots (sizes : List Nat) (s : Span) :=
  List.range' (base sizes s + s.lo) (s.hi - s.lo)

/-- Walk the serialized groups in canonical order. Each endpoint advances
    the cursor against the independent directory, including its final end. -/
def check (sizes : List Nat) (atPos : Nat) : List Span → Bool
  | [] => atPos == sizes.sum
  | s :: ss =>
    (sizes[s.block]?).any (fun n => s.lo < s.hi && s.hi ≤ n) &&
    base sizes s + s.lo == atPos && check sizes (base sizes s + s.hi) ss

private theorem suffix_exact (sizes : List Nat) (atPos : Nat) (ss : List Span)
    (ok : check sizes atPos ss = true) :
    atPos ≤ sizes.sum ∧ ss.flatMap (slots sizes) = List.range' atPos (sizes.sum-atPos) := by
  induction ss generalizing atPos with
  | nil => simp [check] at ok; simp [ok]
  | cons s ss ih =>
    simp only [check,Bool.and_eq_true,beq_iff_eq] at ok
    obtain ⟨⟨hv, rfl⟩, ht⟩ := ok
    cases h : sizes[s.block]? with
    | none => simp [h] at hv
    | some n =>
      simp [h] at hv
      obtain ⟨bound,tail⟩ := ih _ ht
      obtain ⟨lohi,_⟩ := hv
      constructor
      · omega
      · rw [List.flatMap_cons,tail]
        unfold slots base at *
        have shift : (sizes.take s.block).sum+s.hi =
            ((sizes.take s.block).sum+s.lo)+(s.hi-s.lo) := by omega
        rw [shift,List.range'_append_1]
        congr 1 <;> omega

/-- A passing directory covers each original ordinal exactly once, across
    group boundaries, without an assumption that the producer split it well. -/
theorem coverage (sizes : List Nat) (groups : List (List Span))
    (ok : check sizes 0 groups.flatten = true) :
    groups.flatten.flatMap (slots sizes) = List.range sizes.sum := by
  simpa [List.range_eq_range'] using (suffix_exact sizes 0 groups.flatten ok).2

/-- A missing image is a tombstone or a not-yet-inserted home slot. A present
    image carries a nullable SQL amount. Commit sequence includes a stable
    within-transaction order in the input list. -/
abbrev Image := Option (Option Int)

structure Change where
  owner : Nat
  commitSeq : Nat
  after : Image

/-- Replay each committed change at or before S onto its original owner. -/
def visible (initial : Nat → Image) (changes : List Change) (cut owner : Nat) : Image :=
  changes.foldl (fun prior d =>
    if d.owner = owner ∧ d.commitSeq ≤ cut then d.after else prior) (initial owner)

/-- Restricting the ordered delta stream to a worker's stripe preserves every
    owned slot's image, even when a replacement lives in a different object. -/
theorem local_replay (init : Nat → Image) (ds : List Change) (cut p : Nat)
    (owns : Nat → Bool) (hp : owns p = true) :
    visible init (ds.filter (fun d => owns d.owner)) cut p = visible init ds cut p := by
  unfold visible
  generalize init p = start
  induction ds generalizing start with
  | nil => rfl
  | cons d ds ih =>
    cases hd : owns d.owner with
    | true => simp [hd,ih]
    | false =>
      have ne : d.owner ≠ p := fun eq => by simp_all
      simp [hd,ne,ih]

private def qualifies (image : Image) : Bool :=
  image.any fun amount => amount.any (· > 1000)

/-- Checked spans preserve the ordered occurrence list under any per-owner
    visibility test, including isSome before predicate filtering. -/
theorem occurrences (sizes : List Nat) (gs : List (List Span)) (keep : Nat → Bool)
    (ok : check sizes 0 gs.flatten = true) :
    gs.flatten.flatMap (fun s => (slots sizes s).filter keep) =
      (List.range sizes.sum).filter keep := by
  rw [← List.filter_flatMap,coverage sizes gs ok]

theorem visible_once (sizes : List Nat) (gs : List (List Span)) (init : Nat → Image)
    (ds : List Change) (cut : Nat) (ok : check sizes 0 gs.flatten = true) :
    (gs.flatten.flatMap (fun s => (slots sizes s).filter
      (fun p => (visible init ds cut p).isSome))).Nodup := by
  rw [occurrences _ _ _ ok]
  exact List.Pairwise.filter _ List.nodup_range

private theorem group_lengths (sizes : List Nat) (keep : Nat → Bool) (gs : List (List Span)) :
    (gs.map (fun g => (g.flatMap (fun s => (slots sizes s).filter keep)).length)).sum =
    (gs.flatten.flatMap (fun s => (slots sizes s).filter keep)).length := by
  induction gs with
  | nil => rfl
  | cons g gs ih => simp only [List.map_cons,List.sum_cons,List.flatten_cons,List.flatMap_append,List.length_append,ih]

/-- A pruned slot must have no qualifying visible version. Under that
    condition partial counts sum to a serial scan, including NULLs and deletes. -/
theorem partial_count (sizes : List Nat) (gs : List (List Span)) (init : Nat → Image)
    (ds : List Change) (cut : Nat) (readSlot : Nat → Bool)
    (ok : check sizes 0 gs.flatten = true)
    (safe : ∀ p, qualifies (visible init ds cut p) = true → readSlot p = true) :
    (gs.map (fun g => (g.flatMap (fun s => (slots sizes s).filter
      (fun p => readSlot p && qualifies (visible init ds cut p)))).length)).sum =
    ((List.range sizes.sum).filter (fun p => qualifies (visible init ds cut p))).length := by
  rw [group_lengths,occurrences _ _ _ ok]
  congr 2
  funext p
  cases h : qualifies (visible init ds cut p) <;> simp [safe, h]

private def initialAmount : Nat → Image
  | 0 => some (some 900)
  | 1 => some (some 1400)
  | 2 => some (some 1500)
  | 3 => some none
  | _ => none

private def exampleChanges : List Change :=
  [⟨0,8,some (some 1200)⟩, ⟨1,9,none⟩, ⟨4,10,some (some 1500)⟩,
   ⟨2,11,some (some 500)⟩]

private def exampleGroups : List (List Span) :=
  [[⟨0,0,2⟩],[⟨1,0,2⟩,⟨2,0,1⟩]]

example : check [2,2,1] 0 exampleGroups.flatten = true := by decide
example : (exampleGroups.map fun g => g.flatMap fun s =>
    (slots [2,2,1] s).filter fun p => qualifies (visible initialAmount exampleChanges 10 p)) =
    [[0],[2,4]] := by decide

-- The same total length can hide a duplicated span and a missing one.
example : check [2,2,1] 0 [⟨0,0,2⟩,⟨0,0,2⟩,⟨2,0,1⟩] = false := by decide
example : check [2,2,1] 0 [⟨0,0,2⟩,⟨1,0,2⟩] = false := by decide

end Flock.SnapshotRanges
