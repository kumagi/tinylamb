import Std

/-!
# Replaying a sealed hot-key partition on two workers

Lists represent occurrences, so duplicate rows retain SQL bag multiplicity.
Both workers see the complete build slice for the same key and snapshot.
The receiver model admits one completed COUNT per owner in the chosen attempt.
Replay descriptors are modeled after decoding their block-relative selections:
an independent scan of sealed key columns defines the exact reference stream.
The model does not verify storage authentication, durability or frame delivery.
-/
namespace Flock.SkewCutover

/-- A probe occurrence joins with every occurrence in the replicated build slice. -/
def hotJoin {P B : Type} (probe : List P) (build : List B) : List (P × B) :=
  probe.flatMap fun p => build.map fun b => (p, b)

/-- With complementary ownership of probe occurrences and identical build inputs,
    the union of worker outputs is a permutation of the unsplit hot-key join. -/
theorem replay_preserves_pairs {P B : Type} (owns0 : P → Bool)
    (probe : List P) (build : List B) :
    (hotJoin (probe.filter owns0) build ++
     hotJoin (probe.filter (fun p => !owns0 p)) build).Perm (hotJoin probe build) := by
  simpa [hotJoin, List.flatMap_append] using
    List.Perm.flatMap_right (fun p => build.map fun b => (p, b))
      (List.filter_append_perm owns0 probe)

/-- Each slot is filled only by a complete result for its worker. -/
structure Slots where
  w0 : Option Nat := none
  w1 : Option Nat := none
  deriving DecidableEq

/-- First completion wins within the selected generation; stale messages are inert. -/
def accept (chosen msgGen : Nat) (worker : Bool) (n : Nat) (s : Slots) : Slots :=
  if msgGen != chosen then s
  else if worker then { s with w1 := s.w1.or (some n) }
  else { s with w0 := s.w0.or (some n) }

/-- A missing worker prevents publication even if the other count is zero. -/
def finish (s : Slots) : Option Nat := do
  return (← s.w0) + (← s.w1)

/-- A missing End (represented by an empty slot) cannot publish a partial COUNT. -/
theorem missing_blocks_publication (s : Slots) (h : s.w0 = none ∨ s.w1 = none) :
    finish s = none := by
  obtain ⟨a,b⟩ := s
  cases a <;> cases b <;> simp_all [finish]

/-- An old attempt cannot affect either slot, even after both are complete. -/
theorem stale_ignored (g old : Nat) (h : old ≠ g) (w : Bool) (n : Nat) (s : Slots) :
    accept g old w n s = s := by simp [accept, h]

/-- Once a worker's result is recorded, any later value for that slot is inert. -/
theorem duplicate_ignored (g n m : Nat) (w : Bool) (s : Slots) :
    accept g g w m (accept g g w n s) = accept g g w n s := by
  obtain ⟨a,b⟩ := s
  cases w <;> cases a <;> cases b <;> simp [accept, Option.or]

/-- Starting with fresh slots and both complete replay outputs, the final COUNT
    equals the unsplit join cardinality regardless of arrival order. -/
theorem cutover_count {P B : Type} (g : Nat) (owns0 : P → Bool)
    (probe : List P) (build : List B) (firstIsW1 : Bool) :
    let n := (hotJoin (probe.filter owns0) build).length
    let m := (hotJoin (probe.filter (fun p => !owns0 p)) build).length
    finish (if firstIsW1 then accept g g false n (accept g g true m {})
            else accept g g true m (accept g g false n {})) =
      some (hotJoin probe build).length := by
  have eq := (replay_preserves_pairs owns0 probe build).length_eq
  simp only [List.length_append] at eq
  cases firstIsW1 <;> simpa [accept, finish] using congrArg some eq

/-- Stable occurrence identity within one sealed manifest: block ordinal and row offset. -/
abbrev Position := Nat × Nat

/-- The decoded immutable probe key columns in manifest order; none is SQL NULL. -/
abbrev Blocks := List (List (Option Nat))

/-- Read the key column itself to enumerate selected offsets in increasing order. -/
def hotOffsets (rows : List (Option Nat)) : List Nat :=
  (List.range rows.length).filter fun r => rows[r]? == some (some 42)

/-- Expand physical positions independently of the descriptors supplied for validation. -/
def reference (blocks : Blocks) : List Position :=
  (List.range blocks.length).flatMap fun b =>
    (hotOffsets blocks[b]!).map fun r => (b, r)

/-- Membership is characterized by a real in-bounds row whose sealed SQL key is 42. -/
theorem mem_reference (blocks : Blocks) (b r : Nat) :
    (b, r) ∈ reference blocks ↔
      b < blocks.length ∧ r < blocks[b]!.length ∧ blocks[b]![r]? = some (some 42) := by
  simp [reference, hotOffsets, List.mem_flatMap, List.mem_map, List.mem_filter]

/-- Each sealed physical position appears at most once, including at block boundaries. -/
theorem reference_nodup (blocks : Blocks) : (reference blocks).Nodup := by
  apply List.pairwise_flatMap.mpr
  constructor
  · intro b _
    apply List.Pairwise.map (R := (· ≠ ·))
    · intro a c h eq
      exact h (congrArg Prod.snd eq)
    · exact List.Pairwise.filter _ List.nodup_range
  · apply List.Pairwise.imp _ List.nodup_range
    intro a b different x hx y hy eq
    obtain ⟨_, _, rfl⟩ := List.mem_map.mp hx
    obtain ⟨_, _, rfl⟩ := List.mem_map.mp hy
    exact different (congrArg Prod.fst eq)

/-- Canonical decoded descriptors split the ordered hot positions at the agreed cut. -/
def descriptors (blocks : Blocks) (cut : Nat) : List Position × List Position :=
  ((reference blocks).take cut, (reference blocks).drop cut)

/-- Check each descriptor against the independent source of truth, retaining duplicates
    and order so that overlap, substitution and wrong ownership are observable. -/
def validate (blocks : Blocks) (cut : Nat) (h0 h1 : List Position) : Bool :=
  (h0, h1) == descriptors blocks cut

/-- Construction is accepted for every shape of input, including empty blocks. -/
theorem constructed_accepted (blocks : Blocks) (cut : Nat) :
    validate blocks cut (descriptors blocks cut).1 (descriptors blocks cut).2 = true := by
  simp [validate]

/-- Acceptance gives exact coverage in manifest order and a duplicate-free union. -/
theorem accepted_coverage {blocks : Blocks} {cut : Nat} {h0 h1 : List Position}
    (ok : validate blocks cut h0 h1 = true) :
    h0 ++ h1 = reference blocks ∧ (h0 ++ h1).Nodup := by
  have eq : (h0, h1) = descriptors blocks cut := eq_of_beq ok
  have covered : h0 ++ h1 = reference blocks := by
    rw [show h0 = _ from congrArg Prod.fst eq, show h1 = _ from congrArg Prod.snd eq]
    exact List.take_append_drop ..
  exact ⟨covered, covered ▸ reference_nodup blocks⟩

/-- Replaying accepted descriptors against the same complete build slice reconstructs
    all original hot-key pairs, including those with equal-valued probe or build rows. -/
theorem accepted_join {blocks : Blocks} {cut : Nat} {h0 h1 : List Position}
    (ok : validate blocks cut h0 h1 = true) {B : Type} (build : List B) :
    hotJoin h0 build ++ hotJoin h1 build = hotJoin (reference blocks) build := by
  rw [← (accepted_coverage ok).1]
  simp [hotJoin, List.flatMap_append]

end Flock.SkewCutover
