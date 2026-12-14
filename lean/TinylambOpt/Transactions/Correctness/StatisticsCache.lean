import Std

/-! Thread-local statistics lookup and context-local table-name invalidation.
Owner stands for a live catalog identity, not a schema name. The oracle supplies
the statistics visible at a snapshot and epoch. Names are already normalized
in the thread cache; a separate model covers invalidating case aliases. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

structure View where
  owner : Nat
  epoch : Nat
  snapshot : Nat
  deriving DecidableEq, Repr
abbrev Stats := Option Nat
structure Cache where
  view : View
  entries : List (Nat × Nat)
  deriving DecidableEq, Repr

def lookup (oracle : View → Nat → Stats) (cache : Cache) (view : View) (key : Nat) : Stats × Cache :=
  let entries := if cache.view == view then cache.entries else []
  match entries.lookup key with
  | some hit => (some hit,⟨view,entries⟩)
  | none => match oracle view key with
    | none => (none,⟨view,entries⟩)
    | some v => (some v,⟨view,(key,v)::entries⟩)
def faithful (oracle : View → Nat → Stats) (c : Cache) :=
  ∀ k v, c.entries.lookup k = some v → oracle c.view k = some v

/-- All cache returns agree with a fresh catalog lookup while preserving consistency for the next reader. -/
def ThreadStatisticsRefinesCatalog.Goal : Prop := ∀ oracle c view key, faithful oracle c →
  let (v,next) := lookup oracle c view key
  v = oracle view key ∧ faithful oracle next

/-- Readers pinned to different snapshots can share the same live catalog epoch without sharing statistics values. -/
def SameLiveEpochDifferentSnapshot.Goal : Prop := ∀ oracle c view key,
  view.owner = c.view.owner → view.epoch = c.view.epoch → view.snapshot ≠ c.view.snapshot →
  (lookup oracle c view key).1 = oracle view key

/-- A failed catalog fetch must not convert a later success into a cached absence on the same thread. -/
def CatalogLookupFailureCanRetry.Goal : Prop := ∀ before after c view key value,
  (lookup before c view key).1 = none → after view key = some value →
  (lookup after (lookup before c view key).2 view key).1 = some value

abbrev Names := List (String × Nat)
def purge (xs : Names) (n : String) := xs.filter (fun (k,_) => k.toLower != n.toLower)

/-- All ASCII case aliases of a DDL target are invalidated, including duplicates in a context cache. -/
def CaseAliasInvalidationComplete.Goal : Prop := ∀ xs n alias, n.toLower = alias.toLower →
  (purge xs n).lookup alias = none

/-- Invalidating a renamed table under both old and new names preserves unrelated aliases and their first visible bindings. -/
def RenameInvalidationPreservesOtherTables.Goal : Prop := ∀ xs old fresh k,
  k.toLower ≠ old.toLower → k.toLower ≠ fresh.toLower →
  (purge (purge xs old) fresh).lookup k = xs.lookup k

/-- Epoch invalidation after aborted DDL drops a schema-dependent result without requiring the old snapshot to advance. -/
def AbortDdlEpochRevalidatesSnapshot.Goal : Prop := ∀ c oracle k,
  let after := {c.view with epoch := c.view.epoch+1}
  (lookup oracle c after k).1 = oracle after k

end TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_AbortDdlEpochRevalidatesSnapshot

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : AbortDdlEpochRevalidatesSnapshot.Goal := by
  intro c oracle k
  dsimp [lookup]
  have hs : (c.view == { c.view with epoch := c.view.epoch + 1 }) = false := by
    cases hb : c.view == { c.view with epoch := c.view.epoch + 1 }
    · rfl
    · have hview : c.view = { c.view with epoch := c.view.epoch + 1 } := beq_iff_eq.mp hb
      have : c.view.epoch = c.view.epoch + 1 := by simpa using congrArg View.epoch hview
      omega
  have hsprop : ¬ (((c.view == { c.view with epoch := c.view.epoch + 1 }) = true)) := by simp [hs]
  rw [ite_eq_right hsprop]
  simp only [List.lookup_nil]
  cases hork : oracle { c.view with epoch := c.view.epoch + 1 } k <;> simp [hork]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_AbortDdlEpochRevalidatesSnapshot

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_CaseAliasInvalidationComplete

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : CaseAliasInvalidationComplete.Goal := by
  intro xs n alias h
  cases hlk : (purge xs n).lookup alias with
  | none => rfl
  | some v =>
      exfalso
      rcases (List.lookup_eq_some_iff.mp hlk) with ⟨l1, l2, heq, _⟩
      have hmem : (alias, v) ∈ purge xs n := by
        rw [heq]
        simp
      rw [purge, List.mem_filter] at hmem
      have hfalse : (alias.toLower != n.toLower) = true := hmem.2
      simp [h] at hfalse

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_CaseAliasInvalidationComplete

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_CatalogLookupFailureCanRetry

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : CatalogLookupFailureCanRetry.Goal := by
  intro before after c view key value hfail hsuccess
  dsimp [lookup] at hfail ⊢
  by_cases hs : (c.view == view) = true
  · rw [ite_eq_left hs] at hfail ⊢
    cases hlk : c.entries.lookup key with
    | some hit =>
        simp [hlk] at hfail
    | none =>
        cases hbefore : before view key with
        | none =>
            simp [hlk, hbefore, hsuccess]
        | some v =>
            simp [hlk, hbefore] at hfail
  · rw [ite_eq_right hs] at hfail ⊢
    simp at hfail ⊢
    cases hbefore : before view key with
    | none =>
        simp [hbefore]
        simp [hs, hsuccess]
    | some v =>
        simp [hbefore] at hfail

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_CatalogLookupFailureCanRetry

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_RenameInvalidationPreservesOtherTables

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : RenameInvalidationPreservesOtherTables.Goal := by
  intro xs old fresh k h1 h2
  induction xs with
  | nil => simp [purge]
  | cons x xs ih =>
    by_cases hxk : x.1 = k
    · subst k
      have ho : (x.1.toLower != old.toLower) = true := by simp [h1]
      have hf : (x.1.toLower != fresh.toLower) = true := by simp [h2]
      change List.lookup x.1 (List.filter (fun e : String × Nat => e.1.toLower != fresh.toLower)
          (List.filter (fun e : String × Nat => e.1.toLower != old.toLower) (x :: xs))) = List.lookup x.1 (x :: xs)
      rw [List.filter_cons, ite_eq_left ho]
      rw [List.filter_cons, ite_eq_left hf]
      rw [List.lookup_cons, List.lookup_cons]
      simp only [beq_self_eq_true]
    · by_cases ho : (x.1.toLower != old.toLower) = true
      · by_cases hf : (x.1.toLower != fresh.toLower) = true
        · change List.lookup k (List.filter (fun e : String × Nat => e.1.toLower != fresh.toLower)
            (List.filter (fun e : String × Nat => e.1.toLower != old.toLower) (x :: xs))) = List.lookup k (x :: xs)
          rw [List.filter_cons, ite_eq_left ho]
          rw [List.filter_cons, ite_eq_left hf]
          rw [List.lookup_cons, List.lookup_cons]
          have hxk' : k ≠ x.1 := by simpa [eq_comm] using hxk
          have hbeq : (k == x.1) = false := by simp [hxk']
          rw [hbeq]
          exact ih
        · change List.lookup k (List.filter (fun e : String × Nat => e.1.toLower != fresh.toLower)
            (List.filter (fun e : String × Nat => e.1.toLower != old.toLower) (x :: xs))) = List.lookup k (x :: xs)
          rw [List.filter_cons, ite_eq_left ho]
          rw [List.filter_cons, ite_eq_right hf]
          rw [List.lookup_cons]
          have hxk' : k ≠ x.1 := by simpa [eq_comm] using hxk
          have hbeq : (k == x.1) = false := by simp [hxk']
          rw [hbeq]
          exact ih
      · change List.lookup k (List.filter (fun e : String × Nat => e.1.toLower != fresh.toLower)
          (List.filter (fun e : String × Nat => e.1.toLower != old.toLower) (x :: xs))) = List.lookup k (x :: xs)
        rw [List.filter_cons, ite_eq_right ho]
        rw [List.lookup_cons]
        have hxk' : k ≠ x.1 := by simpa [eq_comm] using hxk
        have hbeq : (k == x.1) = false := by simp [hxk']
        rw [hbeq]
        exact ih

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_RenameInvalidationPreservesOtherTables

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_SameLiveEpochDifferentSnapshot

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : SameLiveEpochDifferentSnapshot.Goal := by
  intro oracle c view key ownerEq epochEq snapshotNe
  have hs : (c.view == view) = false := by
    cases hb : c.view == view
    · rfl
    · have hview : c.view = view := beq_iff_eq.mp hb
      exfalso
      apply snapshotNe
      rw [← hview]
  have hsprop : ¬ ((c.view == view) = true) := by simp [hs]
  dsimp [lookup]
  rw [ite_eq_right hsprop]
  simp only [List.lookup_nil]
  cases hor : oracle view key <;> simp [hor]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_SameLiveEpochDifferentSnapshot

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_ThreadStatisticsRefinesCatalog

open TinylambOpt.ResearchGoals.DatabaseCorrectness.StatisticsCache

theorem sound : ThreadStatisticsRefinesCatalog.Goal := by
  intro oracle c view key hf
  dsimp [lookup]
  by_cases hs : c.view == view
  · rw [ite_eq_left hs]
    have hview : c.view = view := beq_iff_eq.mp hs
    cases hlk : c.entries.lookup key with
    | some hit =>
        simp [hlk]
        constructor
        · have h0 := hf key hit hlk
          simpa [hview] using h0.symm
        · intro k v hv
          have h0 := hf k v hv
          simpa [hview] using h0
    | none =>
        cases hork : oracle view key with
        | none =>
            simp [hork]
            intro k v hv
            have h0 := hf k v hv
            simpa [hview] using h0
        | some newv =>
            simp [hork]
            intro k' v' hv
            by_cases hkeq : k' = key
            · subst k'
              simp at hv
              rcases hv with hv'
              subst v'
              exact hork
            · have hbeq : (k' == key) = false := by simp [hkeq]
              have hvtail : c.entries.lookup k' = some v' := by
                rw [List.lookup_cons, hbeq] at hv
                exact hv
              have h0 := hf k' v' hvtail
              simpa [hview] using h0
  · rw [ite_eq_right hs]
    simp only [List.lookup_nil]
    cases hork : oracle view key with
    | none =>
        simp [hork]
        intro k v hv
        simp at hv
    | some newv =>
        simp [hork]
        intro k v' hv
        simp at hv
        rcases hv with ⟨rfl, rfl⟩
        exact hork

end TinylambOpt.ResearchProofs.DatabaseCorrectness.StatisticsCache_ThreadStatisticsRefinesCatalog
