import Std

/-! One parent table incarnation and referencing child constraints. The catalog
gate orders reference acquisition with marking the parent as closing; old read
leases can drain after the mark. Handles carry the table incarnation. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

inductive Mode where | openTable | closing | absent
  deriving DecidableEq, Repr
structure Catalog where
  mode : Mode
  generation : Nat
  leases : List Nat
  children : List Nat
  deriving DecidableEq, Repr
def beginDrop (c : Catalog) : Option Catalog :=
  if c.mode == .openTable && c.children.isEmpty then some {c with mode := .closing} else none
def reference (c : Catalog) (child : Nat) : Option Catalog :=
  if c.mode == .openTable then some {c with children := child::c.children} else none
def acquire (c : Catalog) (owner : Nat) : Option Catalog :=
  if c.mode == .openTable then some {c with leases := owner::c.leases} else none
def release (c : Catalog) (owner gen : Nat) :=
  if c.generation == gen then {c with leases := c.leases.erase owner} else c
def finishDrop (c : Catalog) : Option Catalog :=
  if c.mode == .closing && c.leases.isEmpty then some {c with mode := .absent} else none
def abortDrop (c : Catalog) := if c.mode == .closing then {c with mode := .openTable} else c
def recreate (c : Catalog) : Option Catalog :=
  if c.mode == .absent then some ⟨.openTable,c.generation+1,[],[]⟩ else none

/-- The two serialization orders of creating a referencing child and closing its parent cannot both succeed. -/
def ForeignReferenceDropInterlock.Goal : Prop := ∀ c child,
  ((beginDrop c).bind (reference · child)) = none ∧ ((reference c child).bind beginDrop) = none

/-- Existing leases drain one acquisition at a time. A repeated acquisition by one reader still prevents drop after one release. -/
def RepeatedTableLeaseBlocksReclaim.Goal : Prop := ∀ c closing owner, beginDrop c = some closing →
  1 < c.leases.count owner → finishDrop (release closing owner c.generation) = none

/-- If every preexisting lease is released exactly once in any order, final drop succeeds with no dangling child references. -/
def QuiescentDropDrainsExactMultiset.Goal : Prop := ∀ c q (order : List Nat), beginDrop c = some q → order.Perm c.leases →
  let drained := order.foldl (fun t id => release t id c.generation) q
  ∃ gone, finishDrop drained = some gone ∧ gone.children = [] ∧ gone.mode = .absent

/-- An aborted close cannot resurrect a released lease or reopen an unrelated table incarnation. -/
def AbortedCloseKeepsConcurrentReleases.Goal : Prop := ∀ c q owner, beginDrop c = some q →
  abortDrop (release q owner q.generation) = release c owner c.generation

/-- A stale handle from a dropped table must not decrement a lease granted by the reincarnated table of the same name. -/
def RecreatedNameRejectsOldLease.Goal : Prop := ∀ old fresh held owner, recreate old = some fresh →
  acquire fresh owner = some held → release held owner old.generation = held

/-- Closing the gate for a drop prevents late readers from extending a previously established quiescence wait. -/
def NoLeaseAdmissionAfterReferenceCheck.Goal : Prop := ∀ c q owner old, beginDrop c = some q →
  acquire (release q old q.generation) owner = none

end TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_AbortedCloseKeepsConcurrentReleases

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

theorem sound : AbortedCloseKeepsConcurrentReleases.Goal := by
  intro c q owner hbegin
  rcases c with ⟨mode, gen, leases, children⟩
  cases mode <;> simp [beginDrop] at hbegin
  rcases hbegin with ⟨_, rfl⟩
  simp [abortDrop, release]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_AbortedCloseKeepsConcurrentReleases

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_ForeignReferenceDropInterlock

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

theorem sound : ForeignReferenceDropInterlock.Goal := by
  intro c child
  rcases c with ⟨mode, gen, leases, children⟩
  cases mode <;> cases children <;> simp [beginDrop, reference]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_ForeignReferenceDropInterlock

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_NoLeaseAdmissionAfterReferenceCheck

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

theorem sound : NoLeaseAdmissionAfterReferenceCheck.Goal := by
  intro c q owner old hbegin
  rcases c with ⟨mode, gen, leases, children⟩
  cases mode <;> simp [beginDrop] at hbegin
  rcases hbegin with ⟨_, rfl⟩
  simp [release, acquire]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_NoLeaseAdmissionAfterReferenceCheck

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_QuiescentDropDrainsExactMultiset

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

private theorem foldl_erase_perm (order : List Nat) :
    ∀ acc : List Nat, order.Perm acc → order.foldl (fun a x => a.erase x) acc = [] := by
  induction order with
  | nil => intro acc h; simpa using h
  | cons a tl ih =>
      intro acc h
      simp only [List.foldl_cons]
      exact ih (acc.erase a) (by simpa using h.erase a)

private theorem foldl_release_eq (order : List Nat) (c : Catalog) (gen : Nat)
    (hgen : c.generation = gen) :
    order.foldl (fun t id => release t id gen) c =
      {c with leases := order.foldl (fun ls id => ls.erase id) c.leases} := by
  induction order generalizing c with
  | nil => rfl
  | cons a tl ih =>
      have hfirst : release c a gen = {c with leases := c.leases.erase a} := by
        simp [release, hgen]
      rw [List.foldl_cons, hfirst]
      have hcgen : ({c with leases := c.leases.erase a} : Catalog).generation = gen := by
        simpa using hgen
      simpa using (ih {c with leases := c.leases.erase a} hcgen)

theorem sound : QuiescentDropDrainsExactMultiset.Goal := by
  intro c q order hbegin hperm
  rcases c with ⟨mode, gen, leases, children⟩
  cases mode <;> simp [beginDrop] at hbegin
  rcases hbegin with ⟨_, rfl⟩
  subst children
  have hleases : order.foldl (fun ls id => ls.erase id) leases = [] :=
    foldl_erase_perm order leases hperm
  have hdrained : order.foldl (fun t id => release t id gen)
      { mode := .closing, generation := gen, leases := leases, children := [] } =
      { mode := .closing, generation := gen, leases := [], children := [] } := by
    rw [foldl_release_eq]
    · simp [hleases]
    · rfl
  refine ⟨{ mode := .absent, generation := gen, leases := [], children := [] }, ?_, ?_, ?_⟩
  · simp [finishDrop, hdrained]
  · simp
  · simp

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_QuiescentDropDrainsExactMultiset

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_RecreatedNameRejectsOldLease

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

theorem sound : RecreatedNameRejectsOldLease.Goal := by
  intro old fresh held owner hrecreate hacquire
  rcases old with ⟨mode, gen, leases, children⟩
  cases mode <;> simp [recreate] at hrecreate
  subst fresh
  simp [acquire] at hacquire
  subst held
  simp [release]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_RecreatedNameRejectsOldLease

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_RepeatedTableLeaseBlocksReclaim

open TinylambOpt.ResearchGoals.DatabaseCorrectness.CatalogDrop

theorem sound : RepeatedTableLeaseBlocksReclaim.Goal := by
  intro c closing owner hbegin hcount
  rcases c with ⟨mode, gen, leases, children⟩
  cases mode <;> simp [beginDrop] at hbegin
  rcases hbegin with ⟨_, rfl⟩
  simp at hcount
  have hcnt : (leases.erase owner).count owner = leases.count owner - 1 := by
    rw [List.count_erase]
    simp
  have hnonempty : (leases.erase owner) ≠ [] := by
    intro hempty
    have hz : (leases.erase owner).count owner = 0 := by simp [hempty]
    omega
  have hfalse : (leases.erase owner).isEmpty = false := by
    cases hb : (leases.erase owner).isEmpty
    · rfl
    · exfalso
      exact hnonempty (by simpa using hb)
  simp [finishDrop, release, hfalse]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.CatalogDrop.Goal_RepeatedTableLeaseBlocksReclaim
