/-!
The reply barrier of `docs/primary-s3.md`: when a SQL reply may leave the
server. A commit is visible (MVCC publish) before its WAL is durable. Each
published commit first raises the published-modification LSN of every object it
changed (a table heap, an index tree, a catalog tree). A statement waits until
the durable LSN reaches the largest such LSN over the objects it read. These
goals state that this target covers every visible commit on those objects, so a
reply that observed a row's absence through an index still waits for the
deleting commit, and that the target never waits for WAL that no published
commit wrote. `tlaplus/ReplyBarrier.tla` checks the same rule against the
existing per-version rule.
-/

namespace TinylambOpt.ResearchGoals.S3Durability.Barrier

/-- A published commit: the end LSN of its commit record and the objects it
modified. -/
structure Commit where
  lsn : Nat
  objs : List Nat
  deriving DecidableEq, Repr

/-- Published-modification LSN of object `o` after the commits in `raised`. -/
def modLsn (raised : List Commit) (o : Nat) : Nat :=
  raised.foldl (fun m c => max m (if o ∈ c.objs then c.lsn else 0)) 0

/-- The reply target: the largest modification LSN over the objects read. -/
def target (raised : List Commit) (read : List Nat) : Nat :=
  read.foldl (fun m o => max m (modLsn raised o)) 0

/-- The highest commit LSN among the raised commits. -/
def maxLsn (raised : List Commit) : Nat :=
  raised.foldl (fun m c => max m c.lsn) 0

namespace ModLsnComplete
/-- Raise before visible: every commit the snapshot sees has raised its LSN.
Then the target covers each visible commit that changed an object read. -/
def Goal : Prop :=
  ∀ (raised vis : List Commit) (read : List Nat), (∀ c ∈ vis, c ∈ raised) →
    ∀ c ∈ vis, ∀ o ∈ read, o ∈ c.objs → c.lsn ≤ target raised read
end ModLsnComplete

namespace ReplyRevealsOnlyDurable
/-- With a durable prefix at least the target, every visible commit on an object
the reply depends on is durable when the reply leaves. -/
def Goal : Prop :=
  ∀ (raised vis : List Commit) (read : List Nat) (durable : Nat),
    (∀ c ∈ vis, c ∈ raised) → target raised read ≤ durable →
    ∀ c ∈ vis, ∀ o ∈ read, o ∈ c.objs → c.lsn ≤ durable
end ReplyRevealsOnlyDurable

namespace TargetWithinPublished
/-- The target never exceeds the highest raised commit LSN: unlike waiting for
the buffered WAL end, a read never waits for records of unfinished
transactions or of commits published after the snapshot. -/
def Goal : Prop := ∀ raised read, target raised read ≤ maxLsn raised
end TargetWithinPublished

end TinylambOpt.ResearchGoals.S3Durability.Barrier

namespace TinylambOpt.ResearchProofs.S3Durability.Barrier

open TinylambOpt.ResearchGoals.S3Durability.Barrier

/-- A left fold of `max` never goes below its initial value. -/
theorem init_le_foldl_max {α : Type} (f : α → Nat) :
    ∀ (l : List α) (init : Nat), init ≤ l.foldl (fun m y => max m (f y)) init
  | [], _ => Nat.le_refl _
  | y :: l, init =>
    Nat.le_trans (Nat.le_max_left init (f y)) (init_le_foldl_max f l (max init (f y)))

/-- Every term of the fold is below its result. -/
theorem le_foldl_max {α : Type} (f : α → Nat) :
    ∀ (l : List α) (init : Nat) (x : α), x ∈ l → f x ≤ l.foldl (fun m y => max m (f y)) init
  | y :: l, init, x, h => by
    cases h with
    | head =>
      exact Nat.le_trans (Nat.le_max_right init (f y)) (init_le_foldl_max f l _)
    | tail _ h' => exact le_foldl_max f l (max init (f y)) x h'

/-- The fold stays below any bound of its initial value and all its terms. -/
theorem foldl_max_le {α : Type} (f : α → Nat) (B : Nat) :
    ∀ (l : List α) (init : Nat), init ≤ B → (∀ y ∈ l, f y ≤ B) →
      l.foldl (fun m y => max m (f y)) init ≤ B
  | [], _, hi, _ => hi
  | y :: l, init, hi, hy =>
    foldl_max_le f B l (max init (f y))
      (Nat.max_le.mpr ⟨hi, hy y (List.mem_cons_self ..)⟩)
      (fun z hz => hy z (List.mem_cons_of_mem y hz))

theorem lsn_le_modLsn (raised : List Commit) (c : Commit) (o : Nat)
    (hc : c ∈ raised) (ho : o ∈ c.objs) : c.lsn ≤ modLsn raised o := by
  have := le_foldl_max (fun c => if o ∈ c.objs then c.lsn else 0) raised 0 c hc
  simpa [modLsn, ho] using this

theorem modLsn_le_target (raised : List Commit) (read : List Nat) (o : Nat)
    (ho : o ∈ read) : modLsn raised o ≤ target raised read :=
  le_foldl_max (modLsn raised) read 0 o ho

theorem mod_lsn_complete : ModLsnComplete.Goal := by
  intro raised vis read hraised c hc o ho hobj
  exact Nat.le_trans (lsn_le_modLsn raised c o (hraised c hc) hobj)
    (modLsn_le_target raised read o ho)

theorem reply_reveals_only_durable : ReplyRevealsOnlyDurable.Goal := by
  intro raised vis read durable hraised hdur c hc o ho hobj
  exact Nat.le_trans (mod_lsn_complete raised vis read hraised c hc o ho hobj) hdur

theorem modLsn_le_maxLsn (raised : List Commit) (o : Nat) :
    modLsn raised o ≤ maxLsn raised := by
  apply foldl_max_le _ _ raised 0 (Nat.zero_le _)
  intro c hc
  have hc' : c.lsn ≤ maxLsn raised := le_foldl_max (fun c => c.lsn) raised 0 c hc
  by_cases ho : o ∈ c.objs
  · simpa [ho] using hc'
  · simp [ho]

theorem target_within_published : TargetWithinPublished.Goal := by
  intro raised read
  exact foldl_max_le _ _ read 0 (Nat.zero_le _) (fun o _ => modLsn_le_maxLsn raised o)

end TinylambOpt.ResearchProofs.S3Durability.Barrier
