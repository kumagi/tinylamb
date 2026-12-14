/-!
Models of the S3 WAL history in `docs/primary-s3.md`. One epoch's keys
`wal/<epoch>/<seq>` form a create-only store (PutObject with
`If-None-Match: *`). A restore reads the chain of chunks from sequence 1 while
each chunk starts where the previous one ended, and stops at a free key, a seal
marker or a broken link. These goals state, for any number of records and
chunks, the facts the TLA+ model `tlaplus/S3Wal.tla` checks for small bounds:
the history a restore reads only grows, a writer's contiguous acknowledged
prefix is part of it, a seal fixes it, and acknowledging past a free key is
unsafe. They let the SQL server acknowledge COMMIT from the S3 durable LSN.
-/

namespace TinylambOpt.ResearchGoals.S3Durability.History

/-- A WAL chunk object: first and last record position, and the records. -/
structure Chunk where
  lo : Nat
  hi : Nat
  recs : List Nat
  deriving DecidableEq, Repr

/-- An object under `wal/<epoch>/<seq>`: a chunk or the epoch's seal (terminal marker). -/
inductive Obj where
  | chunk (c : Chunk)
  | terminal
  deriving DecidableEq, Repr

/-- One epoch's keys: sequence number to the stored object, if any. -/
abbrev Store := Nat → Option Obj

/-- `PutObject(If-None-Match: *)`: store `o` under `k` only if the key is free. -/
def create (st : Store) (k : Nat) (o : Obj) : Store :=
  fun j => if j = k ∧ st j = none then some o else st j

/-- The restore walk from sequence `s`, expecting the next record at `lo`.
`fuel` bounds the number of keys read. -/
def walk : Nat → Store → Nat → Nat → List Nat
  | 0, _, _, _ => []
  | fuel + 1, st, s, lo =>
    match st s with
    | some (.chunk c) => if c.lo = lo then c.recs ++ walk fuel st (s + 1) (c.hi + 1) else []
    | _ => []

/-- `cs` is a chain of chunks whose first chunk starts at `lo`. -/
def Chained : List Chunk → Nat → Prop
  | [], _ => True
  | c :: cs, lo => c.lo = lo ∧ Chained cs (c.hi + 1)

/-- `cs` is stored at consecutive keys starting at `s`. -/
def Placed (st : Store) : Nat → List Chunk → Prop
  | _, [] => True
  | s, c :: cs => st s = some (.chunk c) ∧ Placed st (s + 1) cs

namespace WalkMonotone
/-- Any conditional create (a late chunk of a dead writer, a hedged retry, a seal)
only extends what a restore reads, so the official history is append-only and a
standby may apply any prefix it has read. -/
def Goal : Prop :=
  ∀ fuel st k o s lo, walk fuel st s lo <+: walk fuel (create st k o) s lo
end WalkMonotone

namespace AckedPrefixOfficial
/-- When every chunk of a writer's contiguous acknowledged prefix is stored, its
records are a prefix of what a restore reads, whatever else lands later. -/
def Goal : Prop :=
  ∀ cs st s lo fuel, Chained cs lo → Placed st s cs → cs.length ≤ fuel →
    (cs.flatMap Chunk.recs) <+: walk fuel st s lo
end AckedPrefixOfficial

namespace SealFinal
/-- A seal stored right after a chain fixes the epoch: no later create, at any
key, changes what a restore reads. A zombie writer can no longer extend it. -/
def Goal : Prop :=
  ∀ cs st s lo fuel k o, Chained cs lo → Placed st s cs →
    st (s + cs.length) = some .terminal →
    walk fuel (create st k o) s lo = walk fuel st s lo
end SealFinal

namespace NonContiguousAck
/-- Claim (false): a stored chunk's records belong to the history even when an
earlier key of the epoch is still free. Acknowledging on any 200 is unsafe. -/
def Goal : Prop :=
  ∀ (st : Store) (c : Chunk) (fuel x : Nat), st 1 = some (.chunk c) → x ∈ c.recs →
    x ∈ walk fuel st 0 0
end NonContiguousAck

end TinylambOpt.ResearchGoals.S3Durability.History

namespace TinylambOpt.ResearchProofs.S3Durability.History

open TinylambOpt.ResearchGoals.S3Durability.History

/-- A conditional create never changes an occupied key. -/
theorem create_of_some {st : Store} {j : Nat} {x : Obj} (k : Nat) (o : Obj)
    (h : st j = some x) : create st k o j = some x := by
  simp [create, h]

/-- The restore walk only grows under conditional creates. -/
theorem walk_prefix_create (fuel : Nat) :
    ∀ (st : Store) (k : Nat) (o : Obj) (s lo : Nat),
      walk fuel st s lo <+: walk fuel (create st k o) s lo := by
  induction fuel with
  | zero => intro st k o s lo; simp [walk]
  | succ n ih =>
    intro st k o s lo
    cases hs : st s with
    | none =>
      have h1 : walk (n + 1) st s lo = [] := by simp [walk, hs]
      rw [h1]; exact List.nil_prefix
    | some x =>
      have hc : create st k o s = some x := create_of_some k o hs
      cases x with
      | terminal =>
        have h1 : walk (n + 1) st s lo = [] := by simp [walk, hs]
        rw [h1]; exact List.nil_prefix
      | chunk c =>
        by_cases hl : c.lo = lo
        · have h1 : walk (n + 1) st s lo = c.recs ++ walk n st (s + 1) (c.hi + 1) := by
            simp [walk, hs, hl]
          have h2 : walk (n + 1) (create st k o) s lo =
              c.recs ++ walk n (create st k o) (s + 1) (c.hi + 1) := by
            simp [walk, hc, hl]
          rw [h1, h2]
          exact (List.prefix_append_right_inj c.recs).mpr (ih st k o (s + 1) (c.hi + 1))
        · have h1 : walk (n + 1) st s lo = [] := by simp [walk, hs, hl]
          rw [h1]; exact List.nil_prefix

theorem walk_monotone : WalkMonotone.Goal :=
  fun fuel st k o s lo => walk_prefix_create fuel st k o s lo

/-- The records of a stored contiguous chain are a prefix of the walk. -/
theorem acked_prefix (cs : List Chunk) :
    ∀ (st : Store) (s lo fuel : Nat), Chained cs lo → Placed st s cs →
      cs.length ≤ fuel → (cs.flatMap Chunk.recs) <+: walk fuel st s lo := by
  induction cs with
  | nil => intro st s lo fuel _ _ _; simp
  | cons c cs ih =>
    intro st s lo fuel hch hpl hlen
    simp only [Chained] at hch
    simp only [Placed] at hpl
    obtain ⟨hlo, hch'⟩ := hch
    obtain ⟨hst, hpl'⟩ := hpl
    cases fuel with
    | zero => simp at hlen
    | succ n =>
      have h1 : walk (n + 1) st s lo = c.recs ++ walk n st (s + 1) (c.hi + 1) := by
        simp [walk, hst, hlo]
      have hlen' : cs.length ≤ n := by simp at hlen; omega
      rw [h1, List.flatMap_cons]
      exact (List.prefix_append_right_inj c.recs).mpr
        (ih st (s + 1) (c.hi + 1) n hch' hpl' hlen')

theorem acked_prefix_official : AckedPrefixOfficial.Goal :=
  fun cs st s lo fuel hch hpl hlen => acked_prefix cs st s lo fuel hch hpl hlen

/-- Behind a seal the walk reads only occupied keys, so no create changes it. -/
theorem seal_final (cs : List Chunk) :
    ∀ (st : Store) (s lo fuel k : Nat) (o : Obj), Chained cs lo → Placed st s cs →
      st (s + cs.length) = some .terminal →
      walk fuel (create st k o) s lo = walk fuel st s lo := by
  induction cs with
  | nil =>
    intro st s lo fuel k o _ _ hseal
    have hs : st s = some .terminal := by simpa using hseal
    have hc := create_of_some k o hs
    cases fuel with
    | zero => simp [walk]
    | succ n => simp [walk, hs, hc]
  | cons c cs ih =>
    intro st s lo fuel k o hch hpl hseal
    simp only [Chained] at hch
    simp only [Placed] at hpl
    obtain ⟨hlo, hch'⟩ := hch
    obtain ⟨hst, hpl'⟩ := hpl
    have hc := create_of_some k o hst
    cases fuel with
    | zero => simp [walk]
    | succ n =>
      have hseal' : st (s + 1 + cs.length) = some .terminal := by
        have e : s + 1 + cs.length = s + (c :: cs).length := by simp; omega
        rw [e]; exact hseal
      have ih' := ih st (s + 1) (c.hi + 1) n k o hch' hpl' hseal'
      simp [walk, hst, hc, hlo, ih']

theorem seal_final_goal : SealFinal.Goal :=
  fun cs st s lo fuel k o hch hpl hseal => seal_final cs st s lo fuel k o hch hpl hseal

/-- Counterexample: key 0 is free and key 1 holds a chunk. A restore stops at
key 0, so the chunk's record is not in the history. -/
theorem non_contiguous_ack_unsafe : ¬ NonContiguousAck.Goal := by
  intro h
  have := h (fun j => if j = 1 then some (.chunk ⟨1, 1, [7]⟩) else none)
    ⟨1, 1, [7]⟩ 3 7 (by simp) (by simp)
  simp [walk] at this

end TinylambOpt.ResearchProofs.S3Durability.History
