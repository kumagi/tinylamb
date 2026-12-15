import TinylambOpt.Transactions.S3Durability.History

/-!
Starting the restore walk at a retained origin instead of sequence 1
(`docs/primary-s3.md`, sections 9 and 13). A manifest records the key and the
expected first record of a chunk inside the writer's confirmed contiguous
prefix. These goals state that the walk from the start of the epoch reads the
confirmed chain and then exactly the walk from that origin, and that the walk
from the origin never reads a key below it. So the chunks below the origin can
be deleted, and a restore or the seal scan of a long epoch can start at the
origin, without changing the official history.
-/

namespace TinylambOpt.ResearchGoals.S3Durability.Origin

open TinylambOpt.ResearchGoals.S3Durability.History

/-- The record position a chain expects next, starting from `lo`. -/
def nextLo : List Chunk → Nat → Nat
  | [], lo => lo
  | c :: cs, _ => nextLo cs (c.hi + 1)

namespace WalkFromOrigin
/-- When a chain `cs` is stored at consecutive keys from `s`, the walk from `s`
reads its records followed by the walk from the key after the chain. -/
def Goal : Prop :=
  ∀ (cs : List Chunk) (st : Store) (s lo fuel : Nat), Chained cs lo → Placed st s cs →
    walk (fuel + cs.length) st s lo =
      cs.flatMap Chunk.recs ++ walk fuel st (s + cs.length) (nextLo cs lo)
end WalkFromOrigin

namespace WalkIgnoresBelow
/-- The walk from key `s` reads only keys at or above `s`: deleting the chunks
below an origin does not change the walk from the origin. -/
def Goal : Prop :=
  ∀ (fuel : Nat) (st st' : Store) (s lo : Nat), (∀ j, s ≤ j → st' j = st j) →
    walk fuel st' s lo = walk fuel st s lo
end WalkIgnoresBelow

end TinylambOpt.ResearchGoals.S3Durability.Origin

namespace TinylambOpt.ResearchProofs.S3Durability.Origin

open TinylambOpt.ResearchGoals.S3Durability.History
open TinylambOpt.ResearchGoals.S3Durability.Origin

/-- The walk from the start of a stored chain reads the chain, then the walk
from the key after it. -/
theorem walk_from_origin : WalkFromOrigin.Goal := by
  unfold WalkFromOrigin.Goal
  intro cs
  induction cs with
  | nil => intro st s lo fuel _ _; simp [nextLo]
  | cons c cs ih =>
    intro st s lo fuel hch hpl
    simp only [Chained] at hch
    simp only [Placed] at hpl
    obtain ⟨hlo, hch'⟩ := hch
    obtain ⟨hst, hpl'⟩ := hpl
    have h1 : walk (fuel + cs.length + 1) st s lo =
        c.recs ++ walk (fuel + cs.length) st (s + 1) (c.hi + 1) := by
      simp [walk, hst, hlo]
    have e1 : fuel + (c :: cs).length = fuel + cs.length + 1 := by
      simp only [List.length_cons]; omega
    have e2 : s + (c :: cs).length = s + 1 + cs.length := by
      simp only [List.length_cons]; omega
    rw [e1, e2, h1, ih st (s + 1) (c.hi + 1) fuel hch' hpl']
    simp [nextLo]

/-- The walk from `s` does not depend on keys below `s`. -/
theorem walk_ignores_below : WalkIgnoresBelow.Goal := by
  unfold WalkIgnoresBelow.Goal
  intro fuel
  induction fuel with
  | zero => intro st st' s lo _; simp [walk]
  | succ n ih =>
    intro st st' s lo h
    have hrest : ∀ j, s + 1 ≤ j → st' j = st j := fun j hj => h j (by omega)
    cases hx : st s with
    | none =>
      have hx' : st' s = none := by rw [h s (Nat.le_refl s), hx]
      simp [walk, hx, hx']
    | some x =>
      have hx' : st' s = some x := by rw [h s (Nat.le_refl s), hx]
      cases x with
      | terminal => simp [walk, hx, hx']
      | chunk c =>
        by_cases hl : c.lo = lo
        · simp [walk, hx, hx', hl, ih st st' (s + 1) (c.hi + 1) hrest]
        · simp [walk, hx, hx', hl]

end TinylambOpt.ResearchProofs.S3Durability.Origin
