import Std

/-! One VARCHAR column of a DataChunk and its optional row positions. Logical
rows can be flat or constant, nullable and empty strings are distinct. Slicing a
column must keep its collation, even when the selected rows are all NULL. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

abbrev Cell := Option String
inductive Layout where | flat (xs : List Cell) | constant (n : Nat) (x : Cell)
  deriving DecidableEq, Repr
def rows : Layout → List Cell
  | .flat xs => xs | .constant n x => List.replicate n x
def portion (c : Layout) (i n : Nat) : Layout := match c with
  | .flat xs => .flat ((xs.drop i).take n)
  | .constant size x => .constant (min n (size-i)) x
structure Chunk where
  collation : Nat
  column : Layout
  positions : Option (List Nat)
  deriving DecidableEq, Repr
def slice (c : Chunk) (start size : Nat) : Chunk :=
  {c with column := portion c.column start size,
          positions := c.positions.map (fun ids => (ids.drop start).take size)}
def unionSlice (chunks : List Layout) (off count : Nat) : List Cell :=
  match chunks with
  | [] => []
  | c::cs =>
    let part := rows (portion c off count)
    part ++ unionSlice cs (off-(rows c).length) (count-part.length)

/-- A compact constant column may be sliced before expansion, including a request wholly beyond its end. -/
def ConstantOrFlatSliceDecodesExactly.Goal : Prop := ∀ c i n,
  rows (portion c i n) = ((rows c).drop i).take n

/-- Nested views preserve positions, logical count and collation when the second view is clipped by the first. -/
def NestedChunkViewIdentity.Goal : Prop := ∀ c i n j k,
  slice (slice c i n) j k = slice c (i+j) (min k (n-j))

/-- OFFSET/LIMIT spanning several UNION ALL chunks agrees with the scalar bag in stream order. -/
def UnionAllCrossChunkLimitOffset.Goal : Prop := ∀ chunks off count,
  unionSlice chunks off count = ((chunks.flatMap rows).drop off).take count

/-- Data and physical row positions remain paired after projecting an arbitrary slice. -/
def SpillPositionsStayWithSlicedRows.Goal : Prop := ∀ c ids off n, c.positions = some ids →
  let sub := slice c off n
  (rows sub.column).zip (sub.positions.getD []) = (((rows c.column).zip ids).drop off).take n

/-- A NULL-only slice cannot infer collation from payload bytes after crossing a spill or projection boundary. -/
def NullSliceKeepsComparisonDomain.Goal : Prop := ∀ c off n, ((rows c.column).drop off |>.take n).all Option.isNone →
  let sub := slice c off n
  sub.collation = c.collation ∧ (rows sub.column).all Option.isNone

/-- A constant empty string must not be serialized as NULL when a limit lands exactly at the next chunk boundary. -/
def EmptyStringNullSliceBoundary.Goal : Prop := ∀ n m, 0 < n → 0 < m →
  unionSlice [.constant n (some ""),.constant m none] (n-1) 2 = [some "",none]

end TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlicesCommon
open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

theorem rows_portion (c : Layout) (i n : Nat) :
    rows (portion c i n) = ((rows c).drop i).take n := by
  cases c with
  | flat xs => rfl
  | constant size x =>
      change List.replicate (min n (size - i)) x = ((List.replicate size x).drop i).take n
      rw [List.drop_replicate, List.take_replicate]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlicesCommon

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_ConstantOrFlatSliceDecodesExactly

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

theorem sound : ConstantOrFlatSliceDecodesExactly.Goal := by
  intro c i n
  cases c with
  | flat xs => rfl
  | constant size x =>
      change List.replicate (min n (size - i)) x = ((List.replicate size x).drop i).take n
      rw [List.drop_replicate, List.take_replicate]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_ConstantOrFlatSliceDecodesExactly

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_EmptyStringNullSliceBoundary

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

theorem sound : EmptyStringNullSliceBoundary.Goal := by
  intro n m hn hm
  have hnm : n - (n - 1) = 1 := by omega
  have hn0 : (n - 1) - n = 0 := by omega
  have hm0 : m - 0 = m := by omega
  have h1m : 1 ≤ m := by omega
  simp [unionSlice, portion, rows, hnm, hn0, hm0, Nat.min_eq_left h1m]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_EmptyStringNullSliceBoundary

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NestedChunkViewIdentity

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

private theorem take_drop_take {α : Type} (xs : List α) (i n j k : Nat) :
    (((xs.drop i).take n).drop j).take k = (xs.drop (i + j)).take (min k (n - j)) := by
  rw [List.drop_take, List.drop_drop, List.take_take]

private theorem min_min_sub (size i n j k : Nat) :
    min k (min n (size - i) - j) = min (min k (n - j)) (size - (i + j)) := by
  rw [← Nat.sub_min_sub_right n (size - i) j, Nat.sub_sub]
  exact (Nat.min_assoc k (n - j) (size - (i + j))).symm

theorem sound : NestedChunkViewIdentity.Goal := by
  intro c i n j k
  rcases c with ⟨coll, column, positions⟩
  cases column with
  | flat xs =>
      cases positions <;> simp [slice, portion, take_drop_take]
  | constant size x =>
      cases positions <;> simp [slice, portion, min_min_sub, take_drop_take]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NestedChunkViewIdentity

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NullSliceKeepsComparisonDomain
open TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlicesCommon (rows_portion)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices


theorem sound : NullSliceKeepsComparisonDomain.Goal := by
  intro c off n h
  rcases c with ⟨coll, column, positions⟩
  simp [slice, rows_portion]
  simpa [List.all_eq_true] using h

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NullSliceKeepsComparisonDomain

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_SpillPositionsStayWithSlicedRows
open TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlicesCommon (rows_portion)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices


private theorem zip_drop_take {α β : Type} (xs : List α) (ys : List β) (off n : Nat) :
    (((xs.zip ys).drop off).take n) =
      ((xs.drop off).take n).zip ((ys.drop off).take n) := by
  rw [show (xs.zip ys).drop off = (xs.drop off).zip (ys.drop off) by
    simpa [List.zip] using (List.drop_zipWith (f := Prod.mk) (l := xs) (l' := ys) (i := off))]
  rw [show ((xs.drop off).zip (ys.drop off)).take n =
      ((xs.drop off).take n).zip ((ys.drop off).take n) by
    simpa [List.zip] using (List.take_zipWith (f := Prod.mk) (l := xs.drop off) (l' := ys.drop off) (i := n))]

theorem sound : SpillPositionsStayWithSlicedRows.Goal := by
  intro c ids off n hpos
  rcases c with ⟨coll, column, positions⟩
  change positions = some ids at hpos
  subst positions
  simp [slice, rows_portion]
  exact (zip_drop_take (rows column) ids off n).symm

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_SpillPositionsStayWithSlicedRows

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_UnionAllCrossChunkLimitOffset
open TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlicesCommon (rows_portion)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices


private theorem sub_min_count (count len : Nat) : count - min count len = count - len := by
  by_cases h : count ≤ len
  · rw [Nat.min_eq_left h]
    omega
  · have hle : len ≤ count := by omega
    rw [Nat.min_eq_right hle]

theorem sound : UnionAllCrossChunkLimitOffset.Goal := by
  intro chunks off count
  induction chunks generalizing off count with
  | nil => simp [unionSlice]
  | cons c cs ih =>
      let l := rows c
      have hpart : rows (portion c off count) = (l.drop off).take count := by
        simpa [l] using rows_portion c off count
      have hlen : ((l.drop off).take count).length = min count (l.drop off).length := by
        simp
      have hsub : count - ((l.drop off).take count).length = count - (l.drop off).length := by
        rw [hlen, sub_min_count]
      simp only [unionSlice, hpart]
      change (l.drop off).take count ++
          unionSlice cs (off - l.length) (count - ((l.drop off).take count).length) =
        ((l ++ cs.flatMap rows).drop off).take count
      rw [List.drop_append, List.take_append]
      simp only [List.length_take]
      rw [sub_min_count]
      rw [ih]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_UnionAllCrossChunkLimitOffset
