/-!
Segmented WAL replay with a merge tree (`docs/s3-branching.md`, section 7.9).
The log is cut by LSN into consecutive segments. Each segment is summarized
without knowing the state it starts from, and the summaries are merged in any
tree shape (a tournament, or a k-way merge written as nested pairs). These
goals state that applying the merged summary to the base gives the state of
replaying the whole log in order, for any segmentation and any tree whose
leaves are the segments in log order, and that filtering by the commit set
found in the first pass can be done segment by segment. Two summary kinds are
given: a last-writer-wins overlay of keys, and a page overlay that also
records whole-page drops (page destruction).
-/

namespace TinylambOpt.ResearchGoals.S3Durability.SegmentedReplay

/-- A summary kind for records of type `R` acting on states of type `S`.
`eval d` is what summary `d` does to any state, `ofRec r` summarizes one
record, `comp a b` is `a` followed by `b`, and `unit` does nothing. -/
structure Summary (R S D : Type) where
  eval : D → S → S
  ofRec : R → D
  comp : D → D → D
  unit : D

/-- The laws that make a summary kind faithful to records with effect
`apply`. -/
structure Lawful {R S D : Type} (apply : R → S → S) (M : Summary R S D) : Prop where
  eval_unit : ∀ s, M.eval M.unit s = s
  eval_ofRec : ∀ r s, M.eval (M.ofRec r) s = apply r s
  eval_comp : ∀ a b s, M.eval (M.comp a b) s = M.eval b (M.eval a s)

/-- Sequential replay of records in log order. -/
def replay {R S : Type} (apply : R → S → S) (st : S) (rs : List R) : S :=
  rs.foldl (fun s r => apply r s) st

/-- The summary of one segment: its records composed in log order, computed
without the starting state. -/
def summarize {R S D : Type} (M : Summary R S D) (rs : List R) : D :=
  rs.foldl (fun d r => M.comp d (M.ofRec r)) M.unit

/-- A merge tree: a tournament, a k-way merge written as nested pairs, or any
other shape. -/
inductive Tree (R : Type) where
  | leaf (seg : List R)
  | node (l r : Tree R)

/-- The records of the leaves, left to right. -/
def Tree.leaves {R : Type} : Tree R → List R
  | .leaf seg => seg
  | .node l r => l.leaves ++ r.leaves

/-- Change every leaf. -/
def Tree.mapLeaves {R : Type} (f : List R → List R) : Tree R → Tree R
  | .leaf seg => .leaf (f seg)
  | .node l r => .node (l.mapLeaves f) (r.mapLeaves f)

/-- Merge bottom-up: summarize each leaf, then compose each node's left
summary with its right one. -/
def merge {R S D : Type} (M : Summary R S D) : Tree R → D
  | .leaf seg => summarize M seg
  | .node l r => M.comp (merge M l) (merge M r)

namespace LastWriter

/-- A blind write: set key `key` to `val` (`none` deletes it). -/
structure Write (K V : Type) where
  key : K
  val : Option V

/-- Apply a blind write. -/
def applyWrite {K V : Type} [DecidableEq K] (w : Write K V)
    (st : K → Option V) : K → Option V :=
  fun k => if k = w.key then w.val else st k

/-- Last-writer-wins overlay: for each key, the last value the segment wrote,
or `none` if the segment did not touch the key. -/
def summary (K V : Type) [DecidableEq K] :
    Summary (Write K V) (K → Option V) (K → Option (Option V)) where
  eval d st := fun k => (d k).getD (st k)
  ofRec w := fun k => if k = w.key then some w.val else none
  comp a b := fun k => (b k).or (a k)
  unit := fun _ => none

end LastWriter

namespace PageDrop

/-- A row-page record: write a slot (insert, update, delete), or drop the
whole page (destruction; a fresh allocation also starts from an empty page). -/
inductive Rec (P Sl V : Type) where
  | set (p : P) (s : Sl) (v : Option V)
  | drop (p : P)

/-- Apply a row-page record to the slots of every page. -/
def applyRec {P Sl V : Type} [DecidableEq P] [DecidableEq Sl] :
    Rec P Sl V → (P → Sl → Option V) → (P → Sl → Option V)
  | .set p s v, st => fun q t => if q = p ∧ t = s then v else st q t
  | .drop p, st => fun q t => if q = p then none else st q t

/-- What a segment did to one page: whether it dropped the page, and the
slots it wrote after its last drop. -/
structure Delta (Sl V : Type) where
  dropped : Bool
  overlay : Sl → Option (Option V)

/-- Page overlay with drops. A later drop hides the earlier side's writes to
that page, and later writes override earlier ones. -/
def summary (P Sl V : Type) [DecidableEq P] [DecidableEq Sl] :
    Summary (Rec P Sl V) (P → Sl → Option V) (P → Delta Sl V) where
  eval d st := fun q t =>
    ((d q).overlay t).getD (if (d q).dropped then none else st q t)
  ofRec r := match r with
    | .set p s v => fun q =>
        if q = p then ⟨false, fun t => if t = s then some v else none⟩
        else ⟨false, fun _ => none⟩
    | .drop p => fun q =>
        if q = p then ⟨true, fun _ => none⟩ else ⟨false, fun _ => none⟩
  comp a b := fun q =>
    ⟨(a q).dropped || (b q).dropped,
     fun t => ((b q).overlay t).or (if (b q).dropped then none else (a q).overlay t)⟩
  unit := fun _ => ⟨false, fun _ => none⟩

end PageDrop

namespace TreeMerge
/-- For any segmentation and any merge-tree shape, applying the merged summary
to the base gives the state of replaying the whole log in order. -/
def Goal : Prop :=
  ∀ (R S D : Type) (apply : R → S → S) (M : Summary R S D), Lawful apply M →
    ∀ (t : Tree R) (st : S), M.eval (merge M t) st = replay apply st t.leaves
end TreeMerge

namespace FilteredMerge
/-- Filtering each segment by the commit set found in the first pass gives the
replay of the filtered whole log. -/
def Goal : Prop :=
  ∀ (R S D : Type) (apply : R → S → S) (M : Summary R S D), Lawful apply M →
    ∀ (keep : R → Bool) (t : Tree R) (st : S),
      M.eval (merge M (t.mapLeaves (fun seg => seg.filter keep))) st =
        replay apply st (t.leaves.filter keep)
end FilteredMerge

namespace LastWriterLawful
/-- The last-writer-wins overlay is faithful to blind writes. -/
def Goal : Prop :=
  ∀ (K V : Type) [DecidableEq K],
    Lawful (fun w st => LastWriter.applyWrite (K := K) (V := V) w st)
      (LastWriter.summary K V)
end LastWriterLawful

namespace PageDropLawful
/-- The page overlay with drops is faithful to slot writes and page drops. -/
def Goal : Prop :=
  ∀ (P Sl V : Type) [DecidableEq P] [DecidableEq Sl],
    Lawful (fun r st => PageDrop.applyRec (P := P) (Sl := Sl) (V := V) r st)
      (PageDrop.summary P Sl V)
end PageDropLawful

end TinylambOpt.ResearchGoals.S3Durability.SegmentedReplay

namespace TinylambOpt.ResearchProofs.S3Durability.SegmentedReplay

open TinylambOpt.ResearchGoals.S3Durability.SegmentedReplay

theorem replay_append {R S : Type} (apply : R → S → S) (st : S) (xs ys : List R) :
    replay apply st (xs ++ ys) = replay apply (replay apply st xs) ys := by
  simp [replay, List.foldl_append]

/-- Composing a segment's records after `d` evaluates to replaying the segment
after `d`. -/
theorem eval_foldl {R S D : Type} {apply : R → S → S} {M : Summary R S D}
    (h : Lawful apply M) :
    ∀ (rs : List R) (d : D) (st : S),
      M.eval (rs.foldl (fun d r => M.comp d (M.ofRec r)) d) st =
        replay apply (M.eval d st) rs := by
  intro rs
  induction rs with
  | nil => intro d st; simp [replay]
  | cons r rs ih =>
    intro d st
    rw [List.foldl_cons, ih]
    simp [replay, h.eval_comp, h.eval_ofRec]

theorem eval_summarize {R S D : Type} {apply : R → S → S} {M : Summary R S D}
    (h : Lawful apply M) (rs : List R) (st : S) :
    M.eval (summarize M rs) st = replay apply st rs := by
  unfold summarize
  rw [eval_foldl h, h.eval_unit]

theorem tree_merge : TreeMerge.Goal := by
  unfold TreeMerge.Goal
  intro R S D apply M h t
  induction t with
  | leaf seg => intro st; exact eval_summarize h seg st
  | node l r ihl ihr =>
    intro st
    simp only [merge, Tree.leaves]
    rw [h.eval_comp, ihl, ihr, replay_append]

theorem leaves_mapLeaves_filter {R : Type} (keep : R → Bool) (t : Tree R) :
    (t.mapLeaves (fun seg => seg.filter keep)).leaves = t.leaves.filter keep := by
  induction t with
  | leaf seg => simp [Tree.mapLeaves, Tree.leaves]
  | node l r ihl ihr => simp [Tree.mapLeaves, Tree.leaves, ihl, ihr, List.filter_append]

theorem filtered_merge : FilteredMerge.Goal := by
  unfold FilteredMerge.Goal
  intro R S D apply M h keep t st
  have hm := tree_merge
  unfold TreeMerge.Goal at hm
  rw [← leaves_mapLeaves_filter keep t]
  exact hm R S D apply M h _ st

theorem lastWriter_lawful : LastWriterLawful.Goal := by
  unfold LastWriterLawful.Goal
  intro K V _
  refine ⟨?_, ?_, ?_⟩
  · intro s; funext k; simp [LastWriter.summary]
  · intro w s; funext k
    by_cases hk : k = w.key <;> simp [LastWriter.summary, LastWriter.applyWrite, hk]
  · intro a b s; funext k
    cases hb : b k <;> simp [LastWriter.summary, hb]

theorem pageDrop_lawful : PageDropLawful.Goal := by
  unfold PageDropLawful.Goal
  intro P Sl V _ _
  refine ⟨?_, ?_, ?_⟩
  · intro s; funext q t; simp [PageDrop.summary]
  · intro r s; funext q t
    cases r with
    | set p sl v =>
      by_cases hq : q = p <;> by_cases ht : t = sl <;>
        simp [PageDrop.summary, PageDrop.applyRec, hq, ht]
    | drop p =>
      by_cases hq : q = p <;> simp [PageDrop.summary, PageDrop.applyRec, hq]
  · intro a b s; funext q t
    simp only [PageDrop.summary]
    cases hb : (b q).overlay t with
    | some x => simp
    | none =>
      by_cases hbd : (b q).dropped = true
      · simp [hbd]
      · simp [hbd]

end TinylambOpt.ResearchProofs.S3Durability.SegmentedReplay
