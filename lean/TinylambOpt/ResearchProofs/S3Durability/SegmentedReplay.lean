import TinylambOpt.ResearchGoals.S3Durability.SegmentedReplay

/-!
Proofs for segmented replay. A lawful summary turns log order into
composition order, so a merge tree evaluates to the replay of its leaves
whatever its shape. Filtering by the commit set distributes over the
segments. The last-writer-wins overlay and the page overlay with drops are
lawful.
-/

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
