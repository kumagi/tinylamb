import TinylambOpt.ResearchProofs.SharedPairs.Pair_61d1e26496
import TinylambOpt.ResearchGoals.JitKernels.ParallelMoves

/-!
**Proved: a bundle may be lowered as straight serial moves when every source
survives all earlier destinations.**
If for every prefix `ms.take i` and every remaining move `m` at position `i`,
`m`'s source register was not written by any earlier move (`freeSrc`), then
executing the bundle with `serial` — where each read sees the accumulator —
produces exactly the `parallelCopy` result, where every read comes from the
entry snapshot: by induction over the bundle, the head move's write does not
clobber any later source (discharging the clobber at the inductive step via
`List.getElem?_cons_succ` and `List.contains_cons`), so
`pcopy_read_congr` upgrades the inductive hypothesis from the updated to the
original snapshot. This is the soundness certificate for an OSR/trace-join
copy schedule that emits moves in program order without renaming or scratch
registers, guaranteeing identical transferred query values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.ParallelMoves_NoEarlierClobber
open TinylambOpt.ResearchProofs.SharedPairs.Pair_61d1e26496.V1 (pcopy pcopy_cons pcopy_eq_parallelCopy pcopy_nil put_apply put_comm put_other put_same serial_cons serial_nil)
open TinylambOpt.ResearchGoals.JitKernels.ParallelMoves











private theorem pcopy_read_congr (s₁ s₂ : File) :
    ∀ (file : File) (u : List Move), (∀ m ∈ u, s₁ m.2 = s₂ m.2) →
      pcopy s₁ file u = pcopy s₂ file u := by
  intro file u
  induction u generalizing file with
  | nil => intro _; rfl
  | cons m t ih =>
    intro h
    have hacc : put file m.1 (s₁ m.2) = put file m.1 (s₂ m.2) :=
      congrArg (put file m.1) (h m (List.mem_cons_self))
    rw [pcopy_cons, pcopy_cons, ← hacc,
      ih (put file m.1 (s₁ m.2)) (fun x hx => h x (List.mem_cons_of_mem m hx))]

theorem sound : NoEarlierClobberSchedule.Goal := by
  intro ms
  induction ms with
  | nil => intro s _; exact (serial_nil s).trans (pcopy_eq_parallelCopy s []).symm
  | cons m t ih =>
    intro s h
    have ht : ∀ i x, t[i]? = some x → freeSrc (t.take i) x = true := by
      intro i x hx
      have hc := h (i + 1) x (by rw [List.getElem?_cons_succ]; exact hx)
      rw [freeSrc, List.take_succ_cons, List.map_cons, List.contains_cons] at hc
      have hne : ¬(x.2 = m.1) := by
        intro heq
        rw [heq] at hc
        simp at hc
      rw [freeSrc]
      simp [hne] at hc ⊢
      exact hc
    rw [serial_cons, ih (put s m.1 (s m.2)) ht, pcopy_eq_parallelCopy,
      pcopy_eq_parallelCopy, pcopy_cons]
    refine pcopy_read_congr (put s m.1 (s m.2)) s (put s m.1 (s m.2)) t ?_
    intro x hx
    obtain ⟨i, hi⟩ := List.mem_iff_getElem?.mp hx
    have hc := h (i + 1) x (by rw [List.getElem?_cons_succ]; exact hi)
    rw [freeSrc, List.take_succ_cons, List.map_cons, List.contains_cons] at hc
    have hne : ¬(x.2 = m.1) := by
      intro heq
      rw [heq] at hc
      simp at hc
    exact put_other s m.1 (s m.2) x.2 hne

end TinylambOpt.ResearchProofs.JitKernels.ParallelMoves_NoEarlierClobber
