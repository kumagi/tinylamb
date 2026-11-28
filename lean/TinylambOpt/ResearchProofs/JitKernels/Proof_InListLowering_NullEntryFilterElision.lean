import TinylambOpt.ResearchProofs.SharedPairs.Pair_400c86b0a3
import TinylambOpt.ResearchGoals.JitKernels.InListLowering

/-!
For the WHERE `IN` acceptance predicate (`keep`), NULL build entries are
invisible: acceptance requires an exact non-NULL match, and the `NULL`-present
branch can only yield `none`/`some false`, never `some true`. So dropping
`None` entries from the key list before the comparison chain preserves every
row's acceptance decision. The proof reduces `keep l v` to membership of the
probe in `l.filterMap id`, which is invariant under filtering away `None`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.InListLowering_NullEntryFilterElision
open TinylambOpt.ResearchProofs.SharedPairs.Pair_400c86b0a3.V1 (keep_iff_mem testNF)
open TinylambOpt.ResearchGoals.JitKernels.InListLowering



private theorem filterMap_id_filter_isSome (xs : Keys) :
    (xs.filter Option.isSome).filterMap id = xs.filterMap id := by
  induction xs with
  | nil => rfl
  | cons y rest ih =>
    cases y with
    | some a => simp [ih]
    | none => simp [ih]

theorem sound : NullEntryFilterElision.Goal := by
  intro xs v
  cases h1 : keep (xs.filter Option.isSome) v with
  | true =>
    obtain ⟨w, hv, hw⟩ := keep_iff_mem.mp h1
    have h2 : keep xs v = true := keep_iff_mem.mpr
      ⟨w, hv, filterMap_id_filter_isSome xs ▸ hw⟩
    exact h2.symm
  | false =>
    cases h2 : keep xs v with
    | true =>
      obtain ⟨w, hv, hw⟩ := keep_iff_mem.mp h2
      have this : keep (xs.filter Option.isSome) v = true := keep_iff_mem.mpr
        ⟨w, hv, (filterMap_id_filter_isSome xs).symm ▸ hw⟩
      rw [h1] at this
      exact absurd this (by decide)
    | false => rfl

end TinylambOpt.ResearchProofs.JitKernels.InListLowering_NullEntryFilterElision
