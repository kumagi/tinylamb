import TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f
import TinylambOpt.ResearchGoals.JitKernels.ControlByteProbe

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
# TagNegativeSkipsPayloadPage (proven)

If the tag-comparison ballot over the whole group comes back negative, the
payload page can be skipped entirely: under coherence any lane that could
answer the key query carries the ballot tag, so a unanimous `false` ballot
excludes every lane — including lanes behind tombstones — and the probe must
miss.  This licenses SQL execution to bypass payload reads on a negative
ballot. -/

namespace TinylambOpt.ResearchProofs.JitKernels.ControlByteProbe_TagNegativeSkipsPayloadPage
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f.V1 (mem_takeWhile not_true_eq_false takeWhile_neg takeWhile_pos)
open TinylambOpt.ResearchGoals.JitKernels.ControlByteProbe





theorem sound : TagNegativeSkipsPayloadPage.Goal := by
  intro xs f k hcoh hany
  cases h : probe xs k with
  | none => rfl
  | some w =>
    exfalso
    obtain ⟨x, hxu, hv⟩ : ∃ x ∈ untilEmpty xs, value k x = some w :=
      List.exists_of_findSome?_eq_some h
    have hxs : x ∈ xs := mem_takeWhile hxu
    have htg : tagHit (f k) x = true := by
      cases x with
      | empty => cases hv
      | tomb => cases hv
      | live t kk v =>
        by_cases hkk : (k == kk) = true
        · have ht : t = f kk := hcoh t kk v hxs
          show (t == f k) = true
          rw [ht, ← LawfulBEq.eq_of_beq hkk]
          exact beq_self_eq_true _
        · have : value k (.live t kk v) = none := if_neg hkk
          rw [this] at hv
          exact absurd hv (by simp)
    have hany' : xs.any (tagHit (f k)) = true := by
      rw [List.any_eq_true]
      exact ⟨x, hxs, htg⟩
    rw [hany] at hany'
    exact absurd hany' (by decide)
