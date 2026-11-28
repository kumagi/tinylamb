import TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f
import TinylambOpt.ResearchGoals.JitKernels.ControlByteProbe

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
# FirstEmptyMasksPackedHits (proven)

A SIMD probe masks candidate lanes by the control tag before exact key
comparison.  Under coherence (every live slot's tag equals `f` of its key),
any lane dropped by the tag mask misses the key and contributes `none` to
`findSome?`; masking the scan window before the full-key pass therefore
preserves the probe result, so SQL execution may skip payload loads for
tag-mismatching lanes. -/

namespace TinylambOpt.ResearchProofs.JitKernels.ControlByteProbe_FirstEmptyMasksPackedHits
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a50ffefd0f.V1 (mem_takeWhile not_true_eq_false takeWhile_neg takeWhile_pos)
open TinylambOpt.ResearchGoals.JitKernels.ControlByteProbe


private theorem findSome?_filter (k : Nat) (l : List Slot) (p : Slot → Bool)
    (h : ∀ x ∈ l, p x = false → value k x = none) :
    (l.filter p).findSome? (value k) = l.findSome? (value k) := by
  induction l with
  | nil => rfl
  | cons a as ih =>
    by_cases hp : p a = true
    · rw [List.filter_cons, if_pos hp, List.findSome?_cons, List.findSome?_cons,
          ih (fun x hx => h x (List.mem_cons_of_mem a hx))]
    · rw [List.filter_cons, if_neg hp, List.findSome?_cons,
          h a (List.mem_cons_self) (not_true_eq_false hp),
          ih (fun x hx => h x (List.mem_cons_of_mem a hx))]




theorem sound : FirstEmptyMasksPackedHits.Goal := by
  intro xs k f hcoh
  have hdrop : ∀ x ∈ untilEmpty xs, tagHit (f k) x = false → value k x = none := by
    intro x hx hnt
    have hx' : x ∈ xs := mem_takeWhile hx
    cases x with
    | empty => rfl
    | tomb => rfl
    | live t kk v =>
      by_cases hkk : (k == kk) = true
      · have ht : t = f kk := hcoh t kk v hx'
        have htb : tagHit (f k) (.live t kk v) = true := by
          show (t == f k) = true
          rw [ht, ← LawfulBEq.eq_of_beq hkk]
          exact beq_self_eq_true _
        rw [htb] at hnt
        exact absurd hnt (by decide)
      · exact if_neg hkk
  show (untilEmpty xs).findSome? (value k) =
      ((untilEmpty xs).filter (tagHit (f k))).findSome? (value k)
  exact (findSome?_filter k (untilEmpty xs) (tagHit (f k)) hdrop).symm
