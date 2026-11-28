import TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9
import TinylambOpt.ResearchGoals.Compression.TemporalText
import TinylambOpt.ResearchGoals.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Text

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_188a52c310
open TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9.V1 (digits_inj digits_paint lval lval_append_singleton lval_digits_lt mapM_length valueAux_eq value_cons value_decDigits value_lt_pow value_rev)
open TinylambOpt.ResearchGoals.Compression.TemporalText
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Text (Words)

namespace V1
theorem digits_spec (fmt : List (Option Nat)) (s : Bytes) (ds : List Nat)
    (h : digits fmt s = some ds) :
    s.length = fmt.length ∧ ds.length = (fmt.filter (fun x => x.isNone)).length ∧
      ∀ d ∈ ds, d < 10 := by
  induction fmt generalizing s ds with
  | nil =>
      cases s with
      | nil =>
          simp [digits] at h
          subst ds
          simp
      | cons b bs => simp [digits] at h
  | cons f fmt ih =>
      cases s with
      | nil => simp [digits] at h
      | cons b bs =>
          cases f with
          | none =>
              simp [digits] at h
              rcases h with ⟨hcond, ds', hd, rfl⟩
              have ih' := ih bs ds' hd
              simp only [List.length_cons, List.filter_cons, Option.isNone_none, ite_true,
                List.length_cons]
              constructor
              · omega
              constructor
              · omega
              · intro d hdmem
                simp only [List.mem_cons] at hdmem
                rcases hdmem with rfl | hdmem
                · omega
                · exact ih'.2.2 d hdmem
          | some t =>
              simp [digits] at h
              rcases h with ⟨ht, hd⟩
              have ih' := ih bs ds hd
              simpa [Option.isNone_some] using ih'

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_188a52c310
