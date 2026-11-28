import TinylambOpt.ResearchProofs.SharedPairs.Pair_48bb20154f
import TinylambOpt.ResearchGoals.Atlas.TextExecution

/-!
SQL string predicates can use encoded or summarized text when the modeled match,
boundaries, and collation are preserved.

Proved

- `Wavelet.DictionaryGrowth` — `∀ d old more k, (∀ x ∈ old, x < 2^d) → (∀ y ∈ more, 2^d
  ≤ y ∧ y < 2^(d+1)) → k < old.length+more.length → kth (d+1) (old++more) k = if k <
  old.length then kth d old k else 2^d+kth d more (k-old.length)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Wavelet_DictionaryGrowth
open TinylambOpt.ResearchProofs.SharedPairs.Pair_48bb20154f.V1 (filter_eq_nil_of_all filter_eq_self_of_all lt_two_pow_of_testBit_false testBit_true_of_upper two_pow_pos)

open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Wavelet






theorem sound_Wavelet_DictionaryGrowth : Wavelet.DictionaryGrowth.Goal := by
  intro d old more k hold hmore hk
  have hlower : lower d (old ++ more) = old := by
    simp [lower, List.filter_append,
      filter_eq_self_of_all (fun x => !x.testBit d) old (by
        intro x hx
        have hb := Nat.testBit_lt_two_pow (hold x hx)
        simp [hb]),
      filter_eq_nil_of_all (fun x => !x.testBit d) more (by
        intro y hy
        have hyb := testBit_true_of_upper (hmore y hy).1 (hmore y hy).2
        simp [hyb])]
  have hupper : upper d (old ++ more) = more := by
    simp [upper, List.filter_append,
      filter_eq_nil_of_all (fun x => x.testBit d) old (by
        intro x hx
        exact Nat.testBit_lt_two_pow (hold x hx)),
      filter_eq_self_of_all (fun x => x.testBit d) more (by
        intro y hy
        exact testBit_true_of_upper (hmore y hy).1 (hmore y hy).2)]
  simp [kth, hlower, hupper]

end TinylambOpt.ResearchProofs.Atlas.Goal_Wavelet_DictionaryGrowth
