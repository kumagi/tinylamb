import TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d8793f9f35
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dea9c188da
import TinylambOpt.ResearchProofs.SharedPairs.Sig_233ced33e4
import TinylambOpt.ResearchProofs.SharedPairs.Sig_84566132e3

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `PercentEscape.ReverseScan` — Build the reverse scan from reversed children for
  suffix inspection.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_ReverseScan
open TinylambOpt.ResearchProofs.SharedPairs.Sig_84566132e3.V1 (gs_compile_apply gs_power_apply_of)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_233ced33e4.V1 (escape_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dea9c188da.V1 (gs_foldl_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d8793f9f35.V1 (gs_flatten_replicate_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_693cc01c4e.V1 (GsClosed gs_applyT_chain gs_chain_bound gs_compile_length gs_expand_reverse gs_length_expand gs_power_length gs_sum_replicate_nat)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape

/-! Small-input truth check: compiling the reversed rope agrees with folding
the byte-wise reverse of the expansion, for all four states. -/
private def samples : List Rope :=
  [ .lit [], .lit [37], .lit [65], .lit [37, 52], .lit [52, 37],
    .lit [37, 52, 70], .lit [65, 37, 102, 66],
    .cat (.lit [65]) (.lit [37, 52, 70]),
    .cat (.lit [37, 52]) (.lit [70, 65]),
    .cat (.lit [65, 66]) (.cat (.lit [37]) (.lit [52, 70])),
    .rep 0 (.lit [37, 52, 70]), .rep 3 (.lit [65]),
    .rep 2 (.lit [37, 52]), .rep 2 (.lit []),
    .rep 2 (.lit [37, 52, 70, 66]),
    .rep 3 (.cat (.lit [66]) (.rep 2 (.lit [37, 70]))),
    .cat (.rep 3 (.lit [65])) (.rep 2 (.lit [37, 52, 70])) ]

private def check : Bool :=
  samples.all fun x => (List.range 4).all fun q =>
    matched reader (reverse x) q == reader.accept ((expand x).reverse.foldl reader.step q)

#eval check

example : check := by native_decide









private theorem gs_compile_bound (r : Reader) (h : GsClosed r) (x : Rope) :
    ∀ q ∈ compile r x, q < r.states := by
  induction x with
  | lit s =>
      intro q hq
      simp only [compile, List.mem_map] at hq
      obtain ⟨i, hi, rfl⟩ := hq
      exact gs_foldl_closed r h s i (List.mem_range.mp hi)
  | cat a b iha ihb =>
      exact gs_chain_bound r h (compile r a) (compile r b) iha ihb
  | rep k a ih =>
      change ∀ q, q ∈ power k (compile r a) → q < r.states
      induction k using Nat.strongRecOn with
      | ind k ihk =>
          unfold power
          split
          · intro q hq
            exact List.mem_range.mp (by simpa [gs_compile_length] using hq)
          · rename_i hk
            split
            · exact gs_chain_bound r h _ _
                (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
                (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
            · exact gs_chain_bound r h (chain (power (k / 2) (compile r a))
                  (power (k / 2) (compile r a))) (compile r a)
                (gs_chain_bound r h _ _
                  (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))
                  (ihk (k / 2) (Nat.div_lt_self (by omega) (by decide)))) ih





private theorem gs_reverseScan_of_closed (r : Reader) (h : GsClosed r) :
    reverseScan r := by
  intro x q hq
  unfold matched
  rw [gs_compile_apply r h (reverse x) q hq, gs_expand_reverse]


theorem sound_ReverseScan :
    TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.PercentEscape.ReverseScan.Goal :=
  gs_reverseScan_of_closed reader escape_closed

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_PercentEscape_ReverseScan
