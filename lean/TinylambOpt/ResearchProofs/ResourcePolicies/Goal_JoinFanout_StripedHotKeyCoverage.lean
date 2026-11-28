import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e05d80386
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.StripedHotKeyCoverage.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_StripedHotKeyCoverage
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e05d80386.V1 (flatMap_absent flatMap_dist_perm perm_append_comm perm_cons_append perm_swap4 stripe_pick)
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout







/--
Stripes assigned by build-row ordinal cover every duplicate pair exactly once:
concatenating the per-stripe sub-joins permutes the unsharded pair list.
-/
theorem sound : StripedHotKeyCoverage.Goal := by
  intro rows
  induction rows with
  | zero =>
      intro probes stripes h
      rw [List.range_zero]
      simp [List.flatMap]
  | succ n ih =>
      intro probes stripes h
      rw [List.range_succ]
      simp only [List.filter_append, List.flatMap_append, List.flatMap_cons, List.flatMap_nil,
        List.append_nil]
      refine ((flatMap_dist_perm (List.range stripes)
        (fun s => ((List.range n).filter (fun i => i % stripes == s)).flatMap (fun i =>
          (List.range probes).map fun j => (i, j)))
        (fun s => ([n].filter (fun i => i % stripes == s)).flatMap (fun i =>
          (List.range probes).map fun j => (i, j)))).trans) ?_
      refine List.Perm.append (ih probes stripes h) ?_
      have hf : (fun s => ([n].filter (fun i => i % stripes == s)).flatMap (fun i =>
          (List.range probes).map fun j => (i, j))) =
          (fun s => if s == n % stripes then (List.range probes).map fun j => (n, j) else []) := by
        funext s
        cases h2 : n % stripes == s with
        | true =>
            have hflt : ([n].filter fun i => i % stripes == s) = [n] := by
              simp [List.filter_cons, List.filter_nil, h2]
            have hif : (s == n % stripes) = true := by rw [Bool.beq_comm]; exact h2
            rw [hflt, hif]
            simp [List.flatMap_cons, List.flatMap_nil]
        | false =>
            have hflt : ([n].filter fun i => i % stripes == s) = [] := by
              simp [List.filter_cons, List.filter_nil, h2]
            have hif : (s == n % stripes) = false := by rw [Bool.beq_comm]; exact h2
            rw [hflt, hif]
            simp [List.flatMap]
      rw [hf]
      rw [stripe_pick (List.range stripes) (n % stripes)
        ((List.range probes).map fun j => (n, j))
        (List.mem_range.mpr (Nat.mod_lt n h)) List.nodup_range]

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_StripedHotKeyCoverage
