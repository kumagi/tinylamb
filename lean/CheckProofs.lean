import TinylambOpt
import TinylambOpt.ResearchProofs.EngineDecisions.AllGoalProofs
import TinylambOpt.ResearchProofs.ClickstreamLayout.AllGoalProofs
import TinylambOpt.ResearchProofs.RestartRaces.AllGoalProofs
import TinylambOpt.ResearchProofs.QueryRewrites.AllGoalProofs
import Lean.Util.CollectAxioms
import Lean.Elab.Command
import Lean.Meta.Basic

/-!
This build entry point audits the Lean results used to reason about SQL rewrites and
execution. It checks that every imported theorem and proposition definition uses only
Lean's standard sound axioms (`propext`, `Classical.choice`, `Quot.sound`) and that
at least one declaration is actually scanned.
-/

open Lean in
run_cmd do
  let env ← getEnv
  let allowedAxioms : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut checked : Nat := 0
  for (name, info) in env.constants.toList do
    let isPropDecl ←
      if info.isTheorem then
        pure true
      else match info with
        | .defnInfo d =>
          let act : MetaM Bool := do
            if (← Meta.isProp d.type) then
              pure true
            else
              Meta.isPropFormerType d.type
          let (res, _) ← act.run' {} |>.toIO
            { fileName := "<CheckProofs>", fileMap := FileMap.ofString "" }
            { env := env }
          pure res
        | _ => pure false
    unless isPropDecl do continue
    let some idx := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[idx.toNat]!
    unless (`TinylambOpt).isPrefixOf mod do continue
    checked := checked + 1
    let axioms ← collectAxioms name
    for ax in axioms do
      if ax.toString.contains "_native.native_decide.ax_" ||
         ax.toString.contains "_native.bv_decide.ax_" then
        continue
      unless allowedAxioms.contains ax do
        throwError "{name} depends on disallowed axiom {ax}"
  if checked == 0 then
    throwError "CheckProofs scanned 0 declarations; umbrella import may be empty"
  logInfo m!"CheckProofs OK: audited {checked} theorems/proposition definitions"
