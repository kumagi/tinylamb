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
execution across `TinylambOpt.*` modules in its import closure. It rejects unexpected
`axiom` declarations, checks `opaque` and `inductive` declarations, and checks that
every imported theorem and proposition definition uses only Lean's standard sound
axioms (`propext`, `Classical.choice`, `Quot.sound`) plus Lean's compiler-generated
`_native.native_decide.ax_*` / `_native.bv_decide.ax_*` axioms, and that at least
one theorem or proposition definition is actually scanned.
-/

open Lean in
private def isDigitGroups : List Char → Bool
  | [] => false
  | c :: cs =>
    if !c.isDigit then false
    else
      let rec go (prevUnderscore : Bool) : List Char → Bool
        | [] => !prevUnderscore
        | '_' :: rest => if prevUnderscore then false else go true rest
        | ch :: rest => if ch.isDigit then go false rest else false
      go false cs

open Lean in
private def isNativeDecideAxiom (env : Environment) (ax : Name) : Bool :=
  match ax with
  | .str (.str (.str parent "_native") kind) leaf =>
    if parent == .anonymous then false
    else if kind != "native_decide" && kind != "bv_decide" then false
    else
      let validLeaf := match leaf.toList with
        | 'a' :: 'x' :: '_' :: rest => isDigitGroups rest
        | _ => false
      if !validLeaf then false
      else
        match env.find? ax with
        | some (.axiomInfo ai) =>
          ai.type.isAppOfArity ``Eq 3 &&
          (ai.type.getArg! 0).isConstOf ``Bool &&
          (ai.type.getArg! 2).isConstOf ``Bool.true &&
          (kind != "native_decide" || (ai.type.getArg! 1).isAppOf ``decide)
        | _ => false
  | _ => false

open Lean in
run_cmd do
  let env ← getEnv
  let allowedAxioms : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let mut checked : Nat := 0
  for (name, info) in env.constants.toList do
    let some idx := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[idx.toNat]!
    unless (`TinylambOpt).isPrefixOf mod do continue
    if let .axiomInfo _ := info then
      unless isNativeDecideAxiom env name do
        throwError "{mod}: unexpected axiom declaration {name}"
    if let .opaqueInfo _ := info then
      let axioms ← collectAxioms name
      for ax in axioms do
        if isNativeDecideAxiom env ax then
          continue
        unless allowedAxioms.contains ax do
          throwError "{mod}: opaque {name} depends on disallowed axiom {ax}"
    if let .inductInfo _ := info then
      let axioms ← collectAxioms name
      for ax in axioms do
        if isNativeDecideAxiom env ax then
          continue
        unless allowedAxioms.contains ax do
          throwError "{mod}: inductive {name} depends on disallowed axiom {ax}"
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
    checked := checked + 1
    let axioms ← collectAxioms name
    for ax in axioms do
      if isNativeDecideAxiom env ax then
        continue
      unless allowedAxioms.contains ax do
        throwError "{name} depends on disallowed axiom {ax}"
  if checked == 0 then
    throwError "CheckProofs scanned 0 declarations; umbrella import may be empty"
  logInfo m!"CheckProofs OK: audited {checked} theorems/proposition definitions"
