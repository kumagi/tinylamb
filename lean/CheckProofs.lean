import TinylambOpt
import flock.BuildPrepare
import flock.ClientCount
import flock.DurableCount
import flock.GatherCount
import flock.LambdaScan
import flock.PgwireCount
import flock.ReplayWire
import flock.SkewCutover
import flock.SnapshotRanges
import flock.StartFence
import flock.StreamingReplay
import Lean.Util.CollectAxioms
import Lean.Elab.Command
import Lean.Meta.Basic

/-!
Global kernel axiom audit covering every module under `TinylambOpt.*` and `flock.*`.

Guarantees:
1. Every theorem and `Prop`-valued definition under `TinylambOpt.*` or `flock.*`
   uses only Lean's standard sound axioms (`propext`, `Classical.choice`, `Quot.sound`)
   plus bounded `bv_decide` bit-vector certificates (`_native.bv_decide.ax_*`).
2. `sorryAx`, custom `axiom` declarations, and `native_decide` (`_native.native_decide.ax_*`)
   are strictly rejected (zero tolerance).
3. At least one declaration is audited in both `TinylambOpt` and `flock`, and the count
   of `bv_decide`-backed declarations cannot grow past the recorded ceiling without an
   explicit update here.
-/

open Lean in
run_cmd do
  let env ← getEnv
  let allowedAxioms : Array Name := #[``propext, ``Classical.choice, ``Quot.sound]
  let maxBvDecideDecls : Nat := 20
  let mut checkedTinylamb : Nat := 0
  let mut checkedFlock : Nat := 0
  let mut bvDecideDecls : Nat := 0
  for (name, info) in env.constants.toList do
    let some idx := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[idx.toNat]!
    let isTinylamb := (`TinylambOpt).isPrefixOf mod
    let isFlock := (`flock).isPrefixOf mod
    unless isTinylamb || isFlock do continue
    if let .axiomInfo _ := info then
      unless name.toString.contains "_native.bv_decide.ax_" do
        throwError "{mod}: disallowed axiom declaration {name}"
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
    if isTinylamb then
      checkedTinylamb := checkedTinylamb + 1
    else
      checkedFlock := checkedFlock + 1
    let axioms ← collectAxioms name
    let mut usesBvDecide := false
    for ax in axioms do
      if ax.toString.contains "_native.bv_decide.ax_" then
        usesBvDecide := true
      else if ax.toString.contains "_native.native_decide.ax_" then
        throwError "{mod}: {name} depends on disallowed native_decide axiom {ax}"
      else unless allowedAxioms.contains ax do
        throwError "{mod}: {name} depends on disallowed axiom {ax}"
    if usesBvDecide then
      bvDecideDecls := bvDecideDecls + 1
  if checkedTinylamb == 0 then
    throwError "CheckProofs scanned 0 TinylambOpt declarations; umbrella import may be empty"
  if checkedFlock == 0 then
    throwError "CheckProofs scanned 0 flock declarations; flock imports may be missing"
  if bvDecideDecls > maxBvDecideDecls then
    throwError "CheckProofs: bv_decide-backed declarations ({bvDecideDecls}) exceeded ceiling ({maxBvDecideDecls})"
  logInfo m!"CheckProofs OK: audited {checkedTinylamb + checkedFlock} declarations (TinylambOpt={checkedTinylamb}, flock={checkedFlock}, native_decide=0, bv_decide={bvDecideDecls}/{maxBvDecideDecls})"
