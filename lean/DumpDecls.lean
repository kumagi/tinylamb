import TinylambOpt
import TinylambOpt.ResearchProofs.EngineDecisions.AllGoalProofs
import TinylambOpt.ResearchProofs.ClickstreamLayout.AllGoalProofs
import TinylambOpt.ResearchProofs.RestartRaces.AllGoalProofs
import TinylambOpt.ResearchProofs.QueryRewrites.AllGoalProofs
import Lean

open Lean Meta

def kindStr : ConstantInfo → String
  | .axiomInfo _ => "axiom"
  | .defnInfo _ => "def"
  | .thmInfo _ => "theorem"
  | .opaqueInfo _ => "opaque"
  | .quotInfo _ => "quot"
  | .inductInfo _ => "inductive"
  | .ctorInfo _ => "ctor"
  | .recInfo _ => "rec"

open Lean in
run_cmd do
  let env ← getEnv
  let mut out : Array Json := #[]
  for (name, info) in env.constants.toList do
    let some _ := env.getModuleIdxFor? name | continue
    let mod := env.header.moduleNames[(env.getModuleIdxFor? name).get!.toNat]!
    unless (`TinylambOpt).isPrefixOf mod do continue
    let ctx : Core.Context := { fileName := "<dump>", fileMap := FileMap.ofString "", maxHeartbeats := 0 }
    let st : Core.State := { env := env }
    let tyStr ←
      try
        let (s, _) ← (do
          let fmt ← ppExpr info.type
          pure fmt.pretty).run' {} |>.toIO ctx st
        pure s
      catch _ => pure "<pp-failed>"
    let valStr ←
      match info with
      | .defnInfo d =>
        try
          let (s, _) ← (do
            let fmt ← ppExpr d.value
            pure fmt.pretty).run' {} |>.toIO ctx st
          pure s
        catch _ => pure "<pp-failed>"
      | .thmInfo t =>
        try
          let (s, _) ← (do
            let fmt ← ppExpr t.value
            pure fmt.pretty).run' {} |>.toIO ctx st
          pure s
        catch _ => pure "<pp-failed>"
      | _ => pure ""
    out := out.push <| Json.mkObj [
      ("name", name.toString),
      ("kind", kindStr info),
      ("isPrivate", isPrivateName name),
      ("isTheorem", info.isTheorem),
      ("module", mod.toString),
      ("type", tyStr),
      ("value", valStr)
    ]
  IO.FS.writeFile "/tmp/opencode/lean_decls.json" out.toList.toString
