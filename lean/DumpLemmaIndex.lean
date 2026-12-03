import TinylambOpt
import TinylambOpt.ResearchProofs.Compression.Text_All
import TinylambOpt.ResearchProofs.Frontiers.WorkloadBases_All
import TinylambOpt.ResearchProofs.Atlas.RangePlans_All
import TinylambOpt.ResearchProofs.StorageExecution.AllGoalProofs
import TinylambOpt.ResearchProofs.JitFrontiers.AllGoalProofs
import TinylambOpt.ResearchProofs.EngineBoundaries.AllGoalProofs
import TinylambOpt.ResearchProofs.LayerContracts.AllGoalProofs
import TinylambOpt.ResearchProofs.ResourcePolicies.AllGoalProofs
import TinylambOpt.ResearchProofs.QueryRewrites.AllGoalProofs
import TinylambOpt.ProposedProofs.BenchmarkRematch.AllGoalProofs
import TinylambOpt.ResearchProofs.ClickBenchLayout.AllGoalProofs
import TinylambOpt.ResearchProofs.BenchmarkRematch.AllGoalProofs
import TinylambOpt.ResearchProofs.November26.AllGoalProofs
import TinylambOpt.ResearchProofs.Batch5.AllGoalProofs
import TinylambOpt.ResearchProofs.ClickstreamLayout.AllGoalProofs
import TinylambOpt.ResearchProofs.EngineDecisions.AllGoalProofs
import TinylambOpt.ResearchProofs.RestartRaces.AllGoalProofs
import TinylambOpt.ResearchProofs.JitKernels.AllGoalProofs
import TinylambOpt.ResearchProofs.ProposedGoals.ClickBench.AllGoalProofs
import TinylambOpt.ResearchProofs.ProposedGoals.TpcdsPart2.AllGoalProofs
import TinylambOpt.ResearchProofs.DatabaseCorrectness.AllGoalProofs
import TinylambOpt.ResearchProofs.S3Durability.AllGoalProofs
import Lean

/-!
Dumps every `TinylambOpt` constant's pretty-printed type (with fully-qualified
constant names) as JSONL for the lemma-search index. Types only — proof terms
are skipped. Regenerate via `bash scripts/rebuild_lemma_index.sh`.
-/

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
  IO.FS.createDirAll ".lake/lemma_index"
  let pid ← IO.Process.getPID
  let tmpPath : System.FilePath := s!".lake/lemma_index/.raw.jsonl.tmp.{pid}"
  let dstPath : System.FilePath := ".lake/lemma_index/raw.jsonl"
  try
    let count ← IO.FS.withFile tmpPath IO.FS.Mode.write fun h => do
      let mut count : Nat := 0
      for (name, info) in env.constants.toList do
        let some idx := env.getModuleIdxFor? name | continue
        let mod := env.header.moduleNames[idx.toNat]!
        unless (`TinylambOpt).isPrefixOf mod do continue
        let ctx : Core.Context :=
          { fileName := "<dump>", fileMap := FileMap.ofString "", maxHeartbeats := 0,
            options := Options.setBool Options.empty `pp.fullNames true }
        let st : Core.State := { env := env }
        let tyStr ←
          try
            let (s, _) ← (do
              let fmt ← ppExpr info.type
              pure fmt.pretty).run' {} |>.toIO ctx st
            pure s
          catch _ => pure "<pp-failed>"
        -- proof terms are irrelevant for theorem dedup; def bodies ARE the
        -- definition, so dump them (defs only).
        let valStr ←
          match info with
          | .defnInfo d =>
            try
              let (s, _) ← (do
                let fmt ← ppExpr d.value
                pure fmt.pretty).run' {} |>.toIO ctx st
              pure s
            catch _ => pure "<pp-failed>"
          | _ => pure ""
        h.putStrLn (Json.compress <| Json.mkObj [
          ("name", name.toString),
          ("kind", kindStr info),
          ("isPrivate", isPrivateName name),
          ("module", mod.toString),
          ("type", tyStr),
          ("value", valStr)
        ])
        count := count + 1
      h.flush
      pure count
    if count == 0 then
      throwError "DumpLemmaIndex produced 0 declarations; refusing to overwrite raw.jsonl"
    IO.FS.rename tmpPath dstPath
  catch e =>
    try IO.FS.removeFile tmpPath catch _ => pure ()
    throw e
