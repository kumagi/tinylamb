import TinylambOpt.ResearchGoals.JitFrontiers
import TinylambOpt.ResearchProofs.JitFrontiers.AllGoalProofs
import Lean.Util.CollectAxioms
import Lean.Elab.Command

/-! Coverage audit for the 1,000 JitFrontiers Goals. Reports how many Goals
are covered by a proof theorem (`Goal`) or a refutation theorem (`¬ Goal`),
and lists the uncovered ones. Also rejects `sorryAx` in registered proofs. -/

open Lean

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

run_cmd do
  let env ← getEnv
  let goalPrefix := `TinylambOpt.ResearchGoals.JitFrontiers
  let mut goals : Array Name := #[]
  for (name, _) in env.constants.toList do
    if goalPrefix.isPrefixOf name && (name.toString.splitOn ".").getLast? == some "Goal" then
      goals := goals.push name
  goals := goals.qsort (fun a b => a.toString < b.toString)
  let goalSet := Std.HashSet.ofArray goals
  let mut proven : Std.HashSet Name := {}
  let mut refuted : Std.HashSet Name := {}
  let mut bad : Array Name := #[]
  for (name, info) in env.constants.toList do
    unless info.isTheorem do continue
    let candidate : Option Name :=
      match info.type.constName? with
      | some g => some g
      | none => if info.type.isAppOf ``Not then info.type.appArg!.constName? else none
    match candidate with
    | some g =>
      if goalSet.contains g then
        let axs ← collectAxioms name
        if axs.contains ``sorryAx then bad := bad.push name
        for ax in axs do
          unless (isNativeDecideAxiom env ax ||
            ax = ``propext || ax = ``Classical.choice || ax = ``Quot.sound) do
            bad := bad.push name
        if info.type.isAppOf ``Not then refuted := refuted.insert g else proven := proven.insert g
    | none => pure ()
  let missing := goals.filter (fun g => !proven.contains g && !refuted.contains g)
  let conflicts := goals.filter (fun g => proven.contains g && refuted.contains g)
  logInfo m!"JitFrontiers audit: {goals.size} goals, {proven.size} proven, {refuted.size} refuted, {missing.size} missing, {conflicts.size} conflicts, {bad.size} bad-axiom"
  for g in missing do logInfo m!"MISSING {g}"
  for g in conflicts do logInfo m!"CONFLICT {g}"
  for n in bad do logInfo m!"BADAX {n}"
  if !missing.isEmpty || !conflicts.isEmpty || !bad.isEmpty then
    throwError "JitFrontiers audit failed"
