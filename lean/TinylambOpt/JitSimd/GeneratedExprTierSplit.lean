import Std

/-!
Tier-split compilation of expressions with unsupported nodes staged as host calls.

Proves `sound` (`Goal`): compiling an expression tree (`Expr`) into a stack-machine IR
sequence (`compile` / `runOps`) that lowers unsupported sub-expressions into deterministic
Tier-1 host calls preserves values, SQL NULL propagation, and the first observable error
compared to the tree-walking AST evaluator (`eval`).
-/

namespace TinylambOpt.JitSimd.GeneratedExprTierSplit

inductive Val where
  | null | num (x : Int) | err (tag : String)
  deriving DecidableEq

inductive Expr where
  | col (i : Nat)
  | konst (v : Option Int)
  | add (a b : Expr)
  | host (tag : String) (a : Expr)

/-- A deterministic stand-in for a Tier-1 host call (VARCHAR / JSON / UDF). -/
def hostFn (tag : String) (x : Int) : Val :=
  if tag == "neg" then .num (-x) else .err tag

def addVals : Val → Val → Val
  | .err t, _ => .err t
  | _, .err t => .err t
  | .null, _ => .null
  | _, .null => .null
  | .num x, .num y => .num (x + y)

def toVal : Option Int → Val
  | none => .null | some x => .num x

/-- Reference: tree-walking AST evaluator (semantic ground truth). -/
def eval : Expr → List (Option Int) → Val
  | .col i, row => match row[i]? with
      | none => .err "oob" | some v => toVal v
  | .konst v, _ => toVal v
  | .add a b, row =>
      match eval a row with
      | .err t => .err t
      | va => match eval b row with
          | .err t => .err t
          | vb => addVals va vb
  | .host tag a, row =>
      match eval a row with
      | .num x => hostFn tag x
      | v => v

/-- Generated code for the fast Tier-0 engine; unsupported nodes become host calls. -/
inductive Op where
  | push (v : Option Int) | load (i : Nat) | add | host (tag : String)

def compile : Expr → List Op
  | .col i => [.load i]
  | .konst v => [.push v]
  | .add a b => compile b ++ compile a ++ [.add]
  | .host tag a => compile a ++ [.host tag]

def runOps : List Op → List (Option Int) → List Val → Val
  | [], _, st => match st with | v :: _ => v | [] => .err "empty"
  | .push v :: ops, row, st => runOps ops row (toVal v :: st)
  | .load i :: ops, row, st =>
      let v := match row[i]? with | none => .err "oob" | some x => toVal x
      runOps ops row (v :: st)
  | .add :: ops, row, va :: vb :: st => runOps ops row (addVals va vb :: st)
  | .add :: _, _, _ => .err "stack"
  | .host tag :: ops, row, v :: st =>
      let out := match v with | .num x => hostFn tag x | other => other
      runOps ops row (out :: st)
  | .host _ :: _, _, [] => .err "stack"

/-- Staging an unsupported expression into a split stage pipeline plus host calls
    preserves values, NULL and the first error. -/
def Goal : Prop := ∀ (e : Expr) (row : List (Option Int)),
  runOps (compile e) row [] = eval e row

/-- The AST evaluator's `add` case is exactly `addVals` of the two operands:
    the error checks short-circuit, and `addVals` propagates the first error. -/
private theorem eval_add (a b : Expr) (row : List (Option Int)) :
    eval (.add a b) row = addVals (eval a row) (eval b row) := by
  cases ha : eval a row <;> cases hb : eval b row <;> simp [eval, ha, hb, addVals]

/-- Generalized stack invariant: running the compiled ops of `e`, followed by any
    continuation `ops`, leaves the value of `e` on top of the incoming stack. -/
private theorem runOps_compile_cont (e : Expr) (ops : List Op)
    (row : List (Option Int)) (st : List Val) :
    runOps (compile e ++ ops) row st = runOps ops row (eval e row :: st) := by
  induction e generalizing ops st with
  | col i =>
      simp [compile, eval, runOps]
  | konst v =>
      simp [compile, eval, runOps, toVal]
  | add a b iha ihb =>
      simp only [compile, List.append_assoc]
      rw [ihb (ops := compile a ++ ([Op.add] ++ ops)) (st := st)]
      rw [iha (ops := [Op.add] ++ ops) (st := eval b row :: st)]
      rw [eval_add]
      cases eval a row <;> cases eval b row <;> simp [runOps, addVals]
  | host tag a ih =>
      simp only [compile]
      rw [List.append_assoc]
      rw [ih (ops := [Op.host tag] ++ ops) (st := st)]
      cases h : eval a row <;> simp [runOps, eval, hostFn, h]

theorem sound : Goal := by
  intro e row
  simpa [runOps] using (runOps_compile_cont e [] row [])

example : eval (.add (.konst (some 2)) (.host "neg" (.konst (some 5)))) [] = .num (-3) := by decide
example : runOps (compile (.add (.konst (some 2)) (.host "neg" (.konst (some 5))))) [] [] = .num (-3) := by decide
example : eval (.host "upper" (.konst (some 5))) [] = .err "upper" := by decide

end TinylambOpt.JitSimd.GeneratedExprTierSplit
