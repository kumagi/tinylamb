import Std

/-!
LowControl::Run and the LLVM block graph share signed callback results.
Compare every finite trace prefix so loops back to block zero are included.
The frame and callback table are rebound on every cache hit.
-/

namespace TinylambOpt.JitSimd.LowControlRefinement

/-- Control cache entry, excluding callback addresses. -/
structure Block where
  operand : BitVec 32
  alternate : Nat

/-- Interpreter dispatch, with any out-of-range PC treated as exit. -/
def interp (count pc alt : Nat) (rc : Int) :=
  if rc < 0 then count else if rc = 0 then alt else pc+1

/-- Generated dispatch can merge the alternate exit with the negative return. -/
def native (count pc alt : Nat) (rc : Int) :=
  if alt ≥ count then (if rc > 0 then pc+1 else count)
  else if rc < 0 then count else if rc = 0 then alt else pc+1

/-- Bounded callback trace and final frame, including the call that aborts. -/
def trace {F : Type} (dispatch : Nat → Nat → Nat → Int → Nat) (code : List Block)
    (call : Nat → BitVec 32 → F → F × BitVec 32) :
    Nat → Nat → F → List Nat × F
  | 0, _, frame => ([],frame)
  | fuel+1, pc, frame => match code[pc]? with
    | none => ([],frame)
    | some b =>
      let (next,rc) := call pc b.operand frame
      let dest := dispatch code.length pc b.alternate rc.toInt
      let (events,out) := trace dispatch code call fuel dest next
      (pc :: events,out)

/-- Cached control flow works for every new frame and callback table. -/
def TraceGoal : Prop :=
  ∀ (F : Type) (code : List Block) (call : Nat → BitVec 32 → F → F × BitVec 32)
    (fuel : Nat) (frame : F),
    trace native code call fuel 0 frame = trace interp code call fuel 0 frame

/-- All out-of-bounds labels stop before invoking another callback. -/
private theorem exitTrace {F : Type} (d code call fuel pc) (frame : F)
    (h : (code : List Block).length ≤ pc) :
    trace d code call fuel pc frame = ([],frame) := by
  cases fuel <;> simp [trace,List.getElem?_eq_none h]

/-- Branch fusion only changes which out-of-range label represents exit. -/
theorem traceRefinement : TraceGoal := by
  intro F code call fuel frame
  suffices ∀ pc, trace native code call fuel pc frame = trace interp code call fuel pc frame from this 0
  induction fuel generalizing frame with
  | zero => intro pc; rfl
  | succ fuel ih =>
    intro pc
    rw [trace, trace]
    cases code[pc]? with
    | none => rfl
    | some b =>
      have eq (s : F) (rc : Int) :
          trace native code call fuel (native code.length pc b.alternate rc) s =
          trace interp code call fuel (interp code.length pc b.alternate rc) s := by
        rw [ih]
        by_cases h : b.alternate ≥ code.length
        · by_cases hz : rc = 0
          · simp [hz,native,interp,h,exitTrace _ _ _ _ _ _ h,exitTrace _ _ _ _ _ _ (Nat.le_refl code.length)]
          · by_cases hp : rc > 0
            · simp [native,interp,h,hp,hz,show ¬rc < 0 by omega]
            · simp [native,interp,h,hp,show rc < 0 by omega]
        · simp [native,interp,h]
      simp only [eq]

end TinylambOpt.JitSimd.LowControlRefinement
