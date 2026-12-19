import TinylambOpt.JitSimd.BranchlessJitCodegen

/-!
The cut-edge model describes the forward jumps accepted by ValidateBytecode.
CodegenBuilder.EmitScalar merges pending LLVM stacks with per-slot selects
and combines the activation masks with OR. The historical module name refers
to the former instruction list. The model assumes valid depths and disjoint
active incoming edges and does not verify LLVM optimization.
-/

namespace TinylambOpt.JitSimd.LowProgramSsa

/-- Incremental merging uses the latest incoming guard as the selector. -/
def merge (acc : Bool × List JitLane) (edge : CutEdge) :=
  (acc.1 || edge.cond, selectStack edge.cond edge.stk acc.2)

/-- Unique activation permits a left fold in emission order, even at a many-way join. -/
def MergeGoal : Prop :=
  ∀ (pc depth : Nat) (edges : List CutEdge),
    let incoming := edges.filter fun e => e.target == pc
    (∀ e ∈ incoming, e.stk.length = depth) →
    (incoming.filter CutEdge.cond).length ≤ 1 →
    let result := incoming.foldl merge (false, List.replicate depth ⟨0#64,true⟩)
    let ref := mergeIncoming pc depth edges
    result.1 = ref.active ∧ (ref.active = true → result.2 = ref.stk)

/-- Every emitted mask and operand must dominate its use. Entry has no operands. -/
def DominanceGoal {Row : Type} (lower : Array (DagInst Row) → List (List Nat)) : Prop :=
  ∀ p d, d 0 = 0 → ValidStackDepths p d →
    ∀ (i : Nat) (args : List Nat), (lower p)[i]? = some args → ∀ id ∈ args, id < i

/-- End-to-end obligation for the concrete SSA evaluator, including masked errors. -/
def LoweringGoal {Row : Type} (emitEval : Array (DagInst Row) → Row → Bool × List JitLane) :
    Prop :=
  ∀ p d, d 0 = 0 → ValidStackDepths p d → ∀ r,
    let ref := runPredicated p d r
    let out := emitEval p r
    out.1 = ref.1 ∧ (ref.1 = false → out.2 = ref.2)

/-- A mixed branch converts the selected INT64 payload only when non-NULL.
The conversion function denotes signed INT64 to binary64 rounding. -/
def MixedSelectGoal (convert : BitVec 64 → BitVec 64)
    (emit : Bool → JitLane → JitLane → JitLane) : Prop :=
  ∀ takeInt a b, let out := emit takeInt a b
                 out.isNull = (if takeInt then a.isNull else b.isNull) ∧
                 (out.isNull = false → out.bits = if takeInt then convert a.bits else b.bits)

/-- Whole-stack selection does not inspect the unselected stack's width. -/
private theorem select (b : Bool) (xs ys : List JitLane) :
    selectStack b xs ys = if b then xs else ys := by
  induction xs generalizing ys with
  | nil => rfl
  | cons x xs ih => cases ys <;> cases b <;> simp [selectStack, ih]

/-- Inactive edges are identities for incremental joins. -/
private theorem inactive (es : List CutEdge) (h : (es.filter CutEdge.cond).length = 0)
    (init : Bool × List JitLane) : es.foldl merge init = init := by
  induction es with
  | nil => rfl
  | cons e es ih =>
    cases he : e.cond <;> simp [he] at h
    simpa [merge,he,select] using ih (by simpa using h)

/-- A filtered left fold agrees with the reference right fold under unique activation. -/
theorem mergeCorrect : MergeGoal := by
  intro pc depth edges
  induction edges with
  | nil => simp [mergeIncoming]
  | cons e es ih =>
    intro incoming hl hu
    by_cases hit : e.target = pc
    · simp only [incoming,List.filter_cons, hit, beq_self_eq_true, ↓reduceIte] at hl hu ⊢
      cases he : e.cond with
      | false =>
        simp only [he,Bool.false_eq_true,↓reduceIte] at hu
        simpa only [mergeIncoming,hit,beq_self_eq_true,↓reduceIte,List.foldl_cons,
          merge,he,select,Bool.false_or,Bool.or_false,Bool.false_eq_true] using
          ih (fun x hx => hl x (List.mem_cons_of_mem _ hx)) hu
      | true =>
        simp only [he,↓reduceIte,List.length_cons] at hu
        rw [List.foldl_cons,inactive _ (by omega)]
        simp [mergeIncoming,hit,he,merge,select]
    · simp [incoming,hit] at hl hu
      simpa [incoming,hit,mergeIncoming] using ih (by simpa using hl) (by simpa using hu)

/-- Each SSA version stores a nullable stack per target and the sticky error flag.
None denotes an inactive guard, distinct from an active stack of SQL NULLs. -/
abbrev Pending := Nat → Option (List JitLane)

/-- Write an edge under its guard, retaining the previous value on a false mask. -/
def send (e : CutEdge) (old : Pending) : Pending :=
  fun i => if e.target == i && e.cond then some e.stk else old i

/-- Interpret the pending edge list as a vector of SSA registers. -/
def registers (es : List CutEdge) : Pending := es.foldr send (fun _ => none)

/-- A merged activation and payload represent precisely the guarded register. -/
private theorem read (es : List CutEdge) (pc d : Nat) :
    registers es pc =
      if (mergeIncoming pc d es).active then some (mergeIncoming pc d es).stk else none := by
  induction es with
  | nil => rfl
  | cons e es ih =>
    change send e (registers es) pc = _
    by_cases hit : e.target = pc <;> cases he : e.cond <;>
      simp [mergeIncoming,send,hit,he,select,ih]

/-- Consuming a register clears only the current target. -/
private theorem remaining (es : List CutEdge) (pc d : Nat) :
    registers (mergeIncoming pc d es).rem =
      fun i => if pc = i then none else registers es i := by
  induction es with
  | nil => funext i; simp [mergeIncoming,registers]
  | cons e es ih =>
    funext i
    change _ = if pc = i then none else send e (registers es) i
    by_cases hit : e.target = pc
    · simp [mergeIncoming,hit,ih,send]
      split <;> simp_all
    · have cons (xs : List CutEdge) : registers (e :: xs) = send e (registers xs) := rfl
      simp [mergeIncoming,hit,cons,ih,send]
      by_cases h : pc = i <;> simp_all

/-- A block reads one immutable state version and defines the next. The
instruction itself is the existing stack primitive, including short-circuit tests. -/
def block {Row : Type} (inst : DagInst Row) (row : Row) (pc : Nat)
    (old : Pending) (err : Bool) : Bool × Pending :=
  let rest := fun i => if pc = i then none else old i
  match old pc with
  | none => (err,rest)
  | some stk => match stepInst inst row pc stk with
    | .one bad dest xs => (err || bad,send ⟨dest,true,xs⟩ rest)
    | .two bad take (t,xs) (f,ys) =>
      (err || bad, send ⟨t,take,xs⟩ (send ⟨f,!take,ys⟩ rest))

/-- Version zero is entry. Version i+1 reads the preceding aggregate register i. -/
def operands {Row : Type} (p : Array (DagInst Row)) :=
  [] :: (List.range p.size).map (fun pc => [pc])

/-- Every state operand precedes its definition. -/
theorem dominance {Row : Type} : DominanceGoal (operands (Row := Row)) := by
  intro p d _ _ i args h id hi
  cases i with
  | zero => simp [operands] at h; subst args; contradiction
  | succ i =>
    simp [operands] at h
    grind

/-- Evaluate consecutive immutable versions; the final register stores all outputs. -/
def versions {Row : Type} (p : Array (DagInst Row)) (r : Row) (pc : Nat)
    (regs : Pending) (err : Bool) : Bool × Pending :=
  if h : pc < p.size then
    let next := block p[pc] r pc regs err
    versions p r (pc+1) next.2 next.1
  else (err,regs)
termination_by p.size - pc

/-- Each version agrees with the projection of the reference edge list. -/
private theorem simulation {Row : Type} (p : Array (DagInst Row)) (d : Nat → Nat)
    (r : Row) (pc : Nat) (es : List CutEdge) (err : Bool) :
    versions p r pc (registers es) err =
      let out := runPredLoop p d r pc es err
      (out.1, registers out.2) := by
  rw [versions,runPredLoop]
  by_cases h : pc < p.size
  · simp only [h,↓reduceDIte,block,read es pc (d pc),← remaining es pc (d pc)]
    have cons (e : CutEdge) (xs : List CutEdge) : registers (e::xs) = send e (registers xs) := rfl
    have skip (pc : Nat) (stk : List JitLane) (s : Pending) : send ⟨pc,false,stk⟩ s = s := by
      funext i; simp [send]
    rcases hs : stepInst p[pc] r pc (mergeIncoming pc (d pc) es).stk with
      ⟨bad,dest,xs⟩ | ⟨bad,take,⟨t,xs⟩,⟨f,ys⟩⟩ <;>
      cases he : (mergeIncoming pc (d pc) es).active <;>
      simp only [Bool.false_eq_true,↓reduceIte,hs,Bool.false_and,Bool.true_and,Bool.or_false] <;>
      rw [← simulation p d r (pc+1)] <;> simp [cons,skip]
  · simp [h]
termination_by p.size - pc
decreasing_by all_goals omega

/-- Read the exit register of the lowered program. -/
def emitEval {Row : Type} (p : Array (DagInst Row)) (r : Row) :=
  let out := versions p r 0 (registers [⟨0,true,[]⟩]) false
  (out.1, (out.2 p.size).getD [])

/-- The existing stack-depth proof guarantees an active exit on success. -/
theorem lowering {Row : Type} : LoweringGoal (emitEval (Row := Row)) := by
  intro p d entry valid r
  have init : UniqueActiveEdge d 0 [] [⟨0,true,[]⟩] :=
    .here [] (by simp [entry]) (by simp)
  have sim := runPredLoop_simulates_seq p d valid r 0 0 [] _ ⟨by omega,by omega⟩ init
  simp only [emitEval,simulation p d,runPredicated,read _ p.size (d p.size)]
  cases h : runSeqFrom p r 0 [] <;> simp [h] at sim <;> simp [sim]

/-- Convert only a valid selected integer. NULL payloads are unconstrained. -/
def mixed (convert : BitVec 64 → BitVec 64) (take : Bool) (a b : JitLane) : JitLane :=
  ⟨if take && !a.isNull then convert a.bits else b.bits, if take then a.isNull else b.isNull⟩

/-- Payload selection and validity use the same guard. -/
theorem mixedSelect (convert : BitVec 64 → BitVec 64) :
    MixedSelectGoal convert (mixed convert) := by
  intro take a b
  cases take <;> cases ha : a.isNull <;> simp [mixed,ha]

/-- A dictionary lookup precomputes a strict comparison on a fixed column and
literal. Either SSA operand may instead select NULL. The source bitmap remains
independent of both selection masks, even for an unused dictionary payload. -/
theorem dictionaryValidity {A : Type} (cmp : A → A → Bool) (value pattern : A)
    (sourceNull leftNull rightNull : Bool) :
    let lhs := if sourceNull || leftNull then none else some value
    let rhs := if rightNull then none else some pattern
    (lhs.bind fun x => rhs.map (cmp x)) =
      if sourceNull || (leftNull || rightNull) then none else some (cmp value pattern) := by
  cases sourceNull <;> cases leftNull <;> cases rightNull <;> rfl

end TinylambOpt.JitSimd.LowProgramSsa
