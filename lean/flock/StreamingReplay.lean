import flock.ReplayWire
import flock.SkewCutover

/-!
# Streaming Prepare validation

The wire reader folds fields directly into a key cursor. Lists in the refinement
statements describe the remaining logical stream. They are never built by the
wire reader. The theorem compares decisions for arbitrary bytes, including
malformed tails, against the original expanding decoder and coverage check.
-/
namespace Flock.StreamingReplay
open ReplayWire SkewCutover

private abbrev Parser (α : Type) := Bytes → Option (α × Bytes)

/-- Consume a declared count, keeping only the accumulator and unread suffix. -/
def repeatRead {S : Type} (step : S → Parser S) : Nat → S → Parser S
  | 0, s, bs => some (s, bs)
  | n+1, s, bs => do
    let (s', rest) ← step s bs
    repeatRead step n s' rest

private theorem fuse {S A : Type} (get : Parser A) (step : S → Parser S)
    (act : S → A → Option S)
    (one : ∀ s bs, step s bs = (get bs).bind fun (a, rest) =>
      (act s a).map (·, rest)) (n : Nat) (s : S) (bs : Bytes) :
    repeatRead step n s bs = (readMany get n bs).bind fun (xs, rest) =>
      (xs.foldlM act s).map (·, rest) := by
  induction n generalizing s bs with
  | zero => rfl
  | succ n ih =>
    simp only [repeatRead, readMany, one]
    cases hg : get bs with
    | none => simp
    | some v =>
      obtain ⟨a,t⟩ := v
      cases ha : act s a <;> cases ht : readMany get n t <;>
        simp_all [List.foldlM_cons, Option.bind_eq_bind]

private def advance {S : Type} (visit : S → Position → Option S) (b : Nat) :
    Nat → Nat → S → Option S
  | _, 0, s => some s
  | r, n+1, s => (visit s (b,r)).bind (advance visit b (r+1) n)

private theorem advance_spec {S : Type} (visit : S → Position → Option S)
    (b r n : Nat) (s : S) : advance visit b r n s =
      ((List.range' r n).map (b, ·)).foldlM visit s := by
  induction n generalizing r s with
  | zero => rfl
  | succ n ih => cases h : visit s (b,r) <;> simp [advance,List.range'_succ,List.foldlM_cons,h,ih]

private def localOK (sizes : List Nat) : Entry → Bool
  | .span b lo hi => (sizes[b]?).any (fun rows => lo < hi && hi <= rows)
  | .selection b xs => !xs.isEmpty && (sizes[b]?).any (fun rows => xs.all (· < rows))

private def rowsOf (e : Entry) := positions [e]

/-- Read a span with two counters, or consume a selection one wire word at a time. -/
def streamEntry {S : Type} (sizes : List Nat) (visit : S → Position → Option S)
    (s : S) : Parser S
  | [] => none
  | tag :: bs => do
    let (b, t) ← read32 bs
    let (x, u) ← read32 t
    let rows ← sizes[b]?
    if tag == 0 then
      let (hi, v) ← read32 u
      guard (x < hi && hi <= rows)
      return (← advance visit b x (hi-x) s, v)
    else if tag == 1 && x != 0 then
      repeatRead (fun st input => do
        let (r, rest) ← read32 input
        guard (r < rows)
        return (← visit st (b,r), rest)) x s u
    else none

private theorem vector_spec {S : Type} (visit : S → Position → Option S)
    (b rows : Nat) (xs : List Nat) (s : S) :
    xs.foldlM (fun st r => if r < rows then visit st (b,r) else none) s =
    (if xs.all (· < rows) then (xs.map (b, ·)).foldlM visit s else none) := by
  induction xs generalizing s with
  | nil => rfl
  | cons r rs ih =>
    by_cases h : r < rows <;> simp [List.foldlM_cons, h, bind, ih]
    split <;> simp

private theorem readMany_length {A : Type} (get : Parser A) (n : Nat) (bs : Bytes)
    {xs : List A} {rest : Bytes} (h : readMany get n bs = some (xs,rest)) :
    xs.length = n := by
  induction n generalizing bs xs with
  | zero => simp_all [readMany]
  | succ n ih =>
    cases hg : get bs with
    | none => simp [readMany,hg] at h
    | some p =>
      cases ht : readMany get n p.2 with
      | none => simp [readMany,hg,ht] at h
      | some q =>
        obtain ⟨ys,t⟩ := q
        simp [readMany,hg,ht] at h
        obtain ⟨rfl,rfl⟩ := h
        simp [ih _ ht]

private def actEntry {S : Type} (sizes : List Nat) (visit : S → Position → Option S)
    (s : S) (e : Entry) : Option S :=
  if localOK sizes e then (rowsOf e).foldlM visit s else none

private theorem entry_spec {S : Type} (sizes : List Nat) (visit : S → Position → Option S)
    (s : S) (bs : Bytes) : streamEntry sizes visit s bs =
    (readEntry bs).bind fun (e,rest) => (actEntry sizes visit s e).map (·,rest) := by
  cases bs with
  | nil => rfl
  | cons tag bs =>
    cases hb : read32 bs with
    | none => simp [streamEntry,readEntry,hb]
    | some p =>
      obtain ⟨b,t⟩ := p
      cases hx : read32 t with
      | none => simp [streamEntry,readEntry,hb,hx]
      | some q =>
        obtain ⟨x,u⟩ := q
        by_cases h0 : tag = 0
        · cases hh : read32 u <;> cases hr : sizes[b]? <;>
            simp [streamEntry,readEntry,hb,hx,h0,hr,hh,actEntry,localOK,rowsOf,
              positions,advance_spec,guard,bind, Option.map_eq_bind]
          split <;> simp_all <;> rfl
        · by_cases h1 : tag = 1
          · subst tag
            cases x with
            | zero => simp [streamEntry,readEntry,hb,hx,readMany,actEntry,localOK,bind]
            | succ n =>
              cases hr : sizes[b]? with
              | none => cases hm : readMany read32 (n+1) u <;>
                          simp [streamEntry,readEntry,hb,hx,hr,hm,actEntry,localOK]
              | some rows =>
                simp [streamEntry,readEntry,hb,hx,hr]
                rw [fuse read32 _ (fun st r => if r < rows then visit st (b,r) else none)]
                · cases hm : readMany read32 (n+1) u with
                  | none => rfl
                  | some pair =>
                    obtain ⟨xs,rest⟩ := pair
                    have hn : xs ≠ [] := by
                      have := readMany_length _ _ _ hm
                      intro he
                      simp [he] at this
                    simp [vector_spec,actEntry,localOK,hr,hn,rowsOf,positions]
                · intro st input
                  cases hw : read32 input <;> simp [guard, Option.map_eq_bind]
                  split <;> simp_all <;> rfl
          · simp [streamEntry,readEntry,hb,h0,h1,bind]

private def before (p q : Position) : Bool :=
  p.1 < q.1 || (p.1 == q.1 && p.2 < q.2)

private def ordered (ps : List Position) :=
  (ps.zip ps.tail).all fun (p,q) => before p q

private def follows (prev : Option Position) (ps : List Position) :=
  match prev, ps with
  | some p, q :: _ => before p q
  | _, _ => true

/-- The abstract input operation pulls one hot occurrence from the current
    owner's portion of the sealed key scan. -/
abbrev Pull (K : Type) := K → Option (Position × K)

private def visit {K : Type} (pull : Pull K) (s : Option Position × K) (p : Position) :
    Option (Option Position × K) := do
  let (q,k) ← pull s.2
  guard (q == p && (s.1.all (before · p)))
  return (some p,k)

private theorem entries_fold {S : Type} (sizes : List Nat) (op : S → Position → Option S)
    (es : List Entry) (s : S) : es.foldlM (actEntry sizes op) s =
    (if es.all (localOK sizes) then (positions es).foldlM op s else none) := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    have happ : positions (e :: es) = rowsOf e ++ positions es := by
      simp [positions,rowsOf]
    simp only [List.foldlM_cons,actEntry,happ,List.all_cons,List.foldlM_append]
    cases h : localOK sizes e <;> cases h' : es.all (localOK sizes) <;>
      cases hv : (rowsOf e).foldlM op s <;> simp [ih,h']

/-- Verify one descriptor and hand back the advanced source cursor only after
    the entries and bytes end together. The caller checks owner exhaustion. -/
def consume {K : Type} (ctx : Context) (sizes : List Nat) (pull : Pull K) (k : K)
    (bs : Bytes) : Option K := do
  guard (bs.take (header ctx).length == header ctx)
  let (n,t) ← read32 (bs.drop (header ctx).length)
  let ((_,k'),rest) ← repeatRead (streamEntry sizes (visit pull)) n (none,k) t
  guard rest.isEmpty
  return k'

private theorem ordered_cons (p : Position) (ps : List Position) :
    ordered (p :: ps) = (follows (some p) ps && ordered ps) := by
  cases ps <;> simp [ordered,follows]

private theorem fold_view {K : Type} (pull : Pull K) (view : K → List Position)
    (law : ∀ k, (pull k).map (fun (p,t) => p :: view t) =
      (view k).head?.map (fun _ => view k))
    (ps : List Position) (k : K) (prev : Option Position) :
    ((ps.foldlM (visit pull) (prev,k)).map (fun s => view s.2)) =
      (if follows prev ps && ordered ps && (view k).take ps.length == ps &&
        ps.length ≤ (view k).length then some ((view k).drop ps.length) else none) := by
  induction ps generalizing k prev with
  | nil => simp [follows,ordered]
  | cons p ps ih =>
    have h := law k
    cases hv : view k <;> cases hp : pull k <;> simp [hp,hv] at h
    case nil.none =>
      simp [List.foldlM_cons, visit,hp]
    case cons.some q qs v =>
      obtain ⟨r,t⟩ := v
      obtain ⟨rfl,ht⟩ := h
      by_cases he : r = p <;> cases prev with
      | none => simp_all [List.foldlM_cons,visit,guard,follows,ordered_cons,and_comm] <;> simp [failure, Alternative.failure]
      | some z =>
        cases hz : before z p <;>
          simp_all [List.foldlM_cons,visit,guard,follows,ordered_cons,and_comm] <;> simp [failure, Alternative.failure]

private abbrev PullLaw {K : Type} (pull : Pull K) (view : K → List Position) :=
  ∀ k, (pull k).map (fun (p,t) => p :: view t) = (view k).head?.map (fun _ => view k)

private theorem end_view {K : Type} {pull : Pull K} {view : K → List Position}
    (law : PullLaw pull view) (k : K) : (pull k).isNone = (view k).isEmpty := by
  have h := law k
  cases hv : view k <;> cases hp : pull k <;> simp_all

private theorem fold_complete {K : Type} (pull : Pull K) (view : K → List Position)
    (law : PullLaw pull view) (ps : List Position) (k : K) :
    ((ps.foldlM (visit pull) (none,k)).any (fun s => (pull s.2).isNone)) =
    (ordered ps && view k == ps) := by
  have hv := fold_view pull view law ps k none
  have aux : ∀ (v : Option (Option Position × K)),
      v.any (fun s => (pull s.2).isNone) =
        (v.map (fun s => view s.2)).any List.isEmpty := by
    intro v
    cases v <;> simp [end_view law]
  rw [aux,hv]
  simp only [follows, Bool.true_and]
  split
  · rename_i h
    simp at h
    obtain ⟨⟨ho,ht⟩,hl⟩ := h
    simp [ho]
    apply Bool.eq_iff_iff.mpr
    simp
    constructor
    · intro he
      have eq := List.take_append_drop ps.length (view k)
      rw [ht, List.drop_eq_nil_of_le he, List.append_nil] at eq
      exact eq.symm
    · rintro rfl
      exact Nat.le_refl _
  · rename_i h
    cases ho : ordered ps <;> simp_all
    intro he
    simp [he] at h

/-- The exact byte frame and the assigned slice of the key stream must both end. -/
def checkOwner {K : Type} (ctx : Context) (sizes : List Nat) (pull : Pull K)
    (k : K) (bs : Bytes) := (consume ctx sizes pull k bs).any (fun t => (pull t).isNone)

private theorem formed_eq (sizes : List Nat) (es : List Entry) :
    wellFormed sizes es = (es.all (localOK sizes) && ordered (positions es)) := by
  simp [wellFormed,ordered,before, ← Nat.beq_eq]
  rfl

/-- For every byte string, comparison against a faithful key cursor agrees with
    full decoding followed by exact list equality, including rejection. -/
theorem owner_equiv {K : Type} (ctx : Context) (sizes : List Nat) (pull : Pull K)
    (view : K → List Position) (law : PullLaw pull view) (k : K) (bs : Bytes) :
    checkOwner ctx sizes pull k bs =
      (decode ctx sizes bs).any (fun es => view k == positions es) := by
  unfold checkOwner consume decode
  by_cases hh : bs.take (header ctx).length = header ctx
  · cases hn : read32 (bs.drop (header ctx).length) with
    | none => simp [hh,guard]
    | some v =>
      obtain ⟨n,t⟩ := v
      simp [hh,guard]
      rw [fuse readEntry _ _ (entry_spec sizes (visit pull))]
      cases he : readMany readEntry n t with
      | none => rfl
      | some v =>
        obtain ⟨es,rest⟩ := v
        dsimp only [Option.bind]
        simp only [entries_fold,formed_eq]
        cases hl : es.all (localOK sizes) <;> cases hr : rest.isEmpty <;>
          cases ho : ordered (positions es) <;>
          cases hv : (positions es).foldlM (visit pull) (none,k) <;>
          have hf := fold_complete pull view law (positions es) k <;>
          simp_all [failure]
  · simp [hh,guard,failure]

/-- A physical cursor inside a manifest, with a count of subsequent blocks. -/
structure KeyCursor where
  block : Nat
  row : Nat
  remaining : Nat
  later : Nat

private def rowView (blocks : Blocks) (b r n : Nat) :=
  ((List.range' r n).filter (fun i => blocks[b]![i]? == some (some 42))).map (b, ·)

private def blockView (blocks : Blocks) (b n : Nat) :=
  (List.range' b n).flatMap fun i => rowView blocks i 0 blocks[i]!.length

private def keyView (blocks : Blocks) (k : KeyCursor) :=
  rowView blocks k.block k.row k.remaining ++ blockView blocks (k.block+1) k.later

private def seek (blocks : Blocks) (b : Nat) : Nat → Nat → Option (Nat × Nat)
  | _, 0 => none
  | r, n+1 => if blocks[b]![r]? == some (some 42) then some (r,n)
              else seek blocks b (r+1) n

private theorem seek_view (blocks : Blocks) (b r n : Nat) :
    match seek blocks b r n with
    | none => rowView blocks b r n = []
    | some (i,m) => rowView blocks b r n = (b,i) :: rowView blocks b (i+1) m := by
  induction n generalizing r with
  | zero => rfl
  | succ n ih =>
    by_cases h : blocks[b]![r]? = some (some 42)
    · simp only [seek,beq_iff_eq,h,ite_true,rowView,List.range'_succ,List.filter_cons,List.map_cons]
    · simpa only [seek,beq_iff_eq,h,ite_false,rowView,List.range'_succ,List.filter_cons] using ih (r+1)

private def nextKey (blocks : Blocks) (b r n : Nat) :
    Nat → Option (Position × KeyCursor)
  | 0 => (seek blocks b r n).map fun (i,m) => ((b,i),⟨b,i+1,m,0⟩)
  | more+1 => match seek blocks b r n with
    | some (i,m) => some ((b,i),⟨b,i+1,m,more+1⟩)
    | none => nextKey blocks (b+1) 0 blocks[b+1]!.length more

private def keyPull (blocks : Blocks) : Pull KeyCursor := fun k =>
  nextKey blocks k.block k.row k.remaining k.later

private theorem key_law (blocks : Blocks) : PullLaw (keyPull blocks) (keyView blocks) := by
  rintro ⟨b,r,n,l⟩
  induction l generalizing b r n with
  | zero =>
    have h := seek_view blocks b r n
    cases hs : seek blocks b r n <;> simp_all [keyPull,keyView,nextKey,blockView]
  | succ l ih =>
    have h := seek_view blocks b r n
    cases hs : seek blocks b r n with
    | some v => simp_all [keyPull,keyView,nextKey]
    | none =>
      simp [hs] at h
      simpa [keyPull,keyView,nextKey,hs,h,blockView,List.range'_succ] using
        ih (b+1) 0 blocks[b+1]!.length

private def initial (blocks : Blocks) : KeyCursor :=
  ⟨0,0,(blocks.head?.map List.length).getD 0,blocks.length-1⟩

private theorem initial_view (blocks : Blocks) : keyView blocks (initial blocks) = reference blocks := by
  cases blocks with
  | nil => rfl
  | cons rows rest =>
    simp [initial,keyView,reference,hotOffsets,rowView,blockView,List.range_eq_range',
      List.range'_succ]

/-- Remember how many occurrences are left before cut. The underlying key
    cursor can resume at the next physical row in the same block. -/
private def capped {K : Type} (pull : Pull K) : Pull (Nat × K)
  | (0,_) => none
  | (n+1,k) => (pull k).map fun (p,t) => (p,(n,t))

private theorem capped_law {K : Type} (pull : Pull K) (view : K → List Position)
    (law : PullLaw pull view) :
    PullLaw (capped pull) (fun (n,k) => (view k).take n) := by
  rintro ⟨n,k⟩
  have h := law k
  cases n <;> cases hv : view k <;> cases hp : pull k <;>
    simp_all [capped]

/-- Advance the same scan to the cut. This also specifies the starting cursor
    of H1 independently of any information in either descriptor. -/
private def skip {K : Type} (pull : Pull K) : Nat → K → K
  | 0,k => k
  | n+1,k => match pull k with
    | some (_,t) => skip pull n t
    | none => k

private theorem skip_view {K : Type} (pull : Pull K) (view : K → List Position)
    (law : PullLaw pull view) (n : Nat) (k : K) :
    view (skip pull n k) = (view k).drop n := by
  induction n generalizing k with
  | zero => rfl
  | succ n ih =>
    have h := law k
    cases hv : view k <;> cases hp : pull k <;> simp_all [skip]

private theorem fold_preserves {A S I : Type} (op : S → A → Option S) (inv : S → I)
    (step : ∀ s a t, op s a = some t → inv t = inv s)
    (xs : List A) (s t : S) (ok : xs.foldlM op s = some t) : inv t = inv s := by
  induction xs generalizing s with
  | nil => simpa using congrArg (Option.map inv) ok.symm
  | cons a xs ih =>
    cases h : op s a with
    | none => simp [List.foldlM_cons,h] at ok
    | some u => exact (ih u (by simpa [List.foldlM_cons,h] using ok)).trans (step s a u h)

private theorem capped_step {K : Type} (pull : Pull K) (s t : Option Position × Nat × K)
    (p : Position) (h : visit (capped pull) s p = some t) :
    skip pull t.2.1 t.2.2 = skip pull s.2.1 s.2.2 := by
  obtain ⟨prev,n,k⟩ := s
  cases n with
  | zero => simp [visit,capped] at h
  | succ n =>
    cases hp : pull k with
    | none => simp [visit,capped,hp] at h
    | some v =>
      obtain ⟨q,k'⟩ := v
      simp [visit,capped,hp,guard] at h
      split at h <;> simp_all [skip,failure]
      subst t
      rfl

private theorem handoff {K : Type} (ctx : Context) (sizes : List Nat) (pull : Pull K)
    (cut : Nat) (k : K) (bs : Bytes) (t : Nat × K)
    (ok : consume ctx sizes (capped pull) (cut,k) bs = some t)
    (done0 : (capped pull t).isNone = true) : t.2 = skip pull cut k := by
  have same : skip pull t.1 t.2 = skip pull cut k := by
    unfold consume at ok
    by_cases hh : bs.take (header ctx).length = header ctx
    · cases hn : read32 (bs.drop (header ctx).length) with
      | none => simp [hh,hn,guard] at ok
      | some v =>
        obtain ⟨n,u⟩ := v
        simp [hh,hn,guard] at ok
        rw [fuse readEntry _ _ (entry_spec sizes _)] at ok
        cases he : readMany readEntry n u with
        | none => simp [he] at ok
        | some v =>
          obtain ⟨es,rest⟩ := v
          rw [he] at ok
          dsimp only [Option.bind] at ok
          rw [entries_fold] at ok
          by_cases hl : es.all (localOK sizes) = true
          · cases hf : (positions es).foldlM (visit (capped pull)) (none,cut,k) with
            | none => simp [hl,hf] at ok
            | some v =>
              cases rest with
              | cons => simp [hl,hf,failure] at ok
              | nil =>
                simp [hl,hf] at ok
                subst t
                exact fold_preserves _ (fun s => skip pull s.2.1 s.2.2)
                  (fun s p t h => capped_step pull s t p h) _ _ _ hf
          · simp [hl] at ok
    · simp [hh,guard,failure] at ok
  rw [← same]
  obtain ⟨n,k'⟩ := t
  cases n <;> simp_all [skip,capped]

/-- Both owner streams are slices of the same sealed input. The second cursor
    denotes the cut position and can be saved while checking H0. -/
private def splitCheck (ctx : Context) (blocks : Blocks) (cut : Nat) (h0 h1 : Bytes) : Bool :=
  let sizes := blocks.map List.length
  let k := initial blocks
  let pull := keyPull blocks
  checkOwner {ctx with owner1 := false} sizes (capped pull) (cut,k) h0 &&
    checkOwner {ctx with owner1 := true} sizes pull (skip pull cut k) h1

/-- W0 hands the cursor returned by H0 directly to H1, including at an
    intra-block boundary. No look-ahead on H0 may consume H1's first match. -/
def streamCheck (ctx : Context) (blocks : Blocks) (cut : Nat) (h0 h1 : Bytes) : Bool :=
  let sizes := blocks.map List.length
  let pull := keyPull blocks
  (consume {ctx with owner1 := false} sizes (capped pull) (cut,initial blocks) h0).any fun t =>
    (capped pull t).isNone &&
    checkOwner {ctx with owner1 := true} sizes pull t.2 h1

private theorem handoff_equiv (ctx : Context) (blocks : Blocks) (cut : Nat) (h0 h1 : Bytes) :
    streamCheck ctx blocks cut h0 h1 = splitCheck ctx blocks cut h0 h1 := by
  dsimp only [streamCheck,splitCheck,checkOwner]
  cases h : consume {ctx with owner1 := false} (blocks.map List.length)
      (capped (keyPull blocks)) (cut,initial blocks) h0 with
  | none => rfl
  | some t =>
    cases he : (capped (keyPull blocks) t).isNone
    · simp [he]
    · rw [← handoff _ _ _ _ _ _ _ h he]
      simp

/-- On all pairs of wire frames, the streaming decision equals decoding both
    frames and running the existing expanded hot-key coverage validator. -/
theorem start_equiv (ctx : Context) (blocks : Blocks) (cut : Nat) (h0 h1 : Bytes) :
    streamCheck ctx blocks cut h0 h1 =
      ((decode {ctx with owner1 := false} (blocks.map List.length) h0).any fun e0 =>
       (decode {ctx with owner1 := true} (blocks.map List.length) h1).any fun e1 =>
       validate blocks cut (positions e0) (positions e1)) := by
  rw [handoff_equiv]
  dsimp only [splitCheck]
  rw [owner_equiv _ _ _ _ (capped_law _ _ (key_law blocks)),
      owner_equiv _ _ _ _ (key_law blocks)]
  simp only [skip_view _ _ (key_law blocks),initial_view]
  cases decode {ctx with owner1 := false} (blocks.map List.length) h0 <;>
    cases decode {ctx with owner1 := true} (blocks.map List.length) h1 <;>
    simp [validate, descriptors]
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true,beq_iff_eq,Prod.mk.injEq]
  exact and_congr eq_comm eq_comm

private def exampleContext : Context :=
  ⟨Vector.replicate 32 0xaa, Vector.replicate 32 0xbb, false⟩

private def frame (owner1 : Bool) (es : List Entry) :=
  encode {exampleContext with owner1} es

/-- The cut follows offset 2. The next match is in the same block after a NULL. -/
private def sameBlock : Blocks := [[some 42, some 7, some 42, none, some 42, some 42]]

example : streamCheck exampleContext sameBlock 2
    (frame false [.selection 0 [0,2]]) (frame true [.span 0 4 6]) = true := by decide

example : streamCheck exampleContext sameBlock 2
    (frame false [.selection 0 [0,2]]) (frame true [.span 0 3 5]) = false := by decide

example : streamCheck exampleContext sameBlock 2
    (frame false [.selection 0 [0,2]]) (frame true [.span 0 4 6] ++ [0]) = false := by decide

example : streamCheck exampleContext [[],[none]] 0
    (frame false []) (frame true []) = true := by decide

end Flock.StreamingReplay
