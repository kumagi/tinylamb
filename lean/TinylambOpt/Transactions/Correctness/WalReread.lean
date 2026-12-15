import Std

/-! Compare transaction-local staged LSM writes with the lower-memory WAL path.
LSNs are byte positions (not list indices). A write at offset zero is a real head.
The validated links of one owner can jump over arbitrary other owners' records. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

structure Edit where
  root : Nat
  key : Nat
  value : Option Nat
  deriving DecidableEq, Repr
structure Record where
  start : Nat
  prev : Nat
  owner : Nat
  edit : Option Edit
  deriving DecidableEq, Repr
def ownEdits (rs : List Record) (owner lo hi : Nat) :=
  (rs.filter (fun r => r.owner == owner && lo ≤ r.start && r.start < hi)).filterMap Record.edit
def pending (edits : List Edit) (root key : Nat) : Option (Option Nat) :=
  (edits.reverse.find? (fun e => e.root == root && e.key == key)).map Edit.value
def backward (wal : List Record) (owner first : Nat) : Nat → Nat → List Record
  | 0, _ => []
  | fuel+1, cur =>
    match wal.find? (fun r => r.start == cur && r.owner == owner) with
    | none => []
    | some r => r :: (if cur == first || cur ≤ r.prev || r.prev < first then []
                      else backward wal owner first fuel r.prev)
def linked : List Record → Prop
  | a::b::rs => b.prev = a.start ∧ a.start < b.start ∧ linked (b::rs)
  | _ => True

/-- Reverse WAL lookup on a valid chain returns exactly the staged writes in reverse order,
including the earliest write at zero and links that jump over other transactions. -/
def ReverseOwnerChainMatchesForwardWindow.Goal : Prop := ∀ log owner first last endPos,
  (log.map Record.start).Nodup → log.Pairwise (fun a b => a.start < b.start) →
  let own := log.filter (fun r => r.owner == owner && first ≤ r.start && r.start < endPos)
  (own.head?.map Record.start) = some first → (own.getLast?.map Record.start) = some last → linked own →
  (backward log owner first own.length last).filterMap Record.edit = (ownEdits log owner first endPos).reverse

/-- Inserting log records of other transactions inside a window cannot change a read-your-writes lookup. -/
def InterleavedForeignWritesDoNotShadowOwn.Goal : Prop := ∀ a foreign b owner lo hi root key,
  (∀ r ∈ foreign, r.owner ≠ owner) →
  pending (ownEdits (a++foreign++b) owner lo hi) root key = pending (ownEdits (a++b) owner lo hi) root key

/-- The write at FirstLSN=0 participates both in undo enumeration and in lookup after switching to WAL mode. -/
def ZeroFirstLsnIsARealRecord.Goal : Prop := ∀ owner e tail, let first : Record := ⟨0,0,owner,some e⟩
  (backward (first::tail) owner 0 1 0).filterMap Record.edit = [e]

/-- A staged tombstone shadows a read in both modes; no pending write and a deletion have distinct observations. -/
def PendingTombstoneShadowsValue.Goal : Prop := ∀ es root key, pending (es++[⟨root,key,none⟩]) root key = some none

/-- Committing in WAL mode may scan consecutive ranges separately, but must apply edits in owner-local chronological order. -/
def SegmentedOwnerCommitOrder.Goal : Prop := ∀ log owner lo mid hi, lo ≤ mid → mid ≤ hi →
  log.Pairwise (fun a b => a.start < b.start) →
  ownEdits log owner lo mid ++ ownEdits log owner mid hi = ownEdits log owner lo hi

/-- A broken nondecreasing prev link terminates the fallback traversal after the record that contains it. -/
def BadBacklinkNeverReplaysRecordTwice.Goal : Prop := ∀ log owner first fuel cur,
  ((backward log owner first fuel cur).map Record.start).Nodup

end TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_BadBacklinkNeverReplaysRecordTwice

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

private theorem find_start (wal : List Record) (owner cur : Nat) (r : Record)
    (h : wal.find? (fun x => x.start == cur && x.owner == owner) = some r) : r.start = cur := by
  have hp := List.find?_some h
  simp only [Bool.and_eq_true] at hp
  exact beq_iff_eq.mp hp.1

private theorem backward_start_le (wal : List Record) (owner first fuel cur : Nat) :
    ∀ r ∈ backward wal owner first fuel cur, r.start ≤ cur := by
  induction fuel generalizing cur with
  | zero =>
      intro r hr
      simp [backward] at hr
  | succ fuel ih =>
      dsimp [backward]
      cases hfind : wal.find? (fun x => x.start == cur && x.owner == owner) with
      | none => simp
      | some r =>
          have hs : r.start = cur := find_start wal owner cur r hfind
          by_cases hcond : (cur == first || cur ≤ r.prev || r.prev < first)
          · simp [hcond]
            omega
          · simp [hcond]
            constructor
            · omega
            · intro x hx
              have hle := ih (cur := r.prev) x hx
              have hprevlt : r.prev < cur := by
                have hn : ¬ cur ≤ r.prev := by
                  intro hle'
                  apply hcond
                  simp [hle']
                omega
              omega

theorem sound : BadBacklinkNeverReplaysRecordTwice.Goal := by
  intro log owner first fuel cur
  induction fuel generalizing cur with
  | zero => simp [backward]
  | succ fuel ih =>
      dsimp [backward]
      cases hfind : log.find? (fun x => x.start == cur && x.owner == owner) with
      | none => simp
      | some r =>
          have hs : r.start = cur := find_start log owner cur r hfind
          by_cases hcond : (cur == first || cur ≤ r.prev || r.prev < first)
          · simp [hcond]
          · simp [hcond]
            constructor
            · intro x hmem
              have hle := backward_start_le log owner first fuel r.prev x hmem
              have hprevlt : r.prev < cur := by
                have hn : ¬ cur ≤ r.prev := by
                  intro hle'
                  apply hcond
                  simp [hle']
                omega
              omega
            · exact ih (cur := r.prev)
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_BadBacklinkNeverReplaysRecordTwice

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_InterleavedForeignWritesDoNotShadowOwn

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

theorem sound : InterleavedForeignWritesDoNotShadowOwn.Goal := by
  intro a foreign b owner lo hi root key hforeign
  simp only [ownEdits]
  have hf : foreign.filter (fun r => r.owner == owner && lo ≤ r.start && r.start < hi) = [] := by
    rw [List.eq_nil_iff_forall_not_mem]
    intro r hr
    rw [List.mem_filter] at hr
    simp only [Bool.and_eq_true] at hr
    have hne := hforeign r hr.1
    have heq : r.owner = owner := beq_iff_eq.mp hr.2.1.1
    exact hne heq
  rw [List.filter_append, List.filter_append, List.filterMap_append, hf]
  simp

end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_InterleavedForeignWritesDoNotShadowOwn

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_PendingTombstoneShadowsValue

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

theorem sound : PendingTombstoneShadowsValue.Goal := by
  intro es root key
  simp [pending]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_PendingTombstoneShadowsValue

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_ReverseOwnerChainMatchesForwardWindow

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

private theorem find_of_mem (log : List Record) (hpair : log.Pairwise (fun a b => a.start < b.start))
    (owner : Nat) (r : Record) (hr : r ∈ log) (hro : r.owner = owner) :
    log.find? (fun x => x.start == r.start && x.owner == owner) = some r := by
  cases log with
  | nil => simp at hr
  | cons a tl =>
      rw [List.find?_cons]
      rw [List.pairwise_cons] at hpair
      by_cases har : a = r
      · subst r
        simp [hro]
      · have hrt : r ∈ tl := (List.mem_cons.mp hr).resolve_left (by simpa [eq_comm] using har)
        have hlt : a.start < r.start := hpair.1 r hrt
        have hpred : (a.start == r.start && a.owner == owner) = false := by
          have hne : a.start ≠ r.start := Nat.ne_of_lt hlt
          simp [hne]
        rw [hpred]
        exact find_of_mem tl hpair.2 owner r hrt hro

private theorem linked_snoc_prev (pre : List Record) (z y : Record)
    (hgl : pre.getLast? = some y) (h : linked (pre ++ [z])) : z.prev = y.start := by
  induction pre with
  | nil => simp at hgl
  | cons a tl ih =>
      cases tl with
      | nil =>
          have hh : z.prev = a.start ∧ a.start < z.start := by
            simpa [linked] using h
          have hya : y = a := by simpa using hgl.symm
          rw [hya]
          exact hh.1
      | cons b tls =>
          have hh : linked ((b :: tls) ++ [z]) := (by
            have ht : b.prev = a.start ∧ a.start < b.start ∧ linked ((b :: tls) ++ [z]) := by
              simpa [linked] using h
            exact ht.2.2)
          have hgl' : (b :: tls).getLast? = some y := by simpa using hgl
          exact ih hgl' hh

private theorem linked_prefix (l : List Record) (z : Record) : linked (l ++ [z]) → linked l := by
  induction l with
  | nil => simp [linked]
  | cons a tl ih =>
      cases tl with
      | nil => simp [linked]
      | cons b tls =>
          intro h
          have ht : b.prev = a.start ∧ a.start < b.start ∧ linked (b :: (tls ++ [z])) := by
            simpa [linked] using h
          have hbt : linked (b :: tls) := ih ht.2.2
          exact ⟨ht.1, ht.2.1, hbt⟩

private theorem backward_chain (log : List Record) (owner first : Nat) :
    ∀ n (chain : List Record),
      chain.length = n →
      chain.head?.map Record.start = some first →
      (∀ r ∈ chain, r.owner = owner ∧ log.find? (fun x => x.start == r.start && x.owner == owner) = some r) →
      chain.Pairwise (fun a b => a.start < b.start) →
      linked chain →
      backward log owner first n (((chain.getLast?).map Record.start).getD 0) = chain.reverse := by
  intro n
  induction n with
  | zero =>
      intro chain hlen hhead hfind hchainp hlinked
      have hc : chain = [] := List.length_eq_zero_iff.mp hlen
      subst chain
      simp at hhead
  | succ n ih =>
      intro chain hlen hhead hfind hchainp hlinked
      have hcne : chain ≠ [] := by intro hc; subst chain; simp at hhead
      cases hgl : chain.getLast? with
      | none =>
          exfalso
          exact hcne (List.getLast?_eq_none_iff.mp hgl)
      | some z =>
          rcases (List.getLast?_eq_some_iff.mp hgl) with ⟨pre, hchain⟩
          have hprelen : pre.length = n := by
            rw [hchain] at hlen
            simp at hlen
            omega
          have hzmem : z ∈ chain := by rw [hchain]; simp
          have hz := hfind z hzmem
          have hzstart : z.start = (((chain.getLast?).map Record.start).getD 0) := by
            rw [hgl]
            rfl
          change backward log owner first (n + 1) z.start = chain.reverse
          cases hpre : pre with
          | nil =>
              have hn : n = 0 := by simpa [hpre] using hprelen.symm
              subst n
              subst pre
              rw [hchain]
              simp only [List.reverse_singleton, List.cons_append, List.nil_append]
              dsimp [backward]
              rw [hz.2]
              simp [hhead]
          | cons a pre' =>
              have hprehead : (pre.head?).map Record.start = some first := by
                rw [hchain] at hhead
                simpa [hpre] using hhead
              have hafirst : a.start = first := by simpa [hpre] using hprehead
              have hfindpre : ∀ r ∈ pre, r.owner = owner ∧ log.find? (fun x => x.start == r.start && x.owner == owner) = some r := by
                intro r hr
                apply hfind r
                rw [hchain]
                simp [hr]
              have hpapp : (pre ++ [z]).Pairwise (fun a b => a.start < b.start) := by
                simpa [hchain] using hchainp
              have hprepair : pre.Pairwise (fun a b => a.start < b.start) :=
                List.Pairwise.sublist (by simp : pre.Sublist (pre ++ [z])) hpapp
              have hlinkedpre : linked pre :=
                linked_prefix pre z (by simpa [hchain] using hlinked)
              have ihpre := ih pre hprelen hprehead hfindpre hprepair hlinkedpre
              have ha_mem : a ∈ pre := by simp [hpre]
              have haz : a.start < z.start := hpapp.rel_of_mem_append ha_mem (by simp)
              have hz_ne_first : (z.start == first) = false := by
                have : z.start ≠ first := by omega
                simp [this]
              cases hyl : pre.getLast? with
              | none => exact (by simpa [hpre] using hyl)
              | some y =>
                  have hg : pre.getLast? = some (pre.getLast (by simp [hpre])) :=
                    List.getLast?_eq_some_getLast (by simp [hpre])
                  have hy_eq : y = pre.getLast (by simp [hpre]) := by
                    exact Option.some.inj (hyl.symm.trans hg)
                  have hy_mem : y ∈ pre := by
                    rw [hy_eq]
                    exact List.getLast_mem (by simp [hpre])
                  have hzprev : z.prev = y.start := linked_snoc_prev pre z y hyl (by simpa [hchain] using hlinked)
                  have hy_lt_z : y.start < z.start := hpapp.rel_of_mem_append hy_mem (by simp)
                  have hfirst_le_y : first ≤ y.start := by
                    have hy' : y ∈ a :: pre' := by simpa [hpre] using hy_mem
                    rcases List.mem_cons.mp hy' with rfl | hyp
                    · omega
                    · have hpcons : (a :: pre').Pairwise (fun a b => a.start < b.start) := by simpa [hpre] using hprepair
                      rw [List.pairwise_cons] at hpcons
                      have : a.start < y.start := hpcons.1 y hyp
                      omega
                  have hstop : (z.start == first || z.start ≤ z.prev || z.prev < first) = false := by
                    have hnle : ¬ z.start ≤ z.prev := by omega
                    have hnlt : ¬ z.prev < first := by omega
                    simp [hz_ne_first, hnle, hnlt]
                  dsimp [backward]
                  rw [hz.2]
                  simp only [Option.some.injEq, ↓reduceIte]
                  rw [hstop]
                  rw [hzprev]
                  have ihpre' : backward log owner first n y.start = pre.reverse := by
                    simpa [hyl] using ihpre
                  simp only [Bool.false_eq_true, ↓reduceIte]
                  rw [ihpre']
                  rw [hchain]
                  simp

theorem sound : ReverseOwnerChainMatchesForwardWindow.Goal := by
  intro log owner first last endPos hnodup hpair
  dsimp
  intro hhead hlast hlinked
  let own := log.filter (fun r => r.owner == owner && first ≤ r.start && r.start < endPos)
  have hfind : ∀ r ∈ own, r.owner = owner ∧ log.find? (fun x => x.start == r.start && x.owner == owner) = some r := by
    intro r hr
    have hrmem : r ∈ log := (List.mem_filter.mp hr).1
    rw [List.mem_filter] at hr
    simp only [Bool.and_eq_true] at hr
    have hro : r.owner = owner := beq_iff_eq.mp hr.2.1.1
    exact ⟨hro, find_of_mem log hpair owner r hrmem hro⟩
  have hownp : own.Pairwise (fun a b => a.start < b.start) := by
    exact hpair.filter _
  have hback := backward_chain log owner first own.length own rfl hhead hfind hownp hlinked
  have hlast' : (own.getLast?).map Record.start = some last := by simpa [own] using hlast
  have hcur : (((own.getLast?).map Record.start).getD 0) = last := by simpa [hlast']
  rw [hcur] at hback
  rw [hback]
  simp [ownEdits, own, List.filterMap_reverse]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_ReverseOwnerChainMatchesForwardWindow

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_SegmentedOwnerCommitOrder

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

theorem sound : SegmentedOwnerCommitOrder.Goal := by
  intro log owner lo mid hi hlo hmid hpair
  induction log with
  | nil => simp [ownEdits]
  | cons r tl ih =>
      rw [List.pairwise_cons] at hpair
      rcases hpair with ⟨hall, htlpair⟩
      have ihtl := ih htlpair
      unfold ownEdits at ihtl ⊢
      by_cases hrmid : r.start < mid
      · have hrhi : r.start < hi := by omega
        by_cases hrlo : lo ≤ r.start
        · by_cases hown : r.owner == owner
          · cases hedit : r.edit <;> simp [hedit, hown, hrlo, hrmid, hrhi, ihtl]
          · simp [hown, ihtl]
        · have hnmid : ¬ mid ≤ r.start := Nat.not_le_of_lt hrmid
          simp [hrlo, hnmid, ihtl]
      · have hrmidge : mid ≤ r.start := Nat.le_of_not_gt hrmid
        have htailgt : ∀ a ∈ tl, mid ≤ a.start := by
          intro a ha
          exact Nat.le_of_lt (Nat.lt_of_le_of_lt hrmidge (hall a ha))
        have hf : tl.filter (fun x => x.owner == owner && lo ≤ x.start && x.start < mid) = [] := by
          rw [List.eq_nil_iff_forall_not_mem]
          intro a ha
          rw [List.mem_filter] at ha
          simp only [Bool.and_eq_true] at ha
          have hlt : a.start < mid := by simpa using ha.2.2
          exact (Nat.not_le_of_lt hlt) (htailgt a ha.1)
        have hfirst : (tl.filter (fun x => x.owner == owner && lo ≤ x.start && x.start < mid)).filterMap Record.edit = [] := by
          rw [hf]
          rfl
        rw [hfirst] at ihtl
        simp only [List.filter_cons] at ihtl ⊢
        simp [hrmid] at ⊢
        rw [hfirst] at ⊢
        simp only [List.nil_append, List.filterMap_cons] at ihtl ⊢
        by_cases hrhi : r.start < hi
        · by_cases hrlo : lo ≤ r.start
          · by_cases hown : r.owner == owner
            · have hownP : r.owner = owner := beq_iff_eq.mp hown
              cases hedit : r.edit <;> simp [hedit, hownP, hrlo, hrhi, hrmidge, ihtl]
            · have hownP : r.owner ≠ owner := by intro he; exact hown (by simp [he])
              simp [hownP, ihtl]
          · have hnmid : ¬ mid ≤ r.start := by omega
            simpa [hnmid, hrlo] using ihtl
        · simpa [hrhi] using ihtl
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_SegmentedOwnerCommitOrder

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_ZeroFirstLsnIsARealRecord

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WalReread

theorem sound : ZeroFirstLsnIsARealRecord.Goal := by
  intro owner e tail
  dsimp
  simp [backward]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.WalReread_ZeroFirstLsnIsARealRecord
