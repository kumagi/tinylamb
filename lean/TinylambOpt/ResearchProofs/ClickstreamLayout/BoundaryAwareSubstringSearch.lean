import TinylambOpt.ResearchProofs.SharedPairs.Pair_4473991bd0
import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

/-!
These models describe encoded clickstream columns and the predicates and aggregates that
can consume them.

Named results include `sound`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.ClickstreamLayout.BoundaryAwareSubstringSearch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4473991bd0.V1 (Asc SAsc and_intro and_true asc_attrib asc_cons_all_le asc_eraseDups asc_eraseDups_aux asc_filter asc_head asc_tail attrib attrib_mono attrib_spec cumY cumY_cons cumY_last cumY_mono cumY_succ do_eq drop_append_le' eq_of_mem_sasc filterMap_congr findIdx_elim findIdx_intro fmono foldl_add get!? len_filter_le natbeq nonempty_mem obind_cases sasc_append_last sasc_cons_all sasc_filter sasc_head sasc_range sasc_tail scanl_get zipIdx_cons_k zipIdx_mem_get)

open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open ConcatSearch

/-! ## strict / weak ascending predicates -/













/-! ## equality criterion -/


/-! ## Bool and facts -/



/-! ## prefix-of predicates -/

private theorem ip_nil (h : Word) : ([] : Word).isPrefixOf h = true := rfl

private theorem ip_cons (u v : UInt8) (us vs : Word) :
    (u :: us).isPrefixOf (v :: vs) = ((u == v) && us.isPrefixOf vs) := rfl

private theorem ip_cnil (u : UInt8) (us : Word) :
    (u :: us : Word).isPrefixOf ([] : Word) = false := rfl

private theorem ip_len : ∀ (n h : Word), n.isPrefixOf h = true → n.length ≤ h.length := by
  intro n
  induction n with
  | nil => intro h _; exact Nat.zero_le _
  | cons u ns ih =>
    intro h hpre
    cases h with
    | nil => rw [ip_cnil] at hpre; exact absurd hpre (by decide)
    | cons v hs =>
      rw [ip_cons] at hpre
      obtain ⟨_, hrest⟩ := and_true hpre
      have hlen := ih hs hrest
      show ns.length + 1 ≤ hs.length + 1
      exact Nat.succ_le_succ hlen

private theorem P1 : ∀ (n a b : Word), n.isPrefixOf a = true → n.isPrefixOf (a ++ b) = true := by
  intro n
  induction n with
  | nil => intro a b _; exact ip_nil _
  | cons u ns ih =>
    intro a b h
    cases a with
    | nil => exact absurd h (by rw [ip_cnil]; decide)
    | cons v as =>
      rw [ip_cons] at h
      obtain ⟨h1, h2⟩ := and_true h
      rw [show ((v :: as : Word) ++ b) = v :: (as ++ b) from rfl, ip_cons]
      exact and_intro h1 (ih as b h2)

private theorem P2 :
    ∀ (n a b : Word), n.isPrefixOf (a ++ b) = true → n.length ≤ a.length →
      n.isPrefixOf a = true := by
  intro n
  induction n with
  | nil => intro a b _ _; exact ip_nil _
  | cons u ns ih =>
    intro a b h hlen
    cases a with
    | nil =>
      have h1 : (u :: ns).length = ns.length + 1 := rfl
      have h0 : ([] : Word).length = 0 := rfl
      rw [h0, h1] at hlen
      omega
    | cons v as =>
      rw [show (u :: ns : Word).isPrefixOf ((v :: as) ++ b) =
          ((u == v) && ns.isPrefixOf (as ++ b))
        from by rw [show ((v :: as) ++ b) = v :: (as ++ b) from rfl]; rw [ip_cons]] at h
      obtain ⟨h1, h2⟩ := and_true h
      rw [ip_cons]
      exact and_intro h1 (ih as b h2 (by
        have h1' : (u :: ns : Word).length = ns.length + 1 := rfl
        have h2' : (v :: as : Word).length = as.length + 1 := rfl
        rw [h1', h2'] at hlen
        omega))

private theorem starts_mem (n h : Word) (i : Nat) :
    i ∈ starts n h ↔ (i ≤ h.length ∧ n.isPrefixOf (h.drop i) = true) := by
  rw [starts, List.mem_filter, List.mem_range]
  constructor
  · intro ⟨h1, h2⟩; exact ⟨by omega, h2⟩
  · intro ⟨h1, h2⟩; exact ⟨by omega, h2⟩

private theorem starts_sasc (n h : Word) : SAsc (starts n h) := by
  show SAsc ((List.range (h.length + 1)).filter (fun i => n.isPrefixOf (h.drop i)))
  exact sasc_filter _ (sasc_range _) _


private theorem starts_nil_nonempty (w : Word) : !(starts [] w).isEmpty = true := by
  have hm : (0 : Nat) ∈ starts [] w :=
    (starts_mem [] w 0).mpr ⟨by omega, ip_nil _⟩
  cases h : starts [] w with
  | nil => exact absurd (h ▸ hm) (by simp_all)
  | cons x xs => exact rfl

/-! ## foldl/scanl facts (mirroring LengthSubtotalRollup) -/



/-! ## ends / cumulative sums -/

private def lensOf (ws : List Word) : List Nat := ws.map List.length

private def endsOf (ws : List Word) : List Nat := ((lensOf ws).scanl (·+·) 0).drop 1






private theorem lensLen (ws : List Word) : (lensOf ws).length = ws.length :=
  List.length_map _

private theorem lensGet :
    ∀ (ws : List Word) (i : Nat), i < ws.length → (lensOf ws)[i]! = (ws[i]!).length := by
  intro ws
  induction ws with
  | nil => intro i hi; exact absurd hi (by simp)
  | cons w t ih =>
    intro i hi
    cases i with
    | zero => exact rfl
    | succ j =>
      have hlt : j < t.length := by simpa using hi
      show (lensOf (w :: t))[j + 1]! = ((w :: t)[j + 1]!).length
      have h1 : (lensOf (w :: t))[j + 1]! = (lensOf t)[j]! := rfl
      have h2 : ((w :: t)[j + 1]!).length = (t[j]!).length := rfl
      rw [h1, h2]
      exact ih j hlt

private theorem lensSum (ws : List Word) : (lensOf ws).sum = (ws.flatten).length := by
  induction ws with
  | nil => rfl
  | cons w t ih =>
    show (List.map List.length (w :: t)).sum = ((w :: t).flatten).length
    rw [List.map_cons, List.sum_cons, List.flatten_cons, List.length_append]
    exact congrArg (List.length w + ·) ih

private theorem endsOf_len (ws : List Word) : (endsOf ws).length = ws.length := by
  rw [endsOf, List.length_drop, List.length_scanl, lensLen]
  omega

private theorem endsOf_get :
    ∀ (ws : List Word) (i : Nat), i < ws.length →
      (endsOf ws)[i]? = some (cumY (lensOf ws) (i + 1)) := by
  intro ws i hi
  rw [endsOf, List.getElem?_drop]
  rw [show (1 + i) = i + 1 from Nat.add_comm 1 i,
      scanl_get (lensOf ws) 0 (i + 1) (by rw [lensLen]; omega)]
  rw [Nat.zero_add]
  rfl


/-! ## flatten drop facts -/


private theorem flatten_take_len :
    ∀ (ws : List Word) (i : Nat), i ≤ ws.length →
      ((ws.take i).flatten).length = cumY (lensOf ws) i := by
  intro ws
  induction ws with
  | nil =>
    intro i hi
    have h0 : ([] : List Word).length = 0 := rfl
    rw [h0] at hi
    have hii : i = 0 := by omega
    subst hii
    exact rfl
  | cons w t ih =>
    intro i hi
    cases i with
    | zero => exact rfl
    | succ j =>
      have hle : j ≤ t.length := by simpa using hi
      show ((w :: t).take (j + 1)).flatten.length = cumY (lensOf (w :: t)) (j + 1)
      have hx : (w :: t).take (j + 1) = w :: t.take j := rfl
      have h2 : lensOf (w :: t) = w.length :: lensOf t := rfl
      rw [hx, List.flatten_cons, List.length_append, ih j hle, h2, cumY_cons]

private theorem drop_cons_get :
    ∀ (ws : List Word) (i : Nat), i < ws.length → ws.drop i = ws[i]! :: ws.drop (i + 1) := by
  intro ws
  induction ws with
  | nil => intro i hi; exact absurd hi (by simp)
  | cons w t ih =>
    intro i hi
    cases i with
    | zero => exact rfl
    | succ j =>
      have hlt : j < t.length := by simpa using hi
      show (w :: t).drop (j + 1) = (w :: t)[j + 1]! :: (w :: t).drop (j + 1 + 1)
      have h1 : (w :: t).drop (j + 1) = t.drop j := rfl
      have h2 : (w :: t)[j + 1]! = t[j]! := rfl
      have h3 : (w :: t).drop (j + 1 + 1) = t.drop (j + 1) := rfl
      rw [h1, h2, h3]
      exact ih j hlt

private theorem flatten_drop_cum :
    ∀ (ws : List Word) (i : Nat), i ≤ ws.length →
      (ws.flatten).drop (cumY (lensOf ws) i) = (ws.drop i).flatten := by
  intro ws i hi
  have hsp : ws = ws.take i ++ ws.drop i := (List.take_append_drop i ws).symm
  have hlen : ((ws.take i).flatten).length = cumY (lensOf ws) i := flatten_take_len ws i hi
  have hc : cumY (lensOf (List.take i ws ++ List.drop i ws)) i = cumY (lensOf ws) i := by
    rw [← hsp]
  rw [hsp, List.flatten_append, hc, ← hlen]
  rw [show ((List.take i ws).flatten).length = ((List.take i ws).flatten).length + 0
      from (Nat.add_zero _).symm]
  rw [List.drop_length_add_append, List.drop_zero, ← hsp]

private theorem flatten_drop_at :
    ∀ (ws : List Word) (i pos : Nat), i < ws.length → pos ≤ (ws[i]!).length →
      (ws.flatten).drop (cumY (lensOf ws) i + pos) =
        (ws[i]!).drop pos ++ (ws.drop (i + 1)).flatten := by
  intro ws i pos hi hpos
  have h1 : (ws.flatten).drop (cumY (lensOf ws) i + pos)
      = ((ws.flatten).drop (cumY (lensOf ws) i)).drop pos := (List.drop_drop ..).symm
  rw [h1, flatten_drop_cum ws i (by omega)]
  rw [show ws.drop i = ws[i]! :: ws.drop (i + 1) from drop_cons_get ws i hi, List.flatten_cons]
  exact drop_append_le' (ws[i]!) ((ws.drop (i + 1)).flatten) pos hpos

private theorem starts_flat_of (ws : List Word) (n : Word) (i pos : Nat) (w : Word)
    (hi : i < ws.length) (hw : ws[i]! = w) (hps : pos ∈ starts n w) :
    cumY (lensOf ws) i + pos ∈ starts n (ws.flatten) := by
  subst hw
  rw [starts_mem] at hps ⊢
  obtain ⟨h1, h2⟩ := hps
  refine ⟨?_, ?_⟩
  · have hle : cumY (lensOf ws) (i + 1) ≤ (ws.flatten).length := by
      have h2' : cumY (lensOf ws) (i + 1) ≤ cumY (lensOf ws) ((lensOf ws).length) :=
        cumY_mono (lensOf ws) (i + 1) ((lensOf ws).length)
          (by rw [lensLen]; exact hi)
      rw [cumY_last, lensSum] at h2'
      exact h2'
    have h3 : (ws[i]!).length = cumY (lensOf ws) (i + 1) - cumY (lensOf ws) i := by
      have hcs : cumY (lensOf ws) (i + 1) = cumY (lensOf ws) i + (lensOf ws)[i]! :=
        cumY_succ (lensOf ws) i (by rw [lensLen]; exact hi)
      have h4 : (lensOf ws)[i]! = (ws[i]!).length := lensGet ws i hi
      rw [hcs, h4]
      omega
    have h5 : cumY (lensOf ws) (i + 1) = cumY (lensOf ws) i + (ws[i]!).length := by
      rw [cumY_succ (lensOf ws) i (by rw [lensLen]; exact hi), lensGet ws i hi]
    have h6 : cumY (lensOf ws) i + pos ≤ cumY (lensOf ws) (i + 1) := by
      rw [h5]
      exact Nat.add_le_add_left h1 _
    exact Nat.le_trans h6 hle
  · rw [flatten_drop_at ws i pos hi h1]
    exact P1 n (ws[i]!.drop pos) (ws.drop (i + 1)).flatten h2

/-! ## findIdx specifications -/




/-! ## the attribution function -/










/-! ## zipIdx helpers -/



/-! ## RHS list is strictly ascending -/

private theorem sasc_zipIdx_fm (n : Word) :
    ∀ (xs : List (Option Word)) (k : Nat),
      SAsc ((xs.zipIdx k).filterMap
        (fun (x, i) => if x.any (fun w => !(starts n w).isEmpty) then some i else none)) := by
  intro xs
  induction xs with
  | nil => intro k; exact True.intro
  | cons o t ih =>
    intro k
    rw [zipIdx_cons_k]
    cases hc : o.any (fun w => !(starts n w).isEmpty) with
    | true =>
      rw [List.filterMap_cons]
      simp only [hc]
      refine sasc_cons_all k _ ?_ (ih (k + 1))
      intro y hy
      obtain ⟨q, hq, hbody⟩ := List.mem_filterMap.mp hy
      obtain ⟨z, j⟩ := q
      obtain ⟨h1, _, _⟩ := List.mem_zipIdx hq
      cases hz : z.any (fun w => !(starts n w).isEmpty) with
      | false =>
        simp [hz] at hbody
      | true =>
        simp [hz] at hbody
        subst hbody
        omega
    | false =>
      rw [List.filterMap_cons]
      simp only [hc]
      exact ih (k + 1)

/-! ## filterMap congruence -/


private theorem wsGetD : ∀ (xs : List (Option Word)) (i : Nat), i < xs.length →
    (xs.map (·.getD []))[i]! = (xs[i]!).getD [] := by
  intro xs
  induction xs with
  | nil => intro i hi; exact absurd hi (by simp)
  | cons o t ih =>
    intro i hi
    cases i with
    | zero => exact rfl
    | succ j =>
      have hlt : j < t.length := by simpa using hi
      have h1 : ((o :: t).map (·.getD []))[j + 1]! = (t.map (·.getD []))[j]! := rfl
      have h2 : ((o :: t)[j + 1]!).getD [] = (t[j]!).getD [] := rfl
      rw [h1, h2, ih j hlt]



private theorem fspec (n : Word) : ∀ (v : Option Word) (j : Nat),
    (match (v, j) with
      | (x, i) => if x.any (fun w => !(starts n w).isEmpty) then some i else none) =
      if v.any (fun w => !(starts n w).isEmpty) = true then some j else none := by
  intro v j; exact rfl

/-! ## main theorem -/

theorem sound : Goal := by
  intro xs needle
  by_cases hempty : needle.isEmpty
  · have hn2 : needle = [] := by
      cases needle with
      | nil => rfl
      | cons u us => exact absurd hempty (by simp)
    subst hn2
    show xs.zipIdx.filterMap (fun (x, i) => x.map (fun _ => i)) =
      xs.zipIdx.filterMap (fun (x, i) =>
        if x.any (fun w => !(starts [] w).isEmpty) then some i else none)
    refine filterMap_congr xs.zipIdx fun p _ => ?_
    obtain ⟨o, i⟩ := p
    cases o with
    | none => exact rfl
    | some w =>
      have hc : (some w).any (fun w' => !(starts [] w').isEmpty) = true := by
        simpa using (starts_nil_nonempty w)
      exact (if_pos hc).symm
  · obtain ⟨u, us, hnu⟩ : ∃ u us, needle = u :: us := by
      cases needle with
      | nil => exact absurd hempty (by simp)
      | cons u us => exact ⟨u, us, rfl⟩
    have hn : 0 < needle.length := by rw [hnu]; exact Nat.succ_pos _
    let ws := xs.map (·.getD [])
    have hws : ws = xs.map (·.getD []) := rfl
    have hlhs : rowIDs xs needle =
        ((starts needle ws.flatten).filterMap (attrib needle.length (endsOf ws))).eraseDups := by
      have hdef : rowIDs xs needle =
          (if needle.isEmpty then xs.zipIdx.filterMap (fun (x, i) => x.map (fun _ => i))
            else ((starts needle ws.flatten).filterMap (fun pos =>
              (do
                let i := (endsOf ws).findIdx (pos < ·)
                let e ← (endsOf ws)[i]?
                if pos + needle.length ≤ e then some i else none))).eraseDups) := rfl
      rw [hdef, if_neg hempty]
      refine congrArg ((·.eraseDups) : List Nat → List Nat)
        (congrArg (List.filterMap · (starts needle ws.flatten)) ?_)
      funext pos
      exact do_eq (endsOf ws) needle.length pos
    rw [hlhs]
    refine eq_of_mem_sasc _ (asc_eraseDups _
        (asc_attrib needle.length (endsOf ws) _ (starts_sasc needle ws.flatten))) _
      (sasc_zipIdx_fm needle xs 0) ?_
    intro z
    rw [List.mem_eraseDups, List.mem_filterMap, List.mem_filterMap]
    constructor
    · rintro ⟨g, hg, ha⟩
      rw [attrib_spec] at ha
      obtain ⟨e, hge, hfit, hx⟩ := ha
      let i := (endsOf ws).findIdx (g < ·)
      have hidef : i = (endsOf ws).findIdx (g < ·) := rfl
      subst hx
      rw [← hidef] at hge
      obtain ⟨hltL, _⟩ := List.getElem?_eq_some_iff.mp hge
      have hiws : i < ws.length := by rw [← endsOf_len ws]; exact hltL
      have hxlen : ws.length = xs.length := by rw [hws, List.length_map]
      have hixs : i < xs.length := hxlen ▸ hiws
      have he' : cumY (lensOf ws) (i + 1) = e :=
        Option.some.inj ((endsOf_get ws i hiws).symm.trans hge)
      rw [← he'] at hfit
      have hmin0 := (findIdx_elim g (endsOf ws) i hidef.symm hltL).2
      have ge : cumY (lensOf ws) i ≤ g := by
        by_cases hz : i = 0
        · rw [hz]
          show cumY (lensOf ws) 0 ≤ g
          rw [show cumY (lensOf ws) 0 = 0 from rfl]
          exact Nat.zero_le _
        · obtain ⟨k, hk⟩ : ∃ k, i = k + 1 := ⟨i - 1, by omega⟩
          rw [hk] at hltL hmin0 ⊢
          have h2 : k < (endsOf ws).length := by omega
          have hlk : k < ws.length := by rw [← endsOf_len]; exact h2
          have hgk : (endsOf ws)[k]! = cumY (lensOf ws) (k + 1) :=
            get!? _ _ _ (endsOf_get ws k hlk)
          have hk0 := hmin0 k (by omega)
          rw [hgk] at hk0
          have hnn : ¬ g < cumY (lensOf ws) (k + 1) := of_decide_eq_false hk0
          omega
      have hgc : cumY (lensOf ws) i + (g - cumY (lensOf ws) i) = g := by omega
      have hlenw : (ws[i]!).length =
          cumY (lensOf ws) (i + 1) - cumY (lensOf ws) i := by
        rw [cumY_succ (lensOf ws) i (by rw [lensLen]; exact hiws), lensGet ws i hiws]
        omega
      have hpos : g - cumY (lensOf ws) i ≤ (ws[i]!).length := by omega
      have hpre' : needle.isPrefixOf ((ws[i]!).drop (g - cumY (lensOf ws) i)) = true := by
        obtain ⟨_, hpre⟩ := (starts_mem needle ws.flatten g).mp hg
        rw [← hgc] at hpre
        rw [flatten_drop_at ws i (g - cumY (lensOf ws) i) hiws hpos] at hpre
        refine P2 needle ((ws[i]!).drop (g - cumY (lensOf ws) i))
          ((ws.drop (i + 1)).flatten) hpre ?_
        have hd : ((ws[i]!).drop (g - cumY (lensOf ws) i)).length
            = (ws[i]!).length - (g - cumY (lensOf ws) i) := List.length_drop
        omega
      have hpis : g - cumY (lensOf ws) i ∈ starts needle (ws[i]!) :=
        (starts_mem needle (ws[i]!) _).mpr ⟨hpos, hpre'⟩
      have hv : (xs[i]!).getD [] = ws[i]! := (wsGetD xs i hixs).symm
      have hany : (xs[i]!).any (fun w => !(starts needle w).isEmpty) = true := by
        cases hxi : xs[i]! with
        | none =>
          have hnil : ws[i]! = ([] : Word) := by rw [← hv, hxi]; exact rfl
          have h2 : needle.isPrefixOf ((ws[i]!).drop (g - cumY (lensOf ws) i)) = true :=
            ((starts_mem needle (ws[i]!) _).mp hpis).2
          rw [hnil, List.drop_nil, hnu] at h2
          simp at h2
        | some w =>
          have hw : w = ws[i]! := by rw [← hv, hxi]; exact rfl
          have hne : (starts needle w).isEmpty = false := by
            have hpis' : g - cumY (lensOf ws) i ∈ starts needle w := by rw [hw]; exact hpis
            cases hst : starts needle w with
            | nil =>
              rw [hst] at hpis'
              exact absurd hpis' List.not_mem_nil
            | cons x xs' => exact rfl
          simpa using hne
      have heq : (xs[i]!, 0 + i) = (xs[i]!, i) :=
        congrArg (fun k => (xs[i]!, k)) (Nat.zero_add i)
      refine ⟨(xs[i]!, i), heq ▸ zipIdx_mem_get xs i 0 hixs, ?_⟩
      exact if_pos hany
    · intro ⟨p, hp, hbody⟩
      obtain ⟨v, j⟩ := p
      obtain ⟨_, hk1, hv⟩ := List.mem_zipIdx hp
      simp at hv
      have hjxs : j < xs.length := by simpa using hk1
      have hbody' : (if v.any (fun w => !(starts needle w).isEmpty) = true then some j else none) =
          some z := hbody
      have hcond : v.any (fun w => !(starts needle w).isEmpty) = true := by
        by_cases hc : v.any (fun w => !(starts needle w).isEmpty) = true
        · exact hc
        · rw [if_neg hc] at hbody'
          exact absurd hbody' (by simp)
      rw [if_pos hcond] at hbody'
      have hbj : j = z := Option.some.inj hbody'
      subst hbj
      cases v with
      | none =>
        simp [Option.any] at hcond
      | some w =>
        have hjws : j < ws.length := by rw [hws, List.length_map]; exact hjxs
        have hsome : xs[j]? = some (some w) :=
          List.getElem?_eq_some_iff.mpr ⟨hjxs, hv.symm⟩
        have hvb : xs[j]! = some w := get!? xs j (some w) hsome
        have hw : ws[j]! = w := by rw [hws, wsGetD xs j hjxs, hvb]; exact rfl
        obtain ⟨pos, hps⟩ : ∃ pos, pos ∈ starts needle w := by
          have hne : (starts needle w).isEmpty = false := by
            simpa [Option.any] using hcond
          exact nonempty_mem _ hne
        have hps' : pos ∈ starts needle (ws[j]!) := by rw [hw]; exact hps
        obtain ⟨hple, hppre⟩ := (starts_mem needle w pos).mp hps
        have hnle : needle.length ≤ (w.drop pos).length := ip_len needle _ hppre
        have hd : (w.drop pos).length = w.length - pos := List.length_drop
        have hc := cumY_succ (lensOf ws) j (by rw [lensLen]; exact hjws)
        have hl := lensGet ws j hjws
        have gmember : cumY (lensOf ws) j + pos ∈ starts needle ws.flatten :=
          starts_flat_of ws needle j pos w hjws hw hps
        refine ⟨cumY (lensOf ws) j + pos, gmember, ?_⟩
        have hwl : (ws[j]!).length = w.length := congrArg List.length hw
        have hjL : j < (endsOf ws).length := by rw [endsOf_len]; exact hjws
        have hfj : (endsOf ws).findIdx (cumY (lensOf ws) j + pos < ·) = j := by
          refine findIdx_intro (cumY (lensOf ws) j + pos) (endsOf ws) j hjL ?_ ?_
          · have hjv : (endsOf ws)[j]! = cumY (lensOf ws) (j + 1) :=
              get!? _ _ _ (endsOf_get ws j hjws)
            rw [hjv]
            refine decide_eq_true ?_
            omega
          · intro k hk
            have h1 : k < (endsOf ws).length := Nat.lt_trans hk hjL
            rw [endsOf_len] at h1
            have hkv : (endsOf ws)[k]! = cumY (lensOf ws) (k + 1) :=
              get!? _ _ _ (endsOf_get ws k h1)
            rw [hkv]
            refine decide_eq_false ?_
            have hmono : cumY (lensOf ws) (k + 1) ≤ cumY (lensOf ws) j :=
              cumY_mono (lensOf ws) (k + 1) j (by omega)
            omega
        have hge : (endsOf ws)[(endsOf ws).findIdx (cumY (lensOf ws) j + pos < ·)]? =
            some (cumY (lensOf ws) (j + 1)) := by
          rw [hfj]
          exact endsOf_get ws j hjws
        rw [attrib_spec]
        refine ⟨cumY (lensOf ws) (j + 1), hge, ?_, hfj.symm⟩
        omega

end TinylambOpt.ResearchProofs.ClickstreamLayout.BoundaryAwareSubstringSearch

-- C++ references to this model or its proof.
-- executor/detail/columnar_tlcs_predicates.cpp
