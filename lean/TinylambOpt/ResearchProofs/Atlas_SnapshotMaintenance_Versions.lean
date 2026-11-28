import TinylambOpt.ResearchProofs.SharedPairs.Pair_546baea20a
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `Versions.DominancePrune` — `∀ es k t v, readAt (frontier es t) k t v = readAt es k t
  v`
- `Versions.LocalPublish` — `∀ es e k t v, (∀ old ∈ es, earlier old e = true) → readAt
  (es++[e]) k t v = if eligible k t v e then e.payload else readAt es k t v`
- `Versions.RunTournament` — `∀ (runs : List (List Event)) k t v, winner runs.flatten k
  t v = newest (runs.filterMap (fun r => winner r k t v))`
- `Versions.SlabReuse` — `∀ es k t l h, l ≤ h → (∀ e ∈ es, e.key = k → e.tx ≤ t →
  (e.since ≤ l ∨ h < e.since) ∧ (e.stop ≤ l ∨ h < e.stop)) → ∀ v, l ≤ v → v ≤ h →
  winner es k t v = winner es k t l`
-/

namespace TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.Versions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_546baea20a.V1 (dominated_by_maximal earlier_asym earlier_iff earlier_iff_false earlier_irrefl earlier_of_earlier_of_not_earlier earlier_of_le_of_earlier earlier_trans foldl_filter_eq_step_newest foldl_step_eq_acc foldl_step_mem le_total le_trans newest_cons newest_cons_drop newest_cons_keep newest_earlier_iff newest_eq_first_maximal newest_eq_foldl newest_eq_some_maximal newest_none_iff pairwise_append_head step stepOpt)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.Versions

set_option maxHeartbeats 0

























theorem sound_SlabReuse : SlabReuse.Goal := by
  intro es k t l h hle hcond v hlv hvh
  unfold winner
  have hfilter : es.filter (eligible k t v) = es.filter (eligible k t l) := by
    apply List.filter_congr
    intro e he
    unfold eligible
    by_cases hkey : (e.key == k) = true
    · by_cases htx : e.tx ≤ t
      · have hspec := hcond e he (beq_iff_eq.mp hkey) htx
        rcases hspec with ⟨hsince, hstop⟩
        have hsince_iff : (e.since ≤ v) ↔ (e.since ≤ l) := by
          constructor
          · intro hsv
            rcases hsince with hsl | hsh
            · exact hsl
            · omega
          · intro hsl
            omega
        have hstop_iff : (v < e.stop) ↔ (l < e.stop) := by
          constructor
          · intro hvs
            rcases hstop with hst | hsh
            · omega
            · omega
          · intro hls
            rcases hstop with hst | hsh
            · omega
            · omega
        have hsBool : (decide (e.since ≤ v)) = (decide (e.since ≤ l)) := by
          rcases hsince with hsl | hsh
          · have hv : e.since ≤ v := by omega
            simp [hsl, hv]
          · have hv : ¬ e.since ≤ v := by omega
            have hl : ¬ e.since ≤ l := by omega
            simp [hv, hl]
        have hpBool : (decide (v < e.stop)) = (decide (l < e.stop)) := by
          rcases hstop with hst | hsh
          · have hv : ¬ v < e.stop := by omega
            have hl : ¬ l < e.stop := by omega
            simp [hv, hl]
          · have hv : v < e.stop := by omega
            have hl : l < e.stop := by omega
            simp [hv, hl]
        simp [hkey, htx, hsBool, hpBool]
      · simp [hkey, htx]
    · simp [hkey]
  rw [hfilter]

theorem sound_LocalPublish : LocalPublish.Goal := by
  intro es e k t v hold
  unfold readAt winner
  let P : Event → Bool := eligible k t v
  let A := es.filter P
  change ((newest ((es ++ [e]).filter P)).bind Event.payload) =
    (if P e then e.payload else ((newest A).bind Event.payload))
  by_cases hP : P e = true
  · have hstep : step (A.foldl step none) e = some e := by
      cases hacc : A.foldl step none with
      | none => simp [step]
      | some a =>
          have haA : a ∈ A := foldl_step_mem hacc
          have haes : a ∈ es := (List.mem_filter.mp haA).1
          have hae := hold a haes
          simp [step, hae]
    have hfilter : (es ++ [e]).filter P = A ++ [e] := by
      simp [A, hP]
    rw [newest_eq_foldl, hfilter, List.foldl_append]
    simp [hP, hstep]
  · have hfilter : (es ++ [e]).filter P = A := by
      simp [A, hP]
    simp [hP, hfilter]

theorem sound_RunTournament : RunTournament.Goal := by
  intro runs k t v
  unfold winner
  let P : Event → Bool := eligible k t v
  change newest (runs.flatten.filter P) =
    newest (runs.filterMap (fun r => newest (r.filter P)))
  have hfoldruns : ∀ acc : Option Event, (runs.flatten.filter P).foldl step acc =
      runs.foldl (fun acc r => stepOpt acc (newest (r.filter P))) acc := by
    intro acc
    induction runs generalizing acc with
    | nil => simp
    | cons r rs ih =>
        rw [show (r :: rs).flatten.filter P = (r.filter P) ++ (rs.flatten.filter P) by
          simp [List.filter_append]]
        rw [List.foldl_append]
        rw [ih]
        simp only [List.foldl_cons]
        rw [foldl_filter_eq_step_newest r P acc]
  have hfoldw : ∀ acc : Option Event,
      (runs.filterMap (fun r => newest (r.filter P))).foldl step acc =
        runs.foldl (fun acc r => stepOpt acc (newest (r.filter P))) acc := by
    clear hfoldruns
    intro acc
    induction runs generalizing acc with
    | nil => simp
    | cons r rs ih =>
        cases h : newest (r.filter P) with
        | none => simpa [h, stepOpt] using ih acc
        | some m => simpa [h, stepOpt] using ih (step acc m)
  rw [newest_eq_foldl, hfoldruns none]
  rw [newest_eq_foldl]
  exact (hfoldw none).symm

private theorem filter_filter_mem_general {α : Type} (P R Q : α → Bool) (l : List α)
    (hQ : ∀ e ∈ l, Q e = true ↔ e ∈ l.filter R) :
    (l.filter P).filter Q = (l.filter R).filter P := by
  calc
    (l.filter P).filter Q = l.filter (fun e => Q e && P e) := by rw [List.filter_filter]
    _ = l.filter (fun e => P e && Q e) := by
      apply List.filter_congr
      intro e he
      exact Bool.and_comm (Q e) (P e)
    _ = l.filter (fun e => P e && R e) := by
      apply List.filter_congr
      intro e he
      by_cases hp : P e = true
      · by_cases hqe : Q e = true
        · have heR : e ∈ l.filter R := (hQ e he).mp hqe
          have hRe : R e = true := (List.mem_filter.mp heR).2
          simp [hp, hqe, hRe]
        · have heRnot : e ∉ l.filter R := by
            intro h
            exact hqe ((hQ e he).mpr h)
          have hRe : R e = false := by cases h : R e <;> simp_all
          simp [hp, hqe, hRe]
      · simp [hp]
    _ = (l.filter R).filter P := by rw [List.filter_filter]

private theorem bool_eq_of_iff {P Q : Prop} [Decidable P] [Decidable Q] (h : P ↔ Q) :
    decide P = decide Q := by
  by_cases hp : P <;> by_cases hq : Q <;> simp_all

private theorem newest_filter_dominated (E : List Event) (Q : Event → Bool)
    (hQdom : ∀ e ∈ E, Q e = false → ∃ f ∈ E, Q f = true ∧ earlier e f = true) :
    newest (E.filter Q) = newest E := by
  rw [newest_eq_first_maximal E, newest_eq_first_maximal (E.filter Q)]
  have hright : (E.filter Q).filter (fun m => decide (∀ f ∈ E.filter Q, earlier m f = false)) =
      E.filter (fun m => Q m && decide (∀ f ∈ E.filter Q, earlier m f = false)) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro m hm
    cases Q m <;> cases decide (∀ f ∈ E.filter Q, earlier m f = false) <;> simp
  rw [hright]
  have hfeq : E.filter (fun m => Q m && decide (∀ f ∈ E.filter Q, earlier m f = false)) =
      E.filter (fun m => decide (∀ f ∈ E, earlier m f = false)) := by
    apply List.filter_congr
    intro m hmE
    by_cases hQm : Q m = true
    · have hpq : (∀ f ∈ E, earlier m f = false) ↔ (∀ f ∈ E.filter Q, earlier m f = false) := by
        constructor
        · intro h f hf
          exact h f (List.mem_filter.mp hf).1
        · intro h f hfE
          by_cases htf : earlier m f = true
          · rcases dominated_by_maximal m E ⟨f, hfE, htf⟩ with ⟨g, hgE, hgmax, hmg⟩
            have hQg : Q g = true := by
              by_cases hq : Q g = true
              · exact hq
              · have hqf : Q g = false := by cases h' : Q g <;> simp_all
                rcases hQdom g hgE hqf with ⟨u, hu⟩
                have hbad := hgmax u hu.1
                rw [hu.2.2] at hbad
                simp at hbad
            have hgF : g ∈ E.filter Q := List.mem_filter.mpr ⟨hgE, hQg⟩
            have hbad := h g hgF
            rw [hmg] at hbad
            simp at hbad
          · cases h' : earlier m f
            · rfl
            · exact False.elim (htf h')
      have hleft : (Q m && decide (∀ f ∈ E.filter Q, earlier m f = false)) =
          decide (∀ f ∈ E.filter Q, earlier m f = false) := by
        cases hdm : decide (∀ f ∈ E.filter Q, earlier m f = false) <;> simp [hQm, hdm]
      rw [hleft]
      exact bool_eq_of_iff hpq.symm
    · have hQmf : Q m = false := by cases h : Q m <;> simp_all
      have hpfalse : ¬ (∀ f ∈ E, earlier m f = false) := by
        intro hp
        rcases hQdom m hmE hQmf with ⟨f, hf⟩
        have hbad := hp f hf.1
        rw [hf.2.2] at hbad
        cases hbad
      have hleft : (Q m && decide (∀ f ∈ E.filter Q, earlier m f = false)) = false := by
        cases hdm : decide (∀ f ∈ E.filter Q, earlier m f = false) <;> simp [hQm, hdm]
      rw [hleft, decide_eq_false hpfalse]
  rw [hfeq]

theorem sound_DominancePrune : DominancePrune.Goal := by
  classical
  intro es k t v
  unfold readAt winner
  let E := es.filter (eligible k t v)
  let R : Event → Bool := fun e => (decide (e.tx ≤ t) && !(es.any (fun f =>
      f.tx ≤ t && f.key == e.key && earlier e f && f.since ≤ e.since && e.stop ≤ f.stop)))
  let F := (frontier es t).filter (eligible k t v)
  change (newest F).bind Event.payload = (newest E).bind Event.payload
  have hfrontier : frontier es t = es.filter R := by
    unfold frontier R
    rw [List.filter_filter]
    apply List.filter_congr
    intro e he
    cases decide (e.tx ≤ t) <;> cases es.any (fun f => f.tx ≤ t && f.key == e.key &&
      earlier e f && f.since ≤ e.since && e.stop ≤ f.stop) <;> simp
  let Q : Event → Bool := fun e => decide (e ∈ frontier es t)
  have hEF : E.filter Q = F := by
    unfold E F
    rw [hfrontier]
    apply filter_filter_mem_general
    intro e he
    simpa [Q, hfrontier]
  have hel_of_memE : ∀ {m : Event}, m ∈ E → m.key = k ∧ m.tx ≤ t ∧ m.since ≤ v ∧ v < m.stop := by
    intro m hm
    have h := (List.mem_filter.mp hm).2
    unfold eligible at h
    simp at h
    rcases h with ⟨⟨⟨hkey, htx⟩, hsin⟩, hstop⟩
    exact ⟨hkey, htx, hsin, hstop⟩
  have hQdom : ∀ m ∈ E, Q m = false → ∃ f ∈ E, Q f = true ∧ earlier m f = true := by
    intro m hmE hQm
    have hmnotfrontier : m ∉ frontier es t := by
      intro hmf
      have htrue : Q m = true := by simp [Q, hmf]
      rw [hQm] at htrue
      cases htrue
    have hel := hel_of_memE hmE
    unfold frontier at hmnotfrontier
    have hmfirst : m ∈ es.filter (fun x => decide (x.tx ≤ t)) :=
      List.mem_filter.mpr ⟨(List.mem_filter.mp hmE).1, by simp [hel.2.1]⟩
    have hany : es.any (fun f => f.tx ≤ t && f.key == m.key && earlier m f &&
        f.since ≤ m.since && m.stop ≤ f.stop) = true := by
      cases hn : es.any (fun f => f.tx ≤ t && f.key == m.key && earlier m f &&
          f.since ≤ m.since && m.stop ≤ f.stop)
      · exfalso
        have hno' : (!es.any (fun f => f.tx ≤ t && f.key == m.key && earlier m f &&
            f.since ≤ m.since && m.stop ≤ f.stop)) = true := by simp [hn]
        exact hmnotfrontier (List.mem_filter.mpr ⟨hmfirst, hno'⟩)
      · rfl
    let Cands := E.filter (fun f => decide (f.since ≤ m.since ∧ m.stop ≤ f.stop ∧ earlier m f = true))
    have hc_nonempty : Cands ≠ [] := by
      rcases List.any_eq_true.mp hany with ⟨f, hfes, hf⟩
      simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at hf
      rcases hf with ⟨⟨⟨⟨hftx, hfkey⟩, hef⟩, hfsin⟩, hfsto⟩
      have hfsinv : f.since ≤ v := by omega
      have hvfstop : v < f.stop := by omega
      have hfel : eligible k t v f = true := by
        unfold eligible
        simp [hfkey ▸ hel.1, hftx, hfsinv, hvfstop]
      have hfE : f ∈ E := List.mem_filter.mpr ⟨hfes, hfel⟩
      intro hnil
      have hfnot : f ∉ Cands := by rw [hnil]; simp
      exact hfnot (List.mem_filter.mpr ⟨hfE, by simp [hfsin, hfsto, hef]⟩)
    have hcnew : newest Cands ≠ none := by
      intro hnone
      have hempty := (newest_none_iff Cands).mp hnone
      contradiction
    cases hnew : newest Cands with
    | none => contradiction
    | some g =>
        have hgmax := newest_eq_some_maximal hnew
        have hgCmem := (List.mem_filter.mp hgmax.1)
        have hgProps : g ∈ E ∧ g.since ≤ m.since ∧ m.stop ≤ g.stop ∧ earlier m g = true := by
          have hp := hgCmem.2
          simp only [decide_eq_true_eq] at hp
          rcases hp with ⟨hgsin, hgsto, heg⟩
          exact ⟨hgCmem.1, hgsin, hgsto, heg⟩
        refine ⟨g, hgProps.1, ?_, hgProps.2.2.2⟩
        have hgfrontier : g ∈ frontier es t := by
          unfold frontier
          apply List.mem_filter.mpr
          constructor
          · apply List.mem_filter.mpr
            constructor
            · exact (List.mem_filter.mp hgProps.1).1
            · exact (by simp [(hel_of_memE hgProps.1).2.1] : decide (g.tx ≤ t) = true)
          · have hnotany : ¬ (es.any (fun f => f.tx ≤ t && f.key == g.key && earlier g f &&
                f.since ≤ g.since && g.stop ≤ f.stop) = true) := by
              intro ha
              rcases List.any_eq_true.mp ha with ⟨u, hues, hu⟩
              simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at hu
              rcases hu with ⟨⟨⟨⟨hutx, hukey⟩, hegu⟩, husin⟩, husto⟩
              have hgel := hel_of_memE hgProps.1
              have husinv : u.since ≤ v := by omega
              have hvustop : v < u.stop := by omega
              have huel : eligible k t v u = true := by
                unfold eligible
                simp [hukey ▸ hgel.1, hutx, husinv, hvustop]
              have huE : u ∈ E := List.mem_filter.mpr ⟨hues, huel⟩
              have huC : u ∈ Cands := by
                apply List.mem_filter.mpr
                refine ⟨huE, ?_⟩
                exact decide_eq_true ⟨by omega, by omega, earlier_trans hgProps.2.2.2 hegu⟩
              have hbad := hgmax.2 u huC
              rw [hbad] at hegu
              simp at hegu
            by_cases ha : es.any (fun f => f.tx ≤ t && f.key == g.key && earlier g f &&
                  f.since ≤ g.since && g.stop ≤ f.stop) = true
            · exact False.elim (hnotany ha)
            · have hf : es.any (fun f => f.tx ≤ t && f.key == g.key && earlier g f &&
                  f.since ≤ g.since && g.stop ≤ f.stop) = false :=
                Bool.eq_false_of_ne_true ha
              simp [hf]
        simp [Q, hgfrontier]
  rw [← hEF]
  exact congrArg (fun o : Option Event => o.bind Event.payload) (newest_filter_dominated E Q hQdom)

end TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.Versions
