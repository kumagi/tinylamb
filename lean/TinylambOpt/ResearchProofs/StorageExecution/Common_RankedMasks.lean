import TinylambOpt.ResearchGoals.StorageExecution.RankedMasks
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_RankedMasks
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.RankedMasks

abbrev hiCount (m : Machine) (n q : Nat) : Nat :=
  ((m.step q true).map (count m n)).getD 0

def bits : Nat → List (List Bool)
  | 0 => [[]]
  | n + 1 => (bits n).map (false :: ·) ++ (bits n).map (true :: ·)

theorem count_succ (m : Machine) (n q : Nat) :
    count m (n + 1) q = lowCount m n q + hiCount m n q := by
  simp [count, lowCount, hiCount]

theorem descend_bound (m : Machine) : ∀ (pre : List Bool) (n q q' off : Nat),
    descend m n q pre = some (q', off) →
    pre.length ≤ n ∧ off + count m (n - pre.length) q' ≤ count m n q
  | [], n, q, q', off, h => by
    simp [descend] at h
    rcases h with ⟨rfl, rfl⟩
    simp
  | b :: bs, 0, q, q', off, h => by simp [descend] at h
  | b :: bs, n + 1, q, q', off, h => by
    simp only [descend] at h
    cases hs : m.step q b with
    | none => simp [hs] at h
    | some q1 =>
      simp only [hs, Option.bind_some] at h
      cases hd : descend m n q1 bs with
      | none => simp [hd] at h
      | some p =>
        rcases p with ⟨last, off1⟩
        simp [hd] at h
        rcases h with ⟨rfl, rfl⟩
        have ih := descend_bound m bs n q1 last off1 hd
        rcases ih with ⟨hlen, hbound⟩
        constructor
        · simp; omega
        · have hsub : n + 1 - (b :: bs).length = n - bs.length := by simp
          rw [hsub, count_succ]
          cases b with
          | false => simp [lowCount, hs] at hbound ⊢; omega
          | true => simp [lowCount, hiCount, hs] at hbound ⊢; omega

theorem mem_words_of_length : ∀ {xs : List Bool}, xs ∈ words xs.length
  | [] => by simp [words]
  | b :: bs => by
    have ih := mem_words_of_length (xs := bs)
    simp only [List.length_cons, words, List.mem_append, List.mem_map]
    cases b
    · exact Or.inl ⟨bs, ih, rfl⟩
    · exact Or.inr ⟨bs, ih, rfl⟩

theorem rank_bound (m : Machine) : ∀ (xs : List Bool) (q r : Nat),
    rank m q xs = some r → r < count m xs.length q
  | [], q, r, h => by
    unfold rank at h
    by_cases hacc : m.accept q = true
    · simp [hacc] at h
      subst h
      simp [count, hacc]
    · have hacc' : m.accept q = false := by cases h' : m.accept q <;> simp_all
      simp [hacc'] at h
  | b :: bs, q, r, h => by
    have hlen : (b :: bs).length = bs.length + 1 := by simp
    rw [hlen, count_succ]
    unfold rank at h
    cases hs : m.step q b with
    | none => simp [hs] at h
    | some q' =>
      simp [hs] at h
      cases hr : rank m q' bs with
      | none => simp [hr] at h
      | some tail =>
        simp [hr, Option.bind_some] at h
        subst h
        have ih := rank_bound m bs q' tail hr
        cases b with
        | false =>
          simp [lowCount, hs] at ih ⊢
          omega
        | true =>
          simp [lowCount, hiCount, hs] at ih ⊢
          omega

theorem decoder_all (m : Machine) : decoder m := by
  intro q xs r hrank
  induction xs generalizing q r with
  | nil =>
    unfold rank at hrank
    by_cases hacc : m.accept q = true
    · simp [hacc] at hrank
      subst hrank
      unfold unrank
      simp [hacc]
    · have hacc' : m.accept q = false := by cases h' : m.accept q <;> simp_all
      simp [hacc'] at hrank
  | cons b bs ih =>
    unfold rank at hrank
    cases hs : m.step q b with
    | none => simp [hs] at hrank
    | some q' =>
      simp [hs] at hrank
      cases ht : rank m q' bs with
      | none => simp [ht] at hrank
      | some tail =>
        simp [ht, Option.bind_some] at hrank
        subst hrank
        have ih' := ih q' tail ht
        have hbound := rank_bound m bs q' tail ht
        have hlen : (b :: bs).length = bs.length + 1 := by simp
        unfold unrank
        simp only [hlen]
        cases b with
        | false =>
          have hlt : ¬ (lowCount m bs.length q ≤ tail) := by
            simp [lowCount, hs] at hbound ⊢
            omega
          have hdec : decide (lowCount m bs.length q ≤ tail) = false := by simp [hlt]
          simp [hdec, hs, ih', Option.bind_some]
        | true =>
          have hle : lowCount m bs.length q ≤ tail + lowCount m bs.length q := by omega
          have hdec : decide (lowCount m bs.length q ≤ tail + lowCount m bs.length q) = true := by simp [hle]
          simp [hdec, hs, Option.bind_some]
          have : tail + lowCount m bs.length q - lowCount m bs.length q = tail := by omega
          simp [this, ih']

theorem rank_cons (m : Machine) (q : Nat) (b : Bool) (bs : List Bool) :
    rank m q (b :: bs) = (m.step q b).bind
      (fun q' => (rank m q' bs).map
        (fun r => r + if b then lowCount m bs.length q else 0)) := by
  cases hs : m.step q b with
  | none => simp [rank, hs]
  | some q' =>
    cases hr : rank m q' bs with
    | none => simp [rank, hs, hr]
    | some r => simp [rank, hs, hr]

theorem run_cons (m : Machine) (q : Nat) (b : Bool) (bs : List Bool) :
    run m q (b :: bs) = (m.step q b).bind (fun q' => run m q' bs) := by
  simp [run, List.foldlM]

theorem legal_cons (m : Machine) (q : Nat) (b : Bool) (bs : List Bool) :
    legal m q (b :: bs) = (((m.step q b).map (fun q' => legal m q' bs)).getD false) := by
  simp [legal, run_cons]
  cases m.step q b <;> simp

theorem count_eq_filter_length (m : Machine) : ∀ (n q : Nat),
    count m n q = ((words n).filter (legal m q)).length
  | 0, q => by
    cases ha : m.accept q <;> simp [count, words, legal, run, ha]
  | n + 1, q => by
    rw [count_succ]
    simp only [words, List.filter_append, List.filter_map, List.length_append,
      List.length_map, Function.comp_def, legal_cons]
    cases hf : m.step q false with
    | none =>
      cases ht : m.step q true with
      | none => simp [lowCount, hiCount, hf, ht, filter_false]
      | some qt =>
        simp [lowCount, hiCount, hf, ht, filter_false]
        rw [← count_eq_filter_length m n qt]
    | some qf =>
      cases ht : m.step q true with
      | none =>
        simp [lowCount, hiCount, hf, ht, filter_false]
        rw [← count_eq_filter_length m n qf]
      | some qt =>
        simp [lowCount, hiCount, hf, ht]
        rw [← count_eq_filter_length m n qf, ← count_eq_filter_length m n qt]

theorem filter_cons_words (m : Machine) (q : Nat) (b : Bool) (n : Nat) :
    (((words n).map (b :: ·)).filter (legal m q)) =
      ((words n).filter
        (fun xs => ((m.step q b).map (fun q' => legal m q' xs)).getD false)).map
        (b :: ·) := by
  rw [List.filter_map]
  simp only [Function.comp_def, legal_cons]

theorem lowCount_eq_filter_length (m : Machine) (n q : Nat) :
    lowCount m n q = (((words n).map (false :: ·)).filter (legal m q)).length := by
  rw [List.filter_map]
  simp only [List.length_map, Function.comp_def, legal_cons]
  cases hs : m.step q false with
  | none => simp [lowCount, hs, filter_false]
  | some q' => simp [lowCount, hs, count_eq_filter_length]

theorem ordinal_generic (m : Machine) : ordinal m := by
  intro q xs
  induction xs generalizing q with
  | nil =>
    intro hlegal
    have hacc : m.accept q = true := by simpa [legal, run] using hlegal
    cases ha : m.accept q <;> simp_all [rank, words, legal, run]
  | cons b bs ih =>
    intro hlegal
    have hlen : (b :: bs).length = bs.length + 1 := by simp
    rw [hlen, words, List.filter_append, filter_cons_words, filter_cons_words]
    have hleg' : (((m.step q b).map (fun q' => legal m q' bs)).getD false) = true := by
      simpa [legal_cons] using hlegal
    cases hs : m.step q b with
    | none => simp [hs] at hleg'
    | some q' =>
      simp [hs] at hleg'
      have htail := ih q' hleg'
      have hmem' : bs ∈ (words bs.length).filter (legal m q') :=
        List.mem_filter.mpr ⟨mem_words_of_length, hleg'⟩
      cases b with
      | false =>
        simp only [rank_cons, hs, Bool.false_eq_true, ite_false, Nat.add_zero,
          Option.bind_some, Option.map_some, Option.some.injEq, htail,
          Option.map_some, Option.getD_some]
        have hmem : false :: bs ∈
            ((words bs.length).filter (legal m q')).map (false :: ·) :=
          List.mem_map.mpr ⟨bs, hmem', rfl⟩
        rw [List.idxOf_append, ite_eq_left hmem, idxOf_cons_map _ _ _ hmem']
      | true =>
        simp only [rank_cons, hs, ite_true, Option.bind_some, Option.map_some,
          Option.some.injEq, htail, Option.map_some, Option.getD_some]
        have hleft_len :
            (((words bs.length).filter
              (fun xs => ((m.step q false).map (fun q0 => legal m q0 xs)).getD false)).map
              (false :: ·)).length = lowCount m bs.length q := by
          calc
            (((words bs.length).filter
              (fun xs => ((m.step q false).map (fun q0 => legal m q0 xs)).getD false)).map
              (false :: ·)).length =
                (((words bs.length).map (false :: ·)).filter (legal m q)).length := by
                  rw [filter_cons_words]
            _ = lowCount m bs.length q := (lowCount_eq_filter_length m bs.length q).symm
        have hnot : true :: bs ∉
            ((words bs.length).filter
              (fun xs => ((m.step q false).map (fun q0 => legal m q0 xs)).getD false)).map
              (false :: ·) := by
          simp [List.mem_map]
        rw [List.idxOf_append, ite_eq_right hnot, hleft_len,
          idxOf_cons_map ((words bs.length).filter (legal m q')) true bs hmem']

theorem splitCode_of (m : Machine) : splitCode m := by
  intro q a b q' off hdesc
  induction a generalizing q q' off with
  | nil =>
    simp [descend] at hdesc
    rcases hdesc with ⟨rfl, rfl⟩
    simp
  | cons x xs ih =>
    have hlen : (x :: xs).length + b.length = (xs.length + b.length) + 1 := by
      simp
      omega
    rw [hlen] at hdesc
    simp only [descend] at hdesc
    cases hs : m.step q x with
    | none => simp [hs] at hdesc
    | some q1 =>
      simp only [hs] at hdesc
      cases hd : descend m (xs.length + b.length) q1 xs with
      | none => simp [hd] at hdesc
      | some p =>
        rcases p with ⟨last, off1⟩
        simp [hd] at hdesc
        rcases hdesc with ⟨rfl, rfl⟩
        have ih' := ih q1 last off1 hd
        simp only [List.cons_append, rank_cons, hs, Option.bind_some,
          List.length_append, ih']
        cases hr : rank m last b with
        | none => simp
        | some rb =>
          simp only [Option.map_some]
          cases x <;>
            simp only [Bool.false_eq_true, ite_false, ite_true, Nat.add_zero,
              Option.some.injEq] <;> omega

theorem sum_map_zero {α : Type} (xs : List α) : (xs.map (fun _ => (0 : Nat))).sum = 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp [ih]

theorem unrank_any_cons (m : Machine) (n q r : Nat) (b : Bool) (bs : List Bool) :
    Option.any (fun xs => (b :: bs).isPrefixOf xs) (unrank m (n + 1) q r) =
      if decide (lowCount m n q ≤ r) then
        (if b then ((m.step q true).map (fun q' =>
          Option.any (fun xs => bs.isPrefixOf xs)
            (unrank m n q' (r - lowCount m n q)))).getD false else false)
      else
        (if b then false else ((m.step q false).map (fun q' =>
          Option.any (fun xs => bs.isPrefixOf xs) (unrank m n q' r))).getD false) := by
  cases b with
  | false =>
    by_cases hle : lowCount m n q ≤ r
    · have hd : decide (lowCount m n q ≤ r) = true := by simp [hle]
      cases hs : m.step q true with
      | none => simp [unrank, hd, hs]
      | some qt =>
        cases hu : unrank m n qt (r - lowCount m n q) with
        | none => simp [unrank, hd, hs, hu]
        | some tail => simp [unrank, hd, hs, hu, List.isPrefixOf]
    · have hd : decide (lowCount m n q ≤ r) = false := by simp [hle]
      cases hs : m.step q false with
      | none => simp [unrank, hd, hs]
      | some qf =>
        cases hu : unrank m n qf r with
        | none => simp [unrank, hd, hs, hu]
        | some tail => simp [unrank, hd, hs, hu, List.isPrefixOf]
  | true =>
    by_cases hle : lowCount m n q ≤ r
    · have hd : decide (lowCount m n q ≤ r) = true := by simp [hle]
      cases hs : m.step q true with
      | none => simp [unrank, hd, hs]
      | some qt =>
        cases hu : unrank m n qt (r - lowCount m n q) with
        | none => simp [unrank, hd, hs, hu]
        | some tail => simp [unrank, hd, hs, hu, List.isPrefixOf]
    · have hd : decide (lowCount m n q ≤ r) = false := by simp [hle]
      cases hs : m.step q false with
      | none => simp [unrank, hd, hs]
      | some qf =>
        cases hu : unrank m n qf r with
        | none => simp [unrank, hd, hs, hu]
        | some tail => simp [unrank, hd, hs, hu, List.isPrefixOf]

theorem unrank_total (m : Machine) : ∀ (n q r : Nat),
    r < count m n q → ∃ xs, unrank m n q r = some xs
  | 0, q, r, h => by
    cases ha : m.accept q with
    | false => simp [count, ha] at h
    | true =>
      simp [count, ha] at h
      have hr : r = 0 := by omega
      subst r
      exact ⟨[], by simp [unrank, ha]⟩
  | n + 1, q, r, h => by
    rw [count_succ] at h
    by_cases hl : r < lowCount m n q
    · cases hs : m.step q false with
      | none => simp [lowCount, hs, filter_false] at hl
      | some qf =>
        obtain ⟨bs, hbs⟩ := unrank_total m n qf r (by simpa [lowCount, hs] using hl)
        have hb : decide (lowCount m n q ≤ r) = false := by simp [hl]
        exact ⟨false :: bs, by simp [unrank, hb, hs, hbs]⟩
    · have hle : lowCount m n q ≤ r := by omega
      cases hs : m.step q true with
      | none => simp [hiCount, hs] at h; omega
      | some qt =>
        simp [hiCount, hs] at h
        obtain ⟨bs, hbs⟩ := unrank_total m n qt (r - lowCount m n q) (by omega)
        exact ⟨true :: bs, by simp [unrank, hle, hs, hbs]⟩

theorem prefixRange_generic (m : Machine) : prefixRange m := by
  intro n q pre q' off r hdesc hr
  induction pre generalizing n q q' off r with
  | nil =>
    simp [descend] at hdesc
    rcases hdesc with ⟨rfl, rfl⟩
    obtain ⟨xs, hx⟩ := unrank_total m n q r hr
    simp [hx, hr, List.isPrefixOf]
  | cons b bs ih =>
    cases n with
    | zero => simp [descend] at hdesc
    | succ n =>
      simp only [descend] at hdesc
      cases hs : m.step q b with
      | none => simp [hs] at hdesc
      | some q1 =>
        simp only [hs, Option.bind_some] at hdesc
        cases hd : descend m n q1 bs with
        | none => simp [hd] at hdesc
        | some p =>
          rcases p with ⟨last, off1⟩
          simp [hd] at hdesc
          have hdb := descend_bound m bs n q1 last off1 hd
          have hsub : n + 1 - (b :: bs).length = n - bs.length := by simp
          rw [count_succ] at hr
          rw [hsub]
          cases b with
          | false =>
            simp only [Bool.false_eq_true, ite_false, Nat.add_zero] at hdesc
            rcases hdesc with ⟨rfl, rfl⟩
            by_cases hl : r < lowCount m n q
            · have hddec : decide (lowCount m n q ≤ r) = false := by simp [hl]
              rw [unrank_any_cons]
              simp only [hddec, Bool.false_eq_true, ite_false, hs,
                Option.map_some, Option.getD_some]
              have hr' : r < count m n q1 := by
                simpa [lowCount, hs] using hl
              exact ih n q1 last off1 r hd hr'
            · have hle : lowCount m n q ≤ r := by omega
              have hout : ¬ (off1 ≤ r ∧ r < off1 + count m (n - bs.length) last) := by
                have hb := hdb.2
                have hlow : lowCount m n q = count m n q1 := by simp [lowCount, hs]
                omega
              rw [unrank_any_cons]
              simp [hle, hout]
          | true =>
            simp only [ite_true] at hdesc
            rcases hdesc with ⟨rfl, rfl⟩
            by_cases hle : lowCount m n q ≤ r
            · have hddec : decide (lowCount m n q ≤ r) = true := by simp [hle]
              rw [unrank_any_cons]
              simp only [hddec, ite_true, hs, Option.map_some, Option.getD_some]
              have hr' : r - lowCount m n q < count m n q1 := by
                simp [hiCount, hs] at hr
                omega
              have hcond :
                  (off1 + lowCount m n q ≤ r ∧
                    r < off1 + lowCount m n q + count m (n - bs.length) last) ↔
                  (off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last) := by
                constructor <;> rintro ⟨h1, h2⟩ <;> constructor <;> omega
              have hdec : decide
                  (off1 + lowCount m n q ≤ r ∧
                    r < off1 + lowCount m n q + count m (n - bs.length) last) =
                  decide
                  (off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last) := by
                by_cases hh : off1 ≤ r - lowCount m n q ∧
                    r - lowCount m n q < off1 + count m (n - bs.length) last
                · have hh2 := hcond.mpr hh
                  simp [hh, hh2]
                · have hh2 : ¬ (off1 + lowCount m n q ≤ r ∧
                      r < off1 + lowCount m n q + count m (n - bs.length) last) := by
                    intro hc
                    exact hh (hcond.mp hc)
                  simp [hh, hh2]
              rw [hdec]
              exact ih n q1 last off1 (r - lowCount m n q) hd hr'
            · have hl : r < lowCount m n q := by omega
              have hout : ¬ (off1 + lowCount m n q ≤ r ∧
                  r < off1 + lowCount m n q + count m (n - bs.length) last) := by omega
              rw [unrank_any_cons]
              have hddec : decide (lowCount m n q ≤ r) = false := by simp [hl]
              simp [hddec, hout]

theorem run_append (m : Machine) (q : Nat) (a b : List Bool) :
    run m q (a ++ b) = (run m q a).bind (fun q' => run m q' b) := by
  induction a generalizing q with
  | nil => simp [run]
  | cons x xs ih => simp [run_cons, ih, Option.bind_assoc]

theorem option_map_ext {α : Type} (o : Option α) (f g : α → Nat)
    (h : ∀ x, f x = g x) : (o.map f).getD 0 = (o.map g).getD 0 := by
  cases o with
  | none => simp
  | some x => simp [h]

theorem cofactor_all (m : Machine) : ∀ a b q, count m (a + b) q =
    ((words a).map (fun pre => ((run m q pre).map (count m b)).getD 0)).sum := by
  intro a
  induction a with
  | zero =>
      intro b q
      simp [words, run]
  | succ a ih =>
      have run_cons_getD (q : Nat) (bit : Bool) (pre : List Bool) (c : Nat) :
          ((run m q (bit :: pre)).map (count m c)).getD 0 =
            ((m.step q bit).map (fun q' => ((run m q' pre).map (count m c)).getD 0)).getD 0 := by
        cases hs : m.step q bit with
        | none => simp [run, List.foldlM_cons, hs]
        | some q' => simp [run, List.foldlM_cons, hs]
      have sum_run_cons (q : Nat) (bit : Bool) (c : Nat) :
          (((words a).map (fun pre => bit :: pre)).map
              (fun pre => ((run m q pre).map (count m c)).getD 0)).sum =
            ((m.step q bit).map (fun q' => count m (a + c) q')).getD 0 := by
        simp only [List.map_map]
        change ((words a).map (fun pre => ((run m q (bit :: pre)).map (count m c)).getD 0)).sum =
          ((m.step q bit).map (fun q' => count m (a + c) q')).getD 0
        cases hstep : m.step q bit with
        | none =>
            rw [show ((words a).map (fun pre => ((run m q (bit :: pre)).map (count m c)).getD 0)) =
                (words a).map (fun _ => (0 : Nat)) by
                  apply List.map_congr_left
                  intro pre hp
                  simp [run_cons_getD, hstep]]
            simp
            exact sum_map_zero (words a)
        | some q' =>
            rw [show ((words a).map (fun pre => ((run m q (bit :: pre)).map (count m c)).getD 0)) =
                (words a).map (fun pre => ((run m q' pre).map (count m c)).getD 0) by
                  apply List.map_congr_left
                  intro pre hp
                  simp [run_cons_getD, hstep]]
            exact (ih c q').symm
      intro b q
      rw [Nat.succ_add]
      simp only [count, words, List.map_append, List.sum_append]
      rw [sum_run_cons q false b, sum_run_cons q true b]

theorem map_bind_getD {α β : Type} (o : Option α) (f : α → Option β)
    (g : β → Nat) :
    ((o.bind f).map g).getD 0 =
      (o.map (fun x => ((f x).map g).getD 0)).getD 0 := by
  cases o <;> simp

theorem isNone_bind_some {α β : Type} (o : Option α) (f : α → β) :
    (o.bind (fun x => some (f x))).isNone = o.isNone := by
  cases o <;> simp

end TinylambOpt.ResearchProofs.StorageExecution.Common_RankedMasks
