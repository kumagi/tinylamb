import TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c
open TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights

namespace V1
def wcount (incoming : Std.HashMap Nat (List Nat)) (k : Nat) (l : List (Nat × Nat)) : Nat :=
  (l.flatMap (fun p => (incoming.getD p.1 []).filter (fun c => c == k) |>.map (fun _ => p.2))).sum

def wOf (members : Nat → Nat) (prev : Option Nat) : Nat :=
  match prev with
  | none => 0
  | some f => members f

def probeAux (prev : Option Nat) (rows : List Message) : Nat :=
  rows.zipIdx.countP fun (r, i) =>
    (if i == 0 then prev else rows[i - 1]?.map Prod.fst) != some r.1

def passes (m : ForumMessage) (f : Nat) : Bool :=
  m.forum == some f && m.year == 2012 && m.parent.isSome

def block (ms : List ForumMessage) (f : Nat) : List (Option Int) :=
  (ms.filter (fun m => passes m f)).map ForumMessage.score

def feed (incoming : Std.HashMap Nat (List Nat))
    (s : Std.HashMap Nat Nat × Nat) (p : Nat × Nat) : Std.HashMap Nat Nat × Nat :=
  let (person, w) := p
  let block := incoming.getD person []
  (block.foldl (fun h c => h.insert c (h.getD c 0 + w)) s.1, s.2 + block.length)

def pos (v : Option Int) : Bool := v.any fun x => 0 < x

def rng (y : Int) : Bool := decide (2010 ≤ y) && decide (y ≤ 2014)

def pendList (pre : List Reply) (id : Nat) : List (Option Int) :=
  (pre.filter fun b => b.parent == some id && pos b.score).map Reply.score

def kids (r : Reply) (a : Reply) : List (Option Int) :=
  if r.parent == some a.id && pos r.score then [r.score] else []

theorem weighted_fold_getD (m : Std.HashMap Nat Nat) (cs : List Nat) (k w : Nat) :
    (cs.foldl (fun h c => h.insert c (h.getD c 0 + w)) m).getD k 0 =
      m.getD k 0 + cs.count k * w := by
  induction cs generalizing m with
  | nil => simp
  | cons c cs ih =>
      simp only [List.foldl_cons]
      rw [ih, Std.HashMap.getD_insert]
      by_cases h : c == k
      · have hc : c = k := by simpa using h
        subst c
        simp [Nat.succ_mul, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      · rw [ite_eq_right h]
        simp [h, List.count_cons]

theorem feed_getD (incoming) (s) (x w k : Nat) :
    (feed incoming s (x, w)).1.getD k 0 = s.1.getD k 0 + w * (incoming.getD x []).count k := by
  simp [feed, weighted_fold_getD, Nat.mul_comm]

theorem map_const_sum (l : List Nat) (w : Nat) : (l.map (fun _ => w)).sum = l.length * w := by
  induction l with
  | nil => simp
  | cons a l ih => simp [ih, Nat.succ_mul, Nat.add_comm, Nat.add_left_comm]

theorem wcount_cons (incoming) (k x w : Nat) (l : List (Nat × Nat)) :
    wcount incoming k ((x, w) :: l) = w * (incoming.getD x []).count k + wcount incoming k l := by
  simp [wcount, map_const_sum, ← List.count_eq_length_filter, Nat.mul_comm]

theorem fold_getD_eq (incoming) (l : List (Nat × Nat)) (m : Std.HashMap Nat Nat) (N k : Nat) :
    (l.foldl (feed incoming) (m, N)).1.getD k 0 = m.getD k 0 + wcount incoming k l := by
  induction l generalizing m N with
  | nil => simp [wcount]
  | cons p l ih =>
      rcases p with ⟨x, w⟩
      rw [List.foldl_cons, ih, feed_getD]
      change m.getD k 0 + w * (incoming.getD x []).count k + wcount incoming k l =
        m.getD k 0 + wcount incoming k ((x, w) :: l)
      rw [wcount_cons]
      omega

theorem fold_snd_eq (incoming) (l : List (Nat × Nat)) (m : Std.HashMap Nat Nat) (N : Nat) :
    (l.foldl (feed incoming) (m, N)).2 = N + (l.flatMap (fun p => incoming.getD p.1 [])).length := by
  induction l generalizing m N with
  | nil => simp
  | cons p l ih =>
      rw [List.foldl_cons, ih]
      rcases p with ⟨x, w⟩
      simp [feed, Nat.add_assoc]

theorem wcount_perm (incoming) (k) {l₁ l₂ : List (Nat × Nat)} (h : List.Perm l₁ l₂) :
    wcount incoming k l₁ = wcount incoming k l₂ := by
  exact List.Perm.sum_nat (h.flatMap_right (fun p => (incoming.getD p.1 []).filter (fun c => c == k) |>.map (fun _ => p.2)))

theorem flatlen_perm (incoming : Std.HashMap Nat (List Nat)) {l₁ l₂ : List (Nat × Nat)} (h : List.Perm l₁ l₂) :
    (l₁.flatMap (fun p => incoming.getD p.1 [])).length = (l₂.flatMap (fun p => incoming.getD p.1 [])).length := by
  exact List.Perm.length_eq (h.flatMap_right (fun p => incoming.getD p.1 []))

theorem filter_key_eq_single {l : List (Nat × Nat)}
    (hkeys : l.Pairwise (fun a b => (a.1 == b.1) = false)) (k v : Nat)
    (hmem : (k, v) ∈ l) : l.filter (fun p => p.1 == k) = [(k, v)] := by
  induction l with
  | nil => simp at hmem
  | cons p ps ih =>
      simp only [List.pairwise_cons] at hkeys
      rcases hkeys with ⟨hnot, hps⟩
      cases hmem with
      | head =>
          simp
          intro a b hab haeq
          have hbad := hnot (a, b) hab
          simp [haeq] at hbad
      | tail _ htail =>
          by_cases hp : p.1 == k
          · have hbad := hnot (k, v) htail
            simp [hp] at hbad
          · simpa [hp] using ih hps htail

theorem filter_key_eq (H : Std.HashMap Nat Nat) (x : Nat) :
    H.toList.filter (fun p => p.1 == x) =
      if h : x ∈ H then [(x, H.getD x 0)] else [] := by
  by_cases hx : x ∈ H
  · simp only [dif_pos hx]
    have hmem : (x, H.getD x 0) ∈ H.toList := by
      rw [Std.HashMap.mem_toList_iff_getElem?_eq_some]
      exact Std.HashMap.getElem?_eq_some_getD hx
    exact filter_key_eq_single (Std.HashMap.distinct_keys_toList (m := H)) x (H.getD x 0) hmem
  · simp only [dif_neg hx]
    rw [List.filter_eq_nil_iff]
    intro p hp hpkey
    have hpx : p.1 = x := by simpa using hpkey
    have hxp : x == p.1 := by simp [hpx]
    have hentry : (x, p.2) ∈ H.toList := by
      rw [Std.HashMap.mem_toList_iff_getElem?_eq_some]
      rw [Std.HashMap.getElem?_eq_some_iff_exists_beq_and_mem_toList]
      exact ⟨p.1, hxp, hp⟩
    have hs : (H[x]?).isSome := by
      rw [Std.HashMap.mem_toList_iff_getElem?_eq_some] at hentry
      simp [hentry]
    exact hx (Std.HashMap.isSome_getElem?_iff_mem.mp hs)

theorem beq_comm_nat (a b : Nat) : (a == b) = (b == a) := by
  by_cases h : a == b
  · have hab : a = b := by simpa using h
    simp [hab]
  · have hab : a ≠ b := by intro heq; exact h (by simp [heq])
    have hba : b ≠ a := by intro heq; exact hab heq.symm
    simp [h, hab, hba]

theorem toList_nodup (m : Std.HashMap Nat Nat) : m.toList.Nodup := by
  rw [List.nodup_iff_pairwise_ne]
  exact (Std.HashMap.distinct_keys_toList (m := m)).imp (by
    intro a b h
    intro heq
    subst b
    simp at h)

theorem filter_key_eq_left (H : Std.HashMap Nat Nat) (x : Nat) :
    H.toList.filter (fun p => x == p.1) =
      if h : x ∈ H then [(x, H.getD x 0)] else [] := by
  have h0 := filter_key_eq H x
  by_cases hx : x ∈ H
  · rw [dif_pos hx] at h0 ⊢
    rw [← h0]
    apply List.filter_congr
    intro p hp
    exact beq_comm_nat x p.1
  · rw [dif_neg hx] at h0 ⊢
    rw [← h0]
    apply List.filter_congr
    intro p hp
    exact beq_comm_nat x p.1

theorem count_of_mem_nodup {α : Type} [DecidableEq α] {a : α} {l : List α}
    (hnd : l.Nodup) (h : a ∈ l) : l.count a = 1 := by
  induction l with
  | nil => simp at h
  | cons b bs ih =>
      rw [List.nodup_cons] at hnd
      rcases hnd with ⟨hb, hbs⟩
      by_cases hba : b == a
      · have heq : b = a := by simpa using hba
        subst b
        simpa [List.count_cons, List.count_eq_zero_of_not_mem hb]
      · cases h with
        | head => exact (hba (by simp)).elim
        | tail _ ht =>
            simpa [List.count_cons, hba] using ih hbs ht

theorem toList_value (m : Std.HashMap Nat Nat) {p : Nat × Nat} (hp : p ∈ m.toList) :
    p.2 = m.getD p.1 0 := by
  rw [Std.HashMap.mem_toList_iff_getElem?_eq_some] at hp
  rw [Std.HashMap.getD_eq_getD_getElem?, hp]
  simp

theorem mem_foldl_hist (m0 : Std.HashMap Nat Nat) (xs : List Nat) {x : Nat}
    (h : x ∈ m0 ∨ 0 < xs.count x) :
    x ∈ xs.foldl (fun m y => m.insert y (m.getD y 0 + 1)) m0 := by
  induction xs generalizing m0 with
  | nil => simpa using h
  | cons y ys ih =>
      simp only [List.foldl_cons]
      apply ih (m0 := m0.insert y (m0.getD y 0 + 1))
      rcases h with hmem | hc
      · exact Or.inl (Std.HashMap.mem_insert.mpr (Or.inr hmem))
      · by_cases hy : y == x
        · exact Or.inl (Std.HashMap.mem_insert.mpr (Or.inl hy))
        · exact Or.inr (by simpa [List.count_cons, hy] using hc)

theorem allPos_foldl_hist (m0 : Std.HashMap Nat Nat) (xs : List Nat)
    (h0 : ∀ p ∈ m0.toList, 0 < p.2) :
    ∀ p ∈ (xs.foldl (fun m y => m.insert y (m.getD y 0 + 1)) m0).toList, 0 < p.2 := by
  induction xs generalizing m0 with
  | nil => exact h0
  | cons y ys ih =>
      apply ih
      intro p hp
      have hperm := Std.HashMap.toList_insert_perm (m := m0) (k := y) (v := m0.getD y 0 + 1)
      have hp' : p ∈ (y, m0.getD y 0 + 1) :: m0.toList.filter (fun q => !(y == q.1)) :=
        hperm.mem_iff.mp hp
      rw [List.mem_cons] at hp'
      rcases hp' with hphead | hptail
      · have hpeq : p = (y, m0.getD y 0 + 1) := by simpa using hphead
        subst p
        simp
      · exact h0 p (List.mem_filter.mp hptail).1

theorem nodup_filter (p : Nat × Nat → Bool) {l : List (Nat × Nat)} (h : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.nodup_cons] at h
      rcases h with ⟨ha, has⟩
      by_cases hp : p a
      · rw [List.filter_cons_of_pos hp]
        rw [List.nodup_cons]
        constructor
        · intro hm
          exact ha (List.mem_filter.mp hm).1
        · exact ih has
      · rw [List.filter_cons_of_neg hp]
        exact ih has

theorem flatlen_eraseDups_perm (incoming : Std.HashMap Nat (List Nat))
    {a b : List Nat} (h : List.Perm a b) :
    (a.flatMap (fun x => incoming.getD x [])).length =
      (b.flatMap (fun x => incoming.getD x [])).length := by
  exact List.Perm.length_eq (h.flatMap_right (fun x => incoming.getD x []))

theorem count_pos_of_mem (x : Nat) {xs : List Nat} (h : x ∈ xs) : 0 < xs.count x := by
  induction xs with
  | nil => simp at h
  | cons a as ih =>
      rw [List.mem_cons] at h
      rcases h with hx | hx
      · subst a
        simp [List.count_cons]
      · by_cases hax : a == x
        · have heq : a = x := by simpa using hax
          subst a
          simp [List.count_cons]
        · simpa [List.count_cons, hax] using ih hx

theorem index_getD_general_count (es : List Edge) (m : Std.HashMap Nat (List Nat)) (x k : Nat) :
    ((es.foldl (fun m e => m.insert e.1 (e.2 :: m.getD e.1 [])) m).getD x []).count k =
      (m.getD x []).count k + ((es.filter fun e => e.1 == x).map Prod.snd).count k := by
  induction es generalizing m with
  | nil => simp
  | cons e es ih =>
      rcases e with ⟨u, v⟩
      simp only [List.foldl_cons]
      rw [ih (m := m.insert u (v :: m.getD u []))]
      rw [Std.HashMap.getD_insert]
      by_cases hux : u == x
      · have heq : u = x := by simpa using hux
        subst u
        simp [hux, List.filter_cons, List.map_cons, List.count_cons, Nat.add_assoc, Nat.add_comm]
        omega
      · simp [hux, List.filter_cons, List.map_cons, Nat.add_assoc]

theorem index_getD_general_length (es : List Edge) (m : Std.HashMap Nat (List Nat)) (x : Nat) :
    ((es.foldl (fun m e => m.insert e.1 (e.2 :: m.getD e.1 [])) m).getD x []).length =
      (m.getD x []).length + ((es.filter fun e => e.1 == x).map Prod.snd).length := by
  induction es generalizing m with
  | nil => simp
  | cons e es ih =>
      rcases e with ⟨u, v⟩
      simp only [List.foldl_cons]
      rw [ih (m := m.insert u (v :: m.getD u []))]
      rw [Std.HashMap.getD_insert]
      by_cases hux : u == x
      · have heq : u = x := by simpa using hux
        subst u
        simp [hux, List.filter_cons, List.map_cons, Nat.add_assoc, Nat.add_comm]
        omega
      · simp [hux, List.filter_cons, List.map_cons, Nat.add_assoc]

theorem countP_or_disjoint {α : Type} (l : List α) (p q : α → Bool)
    (h : ∀ a ∈ l, p a = true → q a = false) :
    l.countP (fun a => p a || q a) = l.countP p + l.countP q := by
  induction l with
  | nil => simp
  | cons a l ih =>
      have hpq := h a (by simp)
      have ht := ih (by intro b hb hpb; exact h b (by simp [hb]) hpb)
      by_cases hpa : p a = true
      · have hqa : q a = false := hpq hpa
        simp [List.countP_cons, hpa, hqa, ht, Nat.add_comm, Nat.add_assoc]
        omega
      · have hqa : q a = true ∨ q a = false := by cases q a <;> simp
        cases hqa with
        | inl hqat => simp [hpa, hqat, ht, Nat.add_comm, Nat.add_assoc]
        | inr hqaf => simp [hpa, hqaf, ht]

theorem count_flatMap_add_head (es : List Edge) (x : Nat) (xs : List Nat) (country : Nat) :
    (es.flatMap (fun e => ((x :: xs).filter (fun y => y == e.1)).map fun _ => e.2)).count country =
      ((es.filter fun e => e.1 == x).map Prod.snd).count country +
        (es.flatMap (fun e => (xs.filter (fun y => y == e.1)).map fun _ => e.2)).count country := by
  induction es with
  | nil => simp
  | cons e es ih =>
      rcases e with ⟨p, c⟩
      simp only [List.filter_cons] at ih ⊢
      by_cases hpx : p == x
      · have heq : p = x := by simpa using hpx
        subst p
        simp only [List.flatMap_cons, List.map_cons, hpx, ↓reduceIte, List.count_cons, List.count_append]
        rw [ih]
        omega
      · have hpbeq : (p == x) = false := by simpa using hpx
        have hxbeq : (x == p) = false := by
          rw [beq_comm_nat x p]
          exact hpbeq
        simp only [List.flatMap_cons, List.map_cons, hpbeq, hxbeq, Bool.false_eq_true,
          ↓reduceIte, List.count_cons, List.count_append]
        rw [ih]
        omega

theorem count_flatMap_flip (es : List Edge) (active : List Nat) (country : Nat) :
    (active.flatMap (fun x => (es.filter fun e => e.1 == x).map Prod.snd)).count country =
      (es.flatMap (fun (person, c) => (active.filter (fun x => x == person)).map fun _ => c)).count country := by
  induction active with
  | nil =>
      have hempty : es.flatMap (fun _ : Edge => ([] : List Nat)) = [] := by
        induction es with
        | nil => rfl
        | cons e es ihe => simp [List.flatMap_cons, ihe]
      simp [hempty]
  | cons x xs ih =>
      rw [count_flatMap_add_head]
      simp only [List.flatMap_cons, List.count_append]
      rw [ih]

theorem flatMap_length_congr {α β γ : Type} (l : List α) (f : α → List β) (g : α → List γ)
    (h : ∀ a ∈ l, (f a).length = (g a).length) :
    (l.flatMap f).length = (l.flatMap g).length := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp [List.flatMap_cons, List.length_append, h a (by simp),
        ih (by intro b hb; exact h b (by simp [hb]))]

theorem flatMap_count_congr {α : Type} (l : List α) (f g : α → List Nat) (k : Nat)
    (h : ∀ a ∈ l, (f a).count k = (g a).count k) :
    (l.flatMap f).count k = (l.flatMap g).count k := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp [List.flatMap_cons, List.count_append, h a (by simp),
        ih (by intro b hb; exact h b (by simp [hb]))]

theorem zipIdx_add (rows : List Message) (start : Nat) :
    rows.zipIdx (start + 1) = (rows.zipIdx start).map (fun p => (p.1, p.2 + 1)) := by
  induction rows generalizing start with
  | nil => rfl
  | cons a as ih =>
      rw [List.zipIdx_cons, List.zipIdx_cons, ih]
      simp only [List.map_cons]

theorem countP_map {α β : Type} (f : α → β) (p : β → Bool) (l : List α) :
    (l.map f).countP p = l.countP (fun x => p (f x)) := by
  induction l with
  | nil => rfl
  | cons x xs ih => rw [List.map_cons, List.countP_cons, List.countP_cons, ih]

theorem countP_congr {α : Type} {p q : α → Bool} {l : List α}
    (h : ∀ x ∈ l, p x = q x) : l.countP p = l.countP q := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      rw [List.countP_cons, List.countP_cons, h a (by simp),
        ih (by intro x hx; exact h x (by simp [hx]))]

theorem nodup_flatMap_filter_length (d : List Nat) (hd : d.Nodup) (es : List Edge) :
    (d.flatMap (fun x => es.filter (fun e => e.1 == x))).length =
      es.countP (fun e => d.contains e.1) := by
  induction d with
  | nil => simp
  | cons x d ih =>
      rw [List.nodup_cons] at hd
      rcases hd with ⟨hxnot, hdnd⟩
      simp only [List.flatMap_cons, List.length_append]
      rw [ih hdnd]
      have hdis : ∀ e ∈ es, (e.1 == x) = true → d.contains e.1 = false := by
        intro e he hx
        have heq : e.1 = x := by simpa using hx
        simpa [heq, hxnot]
      have hcnt := countP_or_disjoint es (fun e => e.1 == x) (fun e => d.contains e.1) hdis
      have hcont : es.countP (fun e => (x :: d).contains e.1) =
          es.countP (fun e => e.1 == x || d.contains e.1) := by
        apply List.countP_congr
        intro e he
        simp [List.contains_cons]
      rw [hcont, hcnt]
      simp [List.countP_eq_length_filter]

theorem cons_getElem_map_fst (row : Message) (rows : List Message) (i : Nat) :
    ((row :: rows)[i]?.map Prod.fst) =
      (if i == 0 then some row.1 else rows[i - 1]?.map Prod.fst) := by
  cases i <;> simp

theorem probeAux_cons (prev : Option Nat) (row : Message) (rows : List Message) :
    probeAux prev (row :: rows) =
      (if prev != some row.1 then 1 else 0) + probeAux (some row.1) rows := by
  unfold probeAux
  rw [List.zipIdx_cons, List.countP_cons]
  simp only [Nat.zero_eq, Nat.zero_sub, if_pos rfl, List.getElem?_cons_zero,
    Option.map_some]
  rw [zipIdx_add rows 0, countP_map, Nat.add_comm]
  apply congrArg (fun t => (if prev != some row.1 then 1 else 0) + t)
  apply countP_congr
  intro x hx
  rcases x with ⟨r, i⟩
  simp [cons_getElem_map_fst]

theorem probeFold_aux (prev : Option Nat) (rows : List Message) (n : Nat) :
    (rows.foldl (fun (p, m) (f, _, _) => (some f, m + (!(p == some f)).toNat)) (prev, n)).2 =
      n + probeAux prev rows := by
  induction rows generalizing prev n with
  | nil => simp [probeAux]
  | cons row rows ih =>
      rcases row with ⟨f, y, v⟩
      simp only [List.foldl_cons]
      change (rows.foldl (fun (p, m) (f, _, _) => (some f, m + (!(p == some f)).toNat))
        (some f, n + (!(prev == some f)).toNat)).2 = _
      rw [ih (prev := some f) (n := n + (!(prev == some f)).toNat), probeAux_cons]
      simp only [Prod.fst]
      have h : (!(prev == some f)).toNat = (if prev != some f then 1 else 0) := by
        by_cases hpf : prev == some f
        · have hp : prev = some f := by simpa using hpf
          simp [hpf, hp]
        · have hp : prev ≠ some f := by intro heq; exact hpf (by simp [heq])
          simp [hpf, hp]
      rw [h]
      omega

theorem probeAux_none (rows : List Message) :
    probeAux none rows =
      rows.zipIdx.countP (fun (r, i) => i == 0 || rows[i - 1]?.map Prod.fst != some r.1) := by
  unfold probeAux
  apply countP_congr
  intro x hx
  rcases x with ⟨r, i⟩
  by_cases hi : i == 0 <;> simp [hi]

theorem histogram_getD_general_nat (m : Std.HashMap Nat Nat) (xs : List Nat) (k : Nat) :
    (xs.foldl (fun m x => m.insert x (m.getD x 0 + 1)) m).getD k 0 =
      m.getD k 0 + xs.count k := by
  induction xs generalizing m with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [ih, Std.HashMap.getD_insert]
      by_cases h : x == k
      · have hx : x = k := by simpa using h
        subst x
        rw [if_pos h]
        simp [List.count_cons, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      · rw [if_neg h]
        simp [h, List.count_cons]

theorem count_map_fst (es : List Edge) (i : Nat) :
    (es.map Prod.fst).count i = (es.filter fun e => e.1 == i).length := by
  induction es with
  | nil => simp
  | cons e es ih =>
      rcases e with ⟨u, v⟩
      simp only [List.map_cons, List.count_cons, List.filter_cons]
      by_cases h : u == i <;> simp [h, ih, Nat.add_comm]

theorem filter_map_const_eq_replicate (es : List Edge) (id : Nat) (age : Option Int) :
    (es.filter (fun e => e.1 == id)).map (fun _ => age) =
      List.replicate ((es.filter fun e => e.1 == id).length) age := by
  induction es with
  | nil => simp
  | cons e es ih =>
      by_cases h : e.1 == id
      · simp [h]
        rw [ih]
        rw [show (List.filter (fun e => e.fst == id) es).length + 1 =
            Nat.succ (List.filter (fun e => e.fst == id) es).length by omega,
          List.replicate_succ]
      · simp [h, ih]

theorem rng_true_iff (y : Int) : rng y = true ↔ 2010 ≤ y ∧ y ≤ 2014 := by
  simp [rng]

theorem arrive_years (s : State) (r : Reply) :
    (arrive s r).years = s.years.insert r.id r.year := by
  simp only [arrive, Id.run]
  repeat' (first | split | simp [credit] | rfl)

theorem find_append_single (pre : List Reply) (r : Reply) (id : Nat) :
    (pre ++ [r]).find? (fun a => a.id == id) =
      match pre.find? (fun a => a.id == id) with
      | some a => some a
      | none => if r.id == id then some r else none := by
  induction pre with
  | nil => simp
  | cons x xs ih =>
      by_cases h : x.id == id
      · simp [h]
      · simp [h, ih]

theorem find_none_of_not_mem {pre : List Reply} {id : Nat}
    (h : id ∉ pre.map Reply.id) : (pre.find? fun a => a.id == id) = none := by
  induction pre with
  | nil => simp
  | cons x xs ih =>
      have hx : x.id ≠ id := by
        intro heq
        exact h (by simp [heq])
      have ht : id ∉ xs.map Reply.id := by
        intro hm
        exact h (by simp [hm])
      by_cases hbe : x.id == id
      · have : x.id = id := by simpa using hbe
        exact (hx this).elim
      · simp [hbe, ih ht]

theorem find_some_mem {pre : List Reply} {id : Nat} {a : Reply}
    (h : (pre.find? fun x => x.id == id) = some a) : a ∈ pre := by
  induction pre with
  | nil => simp at h
  | cons x xs ih =>
      by_cases hx : x.id == id
      · simp [hx] at h
        cases h
        simp
      · simp [hx] at h
        simpa using (Or.inr (ih h) : a = x ∨ a ∈ xs)

theorem any_id_eq_iff_mem_map {pre : List Reply} {id : Nat} :
    pre.any (fun a => a.id == id) = true ↔ id ∈ pre.map Reply.id := by
  induction pre with
  | nil => simp
  | cons a as ih =>
      by_cases h : a.id == id
      · have h' : a.id = id := by simpa using h
        simp [h, h']
      · have hf : (a.id == id) = false := by cases hb : a.id == id <;> simp_all
        have h' : (id == a.id) = false := by rw [beq_comm_nat]; exact hf
        have hne' : a.id ≠ id := by intro heq; exact h (by simp [heq])
        have hne : id ≠ a.id := by intro heq; exact hne' heq.symm
        simp [hf, h', hne, ih]

theorem any_id_false_of_not_mem {pre : List Reply} {id : Nat}
    (h : id ∉ pre.map Reply.id) : pre.any (fun a => a.id == id) = false := by
  by_cases ht : pre.any (fun a => a.id == id) = true
  · exact (h (any_id_eq_iff_mem_map.mp ht)).elim
  · cases hb : pre.any (fun a => a.id == id) <;> simp_all

theorem any_id_eq_false_of_not_mem (c : Reply → Bool) {as : List Reply} {pid : Nat}
    (hpid : pid ∉ as.map Reply.id) : as.any (fun a => c a && a.id == pid) = false := by
  induction as with
  | nil => simp
  | cons a as ih =>
      have ha : a.id ≠ pid := by intro heq; exact hpid (by simp [heq])
      have ht : pid ∉ as.map Reply.id := by intro hm; exact hpid (by simp [hm])
      simp [ha, ih ht]

theorem pendList_append (pre : List Reply) (r : Reply) (id : Nat) :
    pendList (pre ++ [r]) id = pendList pre id ++
      (if r.parent == some id && pos r.score then [r.score] else []) := by
  unfold pendList
  rw [List.filter_append, List.map_append]
  cases hpar : r.parent == some id <;> cases hps : pos r.score <;> simp [hpar, hps]

theorem find_some_of_mem {pre : List Reply} {id : Nat}
    (h : id ∈ pre.map Reply.id) : ∃ a, (pre.find? fun x => x.id == id) = some a := by
  induction pre with
  | nil => simp at h
  | cons a as ih =>
      by_cases hbe : a.id == id
      · exact ⟨a, by simp [hbe]⟩
      · have hne : id ≠ a.id := by
          intro heq
          apply hbe
          simpa [heq]
        have ht : id ∈ as.map Reply.id := by
          have h' : id ∈ a.id :: as.map Reply.id := by simpa using h
          rcases List.mem_cons.mp h' with hia | hias
          · exact (hne hia).elim
          · exact hias
        rcases ih ht with ⟨x, hx⟩
        exact ⟨x, by simp [hbe, hx]⟩

theorem beq_false_symm {a b : Nat} (h : (a == b) = false) : (b == a) = false := by
  rw [beq_comm_nat]
  exact h

theorem years_insert_get_ne (s : State) (r : Reply) {id : Nat}
    (h : (r.id == id) = false) : (s.years.insert r.id r.year)[id]? = s.years[id]? := by
  simp [Std.HashMap.getElem?_insert, h]

theorem arrive_inv_years (pre : List Reply) (s : State) (r : Reply)
    (hrnot : r.id ∉ pre.map Reply.id)
    (hYears : ∀ id, s.years[id]? = (pre.find? fun a => a.id == id).map Reply.year) :
    ∀ id, (arrive s r).years[id]? = ((pre ++ [r]).find? fun a => a.id == id).map Reply.year := by
  intro id
  rw [arrive_years, find_append_single]
  by_cases hrid : r.id == id
  · have heq : r.id = id := by simpa using hrid
    subst id
    have hfnone : (pre.find? fun a => a.id == r.id) = none := find_none_of_not_mem hrnot
    simp [hfnone, Std.HashMap.getElem?_insert]
  · have hridf : (r.id == id) = false := by cases hb : r.id == id <;> simp_all
    rw [show (s.years.insert r.id r.year)[id]? = s.years[id]? by
      simp [Std.HashMap.getElem?_insert, hridf], hYears id]
    cases hf : pre.find? (fun a => a.id == id) with
    | none => simp [hf, hridf]
    | some a => simp [hf]

theorem flatMap_nil_eq_nil {α β : Type} (l : List α) :
    l.flatMap (fun _ => ([] : List β)) = [] := by
  induction l with
  | nil => rfl
  | cons a l ih => simp [List.flatMap_cons, ih]

theorem flatMap_congr {α β : Type} (l : List α) (f g : α → List β)
    (h : ∀ a ∈ l, f a = g a) : l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a l ih =>
      simp [List.flatMap_cons, h a (by simp),
        ih (by intro b hb; exact h b (by simp [hb]))]

theorem kids_append (pre : List Reply) (r : Reply) (a : Reply) :
    ((pre ++ [r]).filter fun b => b.parent == some a.id && pos b.score).map Reply.score =
      (pre.filter fun b => b.parent == some a.id && pos b.score).map Reply.score ++ kids r a := by
  unfold kids
  rw [List.filter_append, List.map_append]
  cases hpar : r.parent == some a.id <;> cases hps : pos r.score <;> simp [hpar, hps]

theorem ref_terms_append (pre : List Reply) (r : Reply) (a : Reply) (y : Int) :
    (if a.year == y && rng y then
       ((pre ++ [r]).filter fun b => b.parent == some a.id && pos b.score).map Reply.score
     else []) =
    (if a.year == y && rng y then
       (pre.filter fun b => b.parent == some a.id && pos b.score).map Reply.score
     else []) ++
    (if a.year == y && rng y then kids r a else []) := by
  by_cases hc : a.year == y && rng y
  · simpa [hc] using kids_append pre r a
  · have hcf : (a.year == y && rng y) = false := by cases hb : a.year == y && rng y <;> simp_all
    simp [hcf]

theorem range_eq_rng (y : Int) : (2010 ≤ y && y ≤ 2014) = rng y := by
  simp [rng]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c
