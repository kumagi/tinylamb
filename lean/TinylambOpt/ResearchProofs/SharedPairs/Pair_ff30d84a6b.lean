import TinylambOpt.ResearchGoals.JitKernels.CodeReachability

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_ff30d84a6b
open TinylambOpt.ResearchGoals.JitKernels.CodeReachability

namespace V1
theorem grow_mem (heap : List Obj) (live : List Key) (k : Key) :
    k ∈ grow heap live ↔ k ∈ live ∨ ∃ x ∈ live, k ∈ edges heap x := by
  show k ∈ (live ++ live.flatMap (edges heap)).eraseDups ↔ _
  rw [List.mem_eraseDups, List.mem_append, List.mem_flatMap]

theorem mark_succ (heap : List Obj) (roots : List Key) (n : Nat) :
    mark heap roots (n+1) = grow heap (mark heap roots n) := rfl

theorem mark_step (heap : List Obj) (roots : List Key) (n : Nat) (k : Key) :
    k ∈ mark heap roots n → k ∈ mark heap roots (n+1) :=
  fun hk => (grow_mem ..).mpr (Or.inl hk)

theorem mark_mono_fuel (heap : List Obj) (roots : List Key) (k : Key) :
    ∀ m, ∀ n ≤ m, k ∈ mark heap roots n → k ∈ mark heap roots m := by
  intro m
  induction m with
  | zero =>
      intro n hn h
      cases Nat.eq_zero_of_le_zero hn
      exact h
  | succ m ih =>
      intro n hn h
      cases Nat.lt_or_ge n (m+1) with
      | inl hlt => exact mark_step heap roots m k (ih n (Nat.le_of_lt_succ hlt) h)
      | inr hge =>
          have heq : n = m+1 := Nat.le_antisymm hn hge
          rw [heq] at h; exact h

theorem nodup_eraseDups : (l : List Key) → l.eraseDups.Nodup
  | [] => by rw [List.eraseDups_nil]; exact List.nodup_nil
  | a :: as => by
      rw [List.eraseDups_cons]
      refine List.nodup_cons.mpr ⟨?_, nodup_eraseDups (List.filter (fun b => !b == a) as)⟩
      rw [List.mem_eraseDups, List.mem_filter]
      exact fun ⟨_, h2⟩ => by simpa using h2
  termination_by l => l.length
  decreasing_by
    show (List.filter (fun b => !b == a) as).length < (a :: as).length
    have hle := List.length_filter_le (fun b => !b == a) as
    rw [List.length_cons]
    omega

theorem mark_nodup (heap : List Obj) (roots : List Key) :
    (n : Nat) → (mark heap roots n).Nodup
  | 0 => nodup_eraseDups roots
  | n+1 => by
      show (grow heap (mark heap roots n)).Nodup
      show ((mark heap roots n ++ (mark heap roots n).flatMap (edges heap)).eraseDups).Nodup
      exact nodup_eraseDups _

theorem filter_all_false {α : Type} (p : α → Bool) :
    (l : List α) → (∀ x ∈ l, p x = false) → l.filter p = []
  | [], _ => rfl
  | a :: as, h => by
      have hneg : ¬ p a := by
        intro he
        rw [h a List.mem_cons_self] at he
        cases he
      rw [List.filter_cons_of_neg hneg,
        filter_all_false p as (fun x hx => h x (List.Mem.tail a hx))]

theorem filter_eq_self {α : Type} (p : α → Bool) :
    (l : List α) → (∀ x ∈ l, p x = true) → l.filter p = l
  | [], _ => rfl
  | a :: as, h => by
      have hpos : p a = true := h a List.mem_cons_self
      rw [List.filter_cons_of_pos hpos,
        filter_eq_self p as (fun x hx => h x (List.Mem.tail a hx))]

inductive Rev (heap : List Obj) (roots : List Key) : Key → List Key → Prop where
  | root {r} (hr : r ∈ roots) : Rev heap roots r [r]
  | ext {x y xs} (hx : Rev heap roots x xs) (he : y ∈ edges heap x) :
      Rev heap roots y (y :: xs)

theorem mark_rev (heap : List Obj) (roots : List Key) :
    (n : Nat) → (k : Key) → k ∈ mark heap roots n →
      ∃ xs, Rev heap roots k xs ∧ xs.length ≤ n + 1
  | 0, k, hk => ⟨[k], Rev.root (List.mem_eraseDups.mp hk), by simp⟩
  | n+1, k, hk => by
      rw [mark_succ, grow_mem] at hk
      cases hk with
      | inl h =>
          obtain ⟨xs, hxs, hlen⟩ := mark_rev heap roots n k h
          exact ⟨xs, hxs, by omega⟩
      | inr h =>
          obtain ⟨x, hx, he⟩ := h
          obtain ⟨xs, hxs, hlen⟩ := mark_rev heap roots n x hx
          exact ⟨k :: xs, Rev.ext hxs he, by rw [List.length_cons]; omega⟩

theorem drop_mem {α : Type} (n : Nat) : (l : List α) →
    ∀ x, x ∈ l.drop n → x ∈ l
  | [], x, hx => by
      rw [List.drop_nil] at hx
      exact absurd hx List.not_mem_nil
  | a :: as, x, hx => by
      cases n with
      | zero => exact hx
      | succ n' => exact List.Mem.tail a (drop_mem n' as x hx)

theorem nodup_drop {α : Type} : (l : List α) → l.Nodup →
    ∀ (n : Nat), (l.drop n).Nodup
  | [], _, _ => by rw [List.drop_nil]; exact List.nodup_nil
  | a :: as, h, n => by
      obtain ⟨hnm, hnd⟩ := List.nodup_cons.mp h
      cases n with
      | zero => rw [List.drop_zero]; exact h
      | succ n =>
          rw [List.drop_cons (Nat.succ_pos n)]
          exact nodup_drop as hnd n

theorem mem_map_key_of_edge (heap : List Obj) (x y : Key)
    (h : y ∈ edges heap x) : x ∈ heap.map Obj.key := by
  cases h' : heap.find? (fun o => o.key == x) with
  | none =>
      have he : edges heap x = [] := by unfold edges; rw [h']; rfl
      rw [he] at h; exact absurd h List.not_mem_nil
  | some o =>
      obtain ⟨hp, as, bs, heq, _⟩ := List.find?_eq_some_iff_append.mp h'
      have ho : o ∈ heap := by
        rw [heq]; exact List.mem_append.mpr (Or.inr List.mem_cons_self)
      exact List.mem_map.mpr ⟨o, ho, LawfulBEq.eq_of_beq hp⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_ff30d84a6b
