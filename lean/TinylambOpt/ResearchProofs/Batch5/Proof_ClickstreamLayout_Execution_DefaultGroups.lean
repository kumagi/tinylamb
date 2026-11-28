import TinylambOpt.ResearchProofs.SharedPairs.Pair_7dd513ad41
import TinylambOpt.ResearchGoals.ClickstreamLayout.Execution

open TinylambOpt.ResearchProofs.SharedPairs.Pair_7dd513ad41.V1 (count_const count_partition filter_mem_perm length_filter_not_mem)

namespace TinylambOpt.ResearchProofs.Batch5.ClickstreamLayout.Execution.Goal_DefaultGroups

open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution


/-!
These models describe encoded clickstream columns and the predicates and aggregates that
can consume them.

Proved

- `DefaultGroups` — Compute the exact GROUP BY multiplicity of any projected tuple from
  exception row IDs, including the multiplicity of the all-default group.
-/
set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace Scratch.ClickstreamLayout.DefaultGroups

open TinylambOpt.ResearchGoals.ClickstreamLayout.Execution
open DefaultGroups

private theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  cases l with
  | nil => simp
  | cons a t =>
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro ha
        rw [List.mem_eraseDups, List.mem_filter] at ha
        simpa [beq_iff_eq] using ha.2
      · exact nodup_eraseDups (t.filter fun b => ! b == a)
termination_by l.length
decreasing_by
  have hle := List.length_filter_le (fun b : α => ! b == a) t
  have hd : (a :: t).length = t.length + 1 := rfl
  omega

private theorem mem_touched {lanes : List Lane} {i : Nat} (hi : i ∈ touched lanes) :
    ∃ l ∈ lanes, i ∈ l.2.map Prod.fst := by
  unfold touched at hi
  rw [List.mem_eraseDups] at hi
  simpa only [List.mem_flatMap] using hi

private theorem lookup_none (es : List (Nat × Val)) (i : Nat) (hi : i ∉ es.map Prod.fst) :
    es.lookup i = none := by
  rw [List.lookup_eq_none_iff]
  intro p hp
  have hpk : p.1 ∈ es.map Prod.fst := by
    rw [List.mem_map]
    exact ⟨p, hp, rfl⟩
  have hne : i ≠ p.1 := by
    intro heq
    apply hi
    simpa [heq] using hpk
  simp [beq_iff_eq, hne]

private theorem default_at (lanes : List Lane) (i : Nat) (hi : i ∉ touched lanes) :
    tupleAt lanes i = lanes.map Prod.fst := by
  unfold tupleAt
  apply List.map_congr_left
  intro l hl
  rcases l with ⟨d, es⟩
  have hnot : i ∉ es.map Prod.fst := by
    intro him
    apply hi
    unfold touched
    rw [List.mem_eraseDups]
    exact List.mem_flatMap.mpr ⟨(d, es), hl, him⟩
  change (es.lookup i).getD d = d
  rw [lookup_none es i hnot]
  simp





theorem sound : TinylambOpt.ResearchGoals.ClickstreamLayout.Execution.DefaultGroups.Goal := by
  intro lanes n key hsmall
  dsimp only
  let ids := touched lanes
  let f := tupleAt lanes
  let dflt := lanes.map Prod.fst
  have hnodup : ids.Nodup := by
    dsimp [ids, touched]
    exact nodup_eraseDups _
  have hlt : ∀ i ∈ ids, i < n := by
    intro i hi
    obtain ⟨l, hl, him⟩ := mem_touched hi
    obtain ⟨d, es⟩ := l
    obtain ⟨e, hes, heq⟩ := List.mem_map.mp him
    have hb := hsmall (d, es) hl e hes
    rw [heq] at hb
    exact hb
  have hperm := filter_mem_perm ids hnodup n hlt
  have hcount1 : (((List.range n).filter (fun i => i ∈ ids)).map f).count key =
      (ids.map f).count key := by
    exact (hperm.map f).count_eq key
  have hlencomp : ((List.range n).filter (fun i => i ∉ ids)).length = n - ids.length := by
    have hlen1 := hperm.length_eq
    have hlen2 := length_filter_not_mem (List.range n) ids
    simp at hlen2
    rw [hlen1] at hlen2
    have hpred : (List.filter (fun i => decide ¬ i ∈ ids) (List.range n)) =
        (List.filter (fun i => !decide (i ∈ ids)) (List.range n)) := by
      apply List.filter_congr
      intro i hi
      by_cases hii : i ∈ ids <;> simp [hii]
    rw [hpred]
    omega
  have hcount2 : (((List.range n).filter (fun i => i ∉ ids)).map f).count key =
      (if key == dflt then n - ids.length else 0) := by
    have hall : ∀ i ∈ (List.range n).filter (fun i => i ∉ ids), f i = dflt := by
      intro i hi
      have hinot_bool := (List.mem_filter.mp hi).2
      have hinot : i ∉ ids := of_decide_eq_true hinot_bool
      exact default_at lanes i hinot
    rw [count_const _ f dflt key hall, hlencomp]
  have hpart := count_partition (List.range n) f ids key
  rw [hpart, hcount1, hcount2]

end Scratch.ClickstreamLayout.DefaultGroups
end TinylambOpt.ResearchProofs.Batch5.ClickstreamLayout.Execution.Goal_DefaultGroups
