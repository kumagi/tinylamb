import TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9fecc35fd1

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `XorPredecessor.BoundedRaw` — A forced frame cap still limits worst-case expansion to
  raw cells and per-frame overhead.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_BoundedRaw
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9fecc35fd1.V1 (single_part_mem)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_053cc76e74.V1 (raw_len ubytes_mono uleb_len_eq_ubytes)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294.V1 (pageLimit_succ_chunk pageLimit_zero parts_flatten parts_prepend)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.XorPredecessor

-- Small-input sanity checks (the empty input has zero pages, so its charge is 0).
#eval budget XorPredecessor.write ([] : List Nat) 1
#eval budget XorPredecessor.write ([0, 4294967295] : List Nat) 2
#eval ([] : List Nat).length * 4 + pageLimit 0 1 * (1 + ubytes 1)




private theorem chosen_write_le (xs : List Nat) :
    chosen write xs ≤ 1 + ubytes xs.length + 4 * xs.length := by
  rw [← raw_len]
  exact Nat.min_le_right _ _






private theorem exists_bounded (n : Nat) :
    ∀ xs : List Nat, xs.length = n → ∀ cap : Nat, 0 < cap →
      ∃ ps ∈ parts xs, (∀ p ∈ ps, p.length ≤ cap) ∧
        charge write 0 ps ≤ xs.length * 4 + pageLimit xs.length cap * (1 + ubytes cap) := by
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hxlen cap hcap
      cases xs with
      | nil =>
          refine ⟨[], ?_, ?_, ?_⟩
          · simp [parts]
          · simp
          · simp [charge, pageLimit_zero cap hcap]
      | cons x xs' =>
          by_cases hle : (x :: xs').length ≤ cap
          · refine ⟨[x :: xs'], single_part_mem _ (by simp), ?_, ?_⟩
            · intro p hp
              simp only [List.mem_singleton] at hp
              subst p
              exact hle
            · simp only [charge, List.map_cons, List.sum_cons, List.map_nil, List.sum_nil, Nat.add_zero]
              have hc := chosen_write_le (x :: xs')
              have hub : ubytes (x :: xs').length ≤ ubytes cap := ubytes_mono hle
              have hpl : 1 ≤ pageLimit (x :: xs').length cap := by
                unfold pageLimit
                rw [Nat.le_div_iff_mul_le hcap]
                simp only [Nat.one_mul]
                have hpos : 0 < (x :: xs').length := by simp
                omega
              have hone : 1 + ubytes (x :: xs').length ≤
                  pageLimit (x :: xs').length cap * (1 + ubytes cap) := by
                have hmul : 1 * (1 + ubytes cap) ≤
                    pageLimit (x :: xs').length cap * (1 + ubytes cap) :=
                  Nat.mul_le_mul_right (1 + ubytes cap) hpl
                omega
              omega
          · have hgt : cap < (x :: xs').length := by omega
            let rest := (x :: xs').drop cap
            have hrestlen : rest.length < n := by
              dsimp [rest]
              rw [List.length_drop]
              rw [← hxlen]
              omega
            obtain ⟨ps', hps', hcaprest, hchargerest⟩ :=
              ih rest.length hrestlen rest rfl cap hcap
            refine ⟨(x :: xs').take cap :: ps', ?_, ?_, ?_⟩
            · exact parts_prepend (x :: xs') cap ps' (by omega) (by omega) hps'
            · intro p hp
              simp only [List.mem_cons] at hp
              rcases hp with rfl | hp
              · rw [List.length_take]
                exact Nat.min_le_left _ _
              · exact hcaprest p hp
            · unfold charge at hchargerest ⊢
              simp only [List.map_cons, List.sum_cons]
              have htake_len : ((x :: xs').take cap).length = cap := by
                rw [List.length_take]
                exact Nat.min_eq_left (by omega)
              have hctake : chosen write ((x :: xs').take cap) ≤ 1 + ubytes cap + 4 * cap := by
                have hc := chosen_write_le ((x :: xs').take cap)
                rw [htake_len] at hc
                exact hc
              have hrest_len : rest.length = (x :: xs').length - cap := by
                simp [rest, List.length_drop]
              have hpage : pageLimit (x :: xs').length cap = 1 + pageLimit rest.length cap := by
                rw [hrest_len]
                exact pageLimit_succ_chunk (x :: xs').length cap hcap hgt
              rw [hrest_len] at hpage
              rw [hrest_len] at hchargerest
              have hdecomp : (x :: xs').length = cap + ((x :: xs').length - cap) := by omega
              rw [hpage]
              simp only [Nat.add_mul, Nat.one_mul]
              omega

theorem sound_BoundedRaw : XorPredecessor.BoundedRaw.Goal := by
  intro xs cap s hcap hb
  unfold budget at hb
  obtain ⟨ps, hps, hcapps, hcharge⟩ := exists_bounded xs.length xs rfl cap hcap
  have hmem : charge write 0 ps ∈
      (((parts xs).filter (fun ps => ps.all (fun p => p.length ≤ cap))).map (charge write 0)) := by
    apply List.mem_map.mpr
    refine ⟨ps, ?_, rfl⟩
    apply List.mem_filter.mpr
    refine ⟨hps, ?_⟩
    simpa using hcapps
  exact Nat.le_trans ((List.min?_eq_some_iff.mp hb).2 (charge write 0 ps) hmem) hcharge

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_XorPredecessor_BoundedRaw
