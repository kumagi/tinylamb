import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `AlternatingSign.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingSign_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V2 (range_succ_map_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (choose2_succ filter_map_pair_range map_pair_filter partialSum_succ range_count_between range_sum_between tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.AlternatingSign

/-! 一般のリスト補題 -/






/-! 等差レーンの prefix sum -/




private theorem even_step (B S : Int) (p : Nat) (he : p % 2 = 0) :
    B + ((p : Int) / 2) * (2 * S) =
      (if p % 2 == 0 then (1 : Int) else -1) * (B + S * (p : Int)) := by
  have hd : p / 2 * 2 = p := by omega
  have hdI : ((p / 2 : Nat) : Int) * 2 = (p : Int) := by exact_mod_cast hd
  have hc : (p : Int) / 2 = ((p / 2 : Nat) : Int) := by
    rw [← hdI]
    omega
  rw [hc]
  simp [he]
  grind

private theorem odd_step (B S : Int) (p : Nat) (he : p % 2 = 1) :
    -(B + S) + ((p : Int) / 2) * (-2 * S) =
      (if p % 2 == 0 then (1 : Int) else -1) * (B + S * (p : Int)) := by
  have hd : p / 2 * 2 + 1 = p := by omega
  have hdI : ((p / 2 : Nat) : Int) * 2 + 1 = (p : Int) := by exact_mod_cast hd
  have hc : (p : Int) / 2 = ((p / 2 : Nat) : Int) := by
    have h2 : ((p / 2 : Nat) : Int) * 2 + 1 = (p : Int) := hdI
    omega
  rw [hc]
  simp [he]
  grind

/-! 交互符号ページのスライス状態 -/

theorem sound_AlternatingSign_SliceState : AlternatingSign.SliceState.Goal := by
  intro c lo hi hle
  dsimp only
  let n := c.n
  let B := c.base
  let S := c.step
  let f : Nat → Int := fun i => (if i % 2 == 0 then (1 : Int) else -1) * (B + S * (i : Int))
  let l0 : Lane := lane n 0 2 B (2 * S)
  let l1 : Lane := lane n 1 2 (-(B + S)) (-2 * S)
  let P : Nat → Int := fun m => ((List.range m).map f).sum
  let C0 : Nat → Nat := fun p => beforePos l0 p
  let C1 : Nat → Nat := fun p => beforePos l1 p
  let E : Nat → Int := fun p => partialSum l0 (C0 p)
  let O : Nat → Int := fun p => partialSum l1 (C1 p)

  have hrows : rows layout c = (List.range n).map (fun i => (i, f i)) := by
    simp [rows, layout, f, n, B, S]

  have hC0 : ∀ p, C0 p = min ((n + 1) / 2) ((p + 1) / 2) := by
    intro p
    dsimp [C0, l0, n, B, S]
    simp [beforePos, lane]

  have hC1 : ∀ p, C1 p = min (n / 2) (p / 2) := by
    intro p
    dsimp [C1, l1, n, B, S]
    simp [beforePos, lane]
    omega

  have hCsum : ∀ p, C0 p + C1 p = min n p := by
    intro p
    rw [hC0 p, hC1 p]
    omega

  have hEsum : ∀ p, E p + O p = P (min n p) := by
    intro p
    induction p with
    | zero =>
        have hb0 : C0 0 = 0 := by
          rw [hC0]
          omega
        have hb1 : C1 0 = 0 := by
          rw [hC1]
          omega
        simp [E, O, P, hb0, hb1, partialSum, tri,
          TinylambOpt.ResearchGoals.PairAggregates.choose2]
    | succ p ih =>
        by_cases hpn : p < n
        · rcases (show p % 2 = 0 ∨ p % 2 = 1 by omega) with he | ho
          · have hC0s : C0 (p + 1) = C0 p + 1 := by
              rw [hC0 (p + 1), hC0 p]
              omega
            have hC1s : C1 (p + 1) = C1 p := by
              rw [hC1 (p + 1), hC1 p]
              omega
            have hEs : E (p + 1) = E p + f p := by
              dsimp [E]
              rw [hC0s, partialSum_succ]
              have hk : C0 p = p / 2 := by
                rw [hC0 p]
                omega
              rw [hk]
              dsimp [l0, f, lane]
              rw [even_step B S p he]
            have hOs : O (p + 1) = O p := by
              dsimp [O]
              rw [hC1s]
            have hPs : P (p + 1) = P p + f p := by
              dsimp [P]
              exact range_succ_map_sum f p
            have hmn : min n p = p := Nat.min_eq_right (by omega)
            have hmn1 : min n (p + 1) = p + 1 := Nat.min_eq_right (by omega)
            calc
              E (p + 1) + O (p + 1) = (E p + f p) + O p := by rw [hEs, hOs]
              _ = (E p + O p) + f p := by omega
              _ = P (min n p) + f p := by rw [ih]
              _ = P p + f p := by rw [hmn]
              _ = P (p + 1) := by rw [hPs]
              _ = P (min n (p + 1)) := by rw [hmn1]
          · have hC0s : C0 (p + 1) = C0 p := by
              rw [hC0 (p + 1), hC0 p]
              omega
            have hC1s : C1 (p + 1) = C1 p + 1 := by
              rw [hC1 (p + 1), hC1 p]
              omega
            have hEs : E (p + 1) = E p := by
              dsimp [E]
              rw [hC0s]
            have hOs : O (p + 1) = O p + f p := by
              dsimp [O]
              rw [hC1s, partialSum_succ]
              have hk : C1 p = p / 2 := by
                rw [hC1 p]
                omega
              rw [hk]
              dsimp [l1, f, lane]
              rw [odd_step B S p ho]
            have hPs : P (p + 1) = P p + f p := by
              dsimp [P]
              exact range_succ_map_sum f p
            have hmn : min n p = p := Nat.min_eq_right (by omega)
            have hmn1 : min n (p + 1) = p + 1 := Nat.min_eq_right (by omega)
            calc
              E (p + 1) + O (p + 1) = E p + (O p + f p) := by rw [hEs, hOs]
              _ = (E p + O p) + f p := by omega
              _ = P (min n p) + f p := by rw [ih]
              _ = P p + f p := by rw [hmn]
              _ = P (p + 1) := by rw [hPs]
              _ = P (min n (p + 1)) := by rw [hmn1]
        · have hC0s : C0 (p + 1) = C0 p := by
            rw [hC0 (p + 1), hC0 p]
            omega
          have hC1s : C1 (p + 1) = C1 p := by
            rw [hC1 (p + 1), hC1 p]
            omega
          have hEs : E (p + 1) = E p := by
            dsimp [E]
            rw [hC0s]
          have hOs : O (p + 1) = O p := by
            dsimp [O]
            rw [hC1s]
          have hmn : min n (p + 1) = min n p := by omega
          calc
            E (p + 1) + O (p + 1) = E p + O p := by rw [hEs, hOs]
            _ = P (min n p) := ih
            _ = P (min n (p + 1)) := by rw [hmn]

  have hsel : ((List.range n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi) =
      ((List.range n).filter (fun i => lo ≤ i && i < hi)).map (fun i => (i, f i)) :=
    filter_map_pair_range n lo hi f

  have hlen : (((List.range n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi)).length =
      min n hi - min n lo := by
    rw [hsel]
    simp only [List.length_map]
    exact range_count_between n lo hi hle

  have hsum :
      ((((List.range n).map (fun i => (i, f i))).filter (fun r => lo ≤ r.1 && r.1 < hi)).map Prod.snd).sum =
        P (min n hi) - P (min n lo) := by
    rw [hsel]
    simp only [List.map_map]
    exact range_sum_between n lo hi f hle

  have hcountR :
      (beforePos l0 hi - beforePos l0 lo) + (beforePos l1 hi - beforePos l1 lo) =
        min n hi - min n lo := by
    change (C0 hi - C0 lo) + (C1 hi - C1 lo) = min n hi - min n lo
    rw [← hCsum hi, ← hCsum lo]
    have h0 : C0 lo ≤ C0 hi := by
      rw [hC0 lo, hC0 hi]
      omega
    have h1 : C1 lo ≤ C1 hi := by
      rw [hC1 lo, hC1 hi]
      omega
    omega

  have hsumR :
      (partialSum l0 (beforePos l0 hi) - partialSum l0 (beforePos l0 lo)) +
        (partialSum l1 (beforePos l1 hi) - partialSum l1 (beforePos l1 lo)) =
        P (min n hi) - P (min n lo) := by
    change (E hi - E lo) + (O hi - O lo) = P (min n hi) - P (min n lo)
    rw [← hEsum hi, ← hEsum lo]
    omega

  have hlanes : layout.lanes c = [l0, l1] := by
    simp [layout, l0, l1, n, B, S]

  rw [hrows, hlanes]
  apply Prod.ext
  · simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
    rw [hlen]
    omega
  · simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
    rw [hsum]
    omega

end TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingSign_SliceState
