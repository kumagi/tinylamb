import TinylambOpt.Storage.Compression.Text

/-!
# Optimal dynamic-programming phrase-table (FSST-style) string compression

This module models a 1-byte symbol table with escape byte `255` for literal
bytes, dynamic-programming shortest parsing (`parse`, `encode`), greedy
longest-match parsing (`greedy`), and table/block byte accounting (`tableBytes`,
`rowFrame`, `charge`) (C++ backing: `table/tlcs_compression.cpp`,
`table/tlcs_compression.hpp`, `table/tlcs_file.hpp`).

Proved soundness & optimality invariants (13 theorems):
- Parsing correctness & optimality: `sound_OptimalInverse`, `sound_OptimalParse`,
  `sound_LiteralCeiling`, `sound_TokenFloor`, `sound_JoinFragments`,
  `sound_ReverseParsing`, `sound_RowBoundary`.
- Dictionary evolution & cost model: `sound_TableExtension`, `sound_UnusedSuffix`,
  `sound_AliasPrune`, `sound_ReorderTable`, `sound_ExternalTable`,
  `sound_AmortizeSymbol`.

Refuted strawmen (2 theorems):
- `refutation_LongestIsOptimal` — greedy longest-match can be strictly longer than DP.
- `refutation_TrainOnPrefix` — a dictionary optimal on a prefix sample need not stay
  optimal after appending a different suffix distribution.
-/

namespace TinylambOpt.Storage.Compression.PhraseTables

open TinylambOpt.Storage.Compression.Wire
open TinylambOpt.Storage.Compression.Text (Words)
open TinylambOpt.Storage.Compression.Helpers (perm_map_sum sum_map_le_sum_map)

/-! ## Codec definitions -/

/-- Expand a 1-byte phrase-table stream where `255` quotes the next literal byte. -/
def expand (d : Words) : Bytes → Option Bytes
  | [] => some []
  | 255 :: x :: rest => (expand d rest).map (x :: ·)
  | c :: rest => do
    if c == 255 then none else
      let w ← d[c]?
      let tail ← expand d rest
      return w ++ tail

def choices (d : Words) (s : Bytes) :=
  (d.take 255).zipIdx.filter (fun (w, _) => !w.isEmpty && w.isPrefixOf s)

def literals (s : Bytes) := s.flatMap (fun x => [255, x])
def shortest (cands : List Bytes) := (cands.mergeSort (fun a b => a.length ≤ b.length)).head?.getD []

def parse (d : Words) : Nat → Bytes → Bytes
  | 0, s => literals s
  | _ + 1, [] => []
  | fuel + 1, x :: xs =>
    let s := x :: xs
    let raw := [255, x] ++ parse d fuel xs
    shortest (raw :: (choices d s).map (fun (w, i) => i :: parse d fuel (s.drop w.length)))

def encode (d : Words) (s : Bytes) := parse d s.length s

def greedy (d : Words) : Nat → Bytes → Bytes
  | 0, s => literals s
  | _ + 1, [] => []
  | fuel + 1, x :: xs =>
    let s := x :: xs
    match ((choices d s).mergeSort (fun a b => a.1.length ≥ b.1.length)).head? with
    | some (w, i) => i :: greedy d fuel (s.drop w.length)
    | none => [255, x] ++ greedy d fuel xs

def tableBytes (d : Words) := ubytes d.length + (Text.lengths d).length
def rowFrame (d : Words) (s : Bytes) := let stream := encode d s; uleb stream.length ++ stream
def charge (d ws : Words) := tableBytes d + (ws.map (fun s => (rowFrame d s).length)).sum

/-! ## Goal specifications -/

/-- Optimal DP encoding always expands back to the original byte string. -/
def OptimalInverse.Goal : Prop := ∀ d s, (∀ b ∈ s, b < 256) → expand d (encode d s) = some s

/-- Among all valid symbol/escape streams expanding to `s`, DP `encode` achieves minimum length. -/
def OptimalParse.Goal : Prop := ∀ d s stream, d.length ≤ 255 → (∀ b ∈ stream, b < 256) →
  expand d stream = some s → (encode d s).length ≤ stream.length

/-- Appending new dictionary entries (up to 255 total) never lengthens optimal per-row streams. -/
def TableExtension.Goal : Prop := ∀ d new s, d.length + new.length ≤ 255 →
  (encode (d ++ new) s).length ≤ (encode d s).length

/-- Removing a dictionary entry that never occurs in `ws` never increases total charge. -/
def UnusedSuffix.Goal : Prop := ∀ d w ws, d.length < 255 →
  (∀ s ∈ ws, ∀ i < s.length, !(w.isPrefixOf (s.drop i)) = true) →
  charge d ws ≤ charge (d ++ [w]) ws

/-- Deduplicating dictionary aliases never increases total charge. -/
def AliasPrune.Goal : Prop := ∀ d ws, d.length ≤ 255 → charge d.eraseDups ws ≤ charge d ws

/-- Permuting a phrase table of at most 255 entries leaves total charge unchanged. -/
def ReorderTable.Goal : Prop := ∀ d e ws, d.Perm e → d.length ≤ 255 → charge d ws = charge e ws

/-- Sharing one external phrase table across `k` blocks saves `(k - 1) * tableBytes d`. -/
def ExternalTable.Goal : Prop := ∀ d (blocks : List Words), blocks ≠ [] →
  (blocks.map (charge d)).sum = charge d blocks.flatten + (blocks.length - 1) * tableBytes d

/-- ULEB length framing preserves row boundaries for partial decoding. -/
def RowBoundary.Goal : Prop := ∀ d w tail,
  readU (rowFrame d w ++ tail) = some ((encode d w).length, encode d w ++ tail)

/-- Escaped-literal fallback bounds encoded stream length by at most `2 * s.length`. -/
def LiteralCeiling.Goal : Prop := ∀ d s, (encode d s).length ≤ 2 * s.length

/-- Encoded stream length is bounded below by `s.length` divided by max phrase length. -/
def TokenFloor.Goal : Prop := ∀ d s,
  s.length ≤ (encode d s).length * max 1 (peak ((d.take 255).map List.length))

/-- Optimal encoding of a concatenation is never longer than concatenating optimal encodings. -/
def JoinFragments.Goal : Prop := ∀ d a b, (encode d (a ++ b)).length ≤ (encode d a).length + (encode d b).length

/-- Reversing both dictionary phrases and input preserves minimum encoded stream length. -/
def ReverseParsing.Goal : Prop := ∀ d s, (encode (d.map List.reverse) s.reverse).length = (encode d s).length

/-- Strawman hypothesis: greedy longest-match always achieves the optimal DP length. -/
def LongestIsOptimal.Goal : Prop := ∀ d s, (greedy d s.length s).length = (encode d s).length

/-- Exact amortization condition for adding a new phrase `w` to the table. -/
def AmortizeSymbol.Goal : Prop := ∀ d w ws, d.length < 255 →
  (charge (d ++ [w]) ws < charge d ws ↔
    tableBytes (d ++ [w]) - tableBytes d <
      (ws.map (fun s => (rowFrame d s).length - (rowFrame (d ++ [w]) s).length)).sum)

/-- Strawman hypothesis: a dictionary winning on a prefix sample still wins after appending `tail`. -/
def TrainOnPrefix.Goal : Prop := ∀ a b train tail, charge a train ≤ charge b train →
  charge a (train ++ tail) ≤ charge b (train ++ tail)

/-! ## Private helpers -/

private abbrev B := Bytes
private abbrev W := Words

private theorem shortest_mem_of_ne_nil {cands : List B} (h : cands ≠ []) :
    shortest cands ∈ cands := by
  unfold shortest
  let le := fun a b : B => decide (a.length ≤ b.length)
  have hp := List.mergeSort_perm cands le
  cases hms : cands.mergeSort le with
  | nil =>
      have hlen := hp.length_eq
      have hpos : 0 < cands.length := by
        cases cands with
        | nil => exact (h rfl).elim
        | cons y ys => simp
      simp [hms] at hlen
      omega
  | cons x xs =>
      have hxsort : x ∈ cands.mergeSort le := by rw [hms]; simp
      have hx : x ∈ cands := by simpa using hxsort
      simp [hx]

private theorem shortest_le_of_mem {cands : List B} {c : B} (hc : c ∈ cands) :
    (shortest cands).length ≤ c.length := by
  unfold shortest
  let le := fun a b : B => decide (a.length ≤ b.length)
  have htrans : ∀ a b d : B, le a b → le b d → le a d := by
    intro a b d hab hbd
    simp [le] at hab hbd ⊢
    omega
  have htotal : ∀ a b : B, le a b || le b a := by
    intro a b
    simp [le]
    omega
  have hsorted := List.pairwise_mergeSort htrans htotal cands
  have hc' : c ∈ cands.mergeSort le := List.mem_mergeSort.mpr hc
  cases hms : cands.mergeSort le with
  | nil =>
      have : c ∈ ([] : List B) := by simp [hms] at hc'
      simp at this
  | cons x xs =>
      have hs : (x :: xs).Pairwise (fun a b => le a b = true) := by
        simpa [hms] using hsorted
      have hxle : ∀ b ∈ xs, le x b = true := (List.pairwise_cons.mp hs).1
      have hxc : x.length ≤ c.length := by
        rcases List.mem_cons.mp (by simpa [hms] using hc' : c ∈ x :: xs) with rfl | hcx
        · exact Nat.le_refl _
        · have hle := hxle c hcx
          simpa [le] using hle
      simpa [hms] using hxc

/-! ## Well-formed token streams -/

private inductive Good : B → Prop where
  | nil : Good []
  | lit {x : Nat} {rest : B} : Good rest → Good (255 :: x :: rest)
  | code {i : Nat} {rest : B} : i < 255 → Good rest → Good (i :: rest)

private theorem good_append : ∀ {a : B}, Good a → ∀ b : B, Good b → Good (a ++ b)
  | [], _, b, hb => by simpa using hb
  | 255 :: x :: rest, Good.lit h, b, hb => by
      change Good (255 :: x :: (rest ++ b))
      exact Good.lit (good_append h b hb)
  | i :: rest, Good.code hi h, b, hb => by
      change Good (i :: (rest ++ b))
      exact Good.code hi (good_append h b hb)

private theorem expand_cons_255 (d : W) (x : Nat) (t : B) :
    expand d (255 :: x :: t) = (expand d t).map (fun tail => x :: tail) := rfl

private theorem expand_cons_ne255 (d : W) (c : Nat) (t : B) (hc : (c == 255) = false) :
    expand d (c :: t) = (d[c]?).bind (fun w => (expand d t).map (fun tail => w ++ tail)) := by
  have hne : c ≠ 255 := by
    intro h
    subst c
    simp at hc
  cases t with
  | nil => simp [expand, hne]
  | cons x xs =>
      simp [expand, hne]
      cases hw : d[c]? <;> cases ht : expand d (x :: xs) <;> simp

private theorem expand_append_good : ∀ (d : W) {a : B}, Good a → ∀ b : B,
    expand d (a ++ b) = (expand d a).bind (fun sa => (expand d b).map (fun sb => sa ++ sb))
  | d, [], _, b => by simp [expand]
  | d, 255 :: x :: rest, Good.lit h, b => by
      have hrec := expand_append_good d h b
      rw [show (255 :: x :: rest) ++ b = 255 :: x :: (rest ++ b) by rfl]
      rw [expand_cons_255, expand_cons_255]
      rw [hrec]
      cases hx : expand d rest with
      | none => simp
      | some sr =>
          cases hb : expand d b with
          | none => simp
          | some sb => simp
  | d, i :: rest, Good.code hi h, b => by
      have hrec := expand_append_good d h b
      rw [show (i :: rest) ++ b = i :: (rest ++ b) by rfl]
      have hi255 : (i == 255) = false := by
        have : i ≠ 255 := by omega
        exact beq_eq_false_iff_ne.mpr this
      rw [expand_cons_ne255 d i (rest ++ b) hi255, expand_cons_ne255 d i rest hi255]
      cases hw : d[i]? with
      | none => simp
      | some w =>
          rw [hrec]
          cases hx : expand d rest with
          | none => simp
          | some sr =>
              cases hb : expand d b with
              | none => simp
              | some sb => simp [List.append_assoc]

/-! ## Prefix and lookup helpers -/

private theorem prefix_append_drop {w s : B} (h : w.isPrefixOf s) :
    w ++ s.drop w.length = s :=
  List.prefix_iff_eq_append.mp (List.isPrefixOf_iff_prefix.mp h)

private theorem prefix_length_eq {w s : B} (h : w.isPrefixOf s) :
    w.length + (s.drop w.length).length = s.length := by
  simpa [List.length_append] using congrArg List.length (prefix_append_drop h)

private theorem length_pos_of_ne_nil {α : Type} {l : List α} (h : l ≠ []) : 0 < l.length := by
  cases l with
  | nil => exact (h rfl).elim
  | cons x xs => simp

private theorem getElem_append_left (d new : W) (i : Nat) (hi : i < d.length) :
    (d ++ new)[i]? = d[i]? := by
  simp [List.getElem?_append, hi]

private theorem getElem_take_255 (d : W) (i : Nat) (hi : i < 255) :
    (d.take 255)[i]? = d[i]? := by
  simp [hi]

private theorem mem_choices_of (d : W) (s w : B) (i : Nat)
    (hi : i < 255) (hw : d[i]? = some w) (hne : w ≠ []) (hpfx : w.isPrefixOf s) :
    (w, i) ∈ choices d s := by
  unfold choices
  apply List.mem_filter.mpr
  constructor
  · apply List.mk_mem_zipIdx_iff_getElem?.mpr
    simpa [getElem_take_255 d i hi] using hw
  · simp [hne, hpfx]

/-! ## Candidates and DP round-trip -/

private theorem choices_data {d : W} {s w : B} {i : Nat} (h : (w, i) ∈ choices d s) :
    w ≠ [] ∧ w.isPrefixOf s = true ∧ i < 255 ∧ d[i]? = some w := by
  unfold choices at h
  rcases List.mem_filter.mp h with ⟨hz, hcond⟩
  have hcond' : (!w.isEmpty = true) ∧ (w.isPrefixOf s = true) := by
    simpa [Bool.and_eq_true] using hcond
  have hwne : w ≠ [] := by
    cases w with
    | nil => simp at hcond'
    | cons x xs => simp
  have hget : (d.take 255)[i]? = some w := List.mk_mem_zipIdx_iff_getElem?.mp hz
  have hiTake : i < (d.take 255).length := (List.getElem?_eq_some_iff.mp hget).1
  have hi : i < 255 := by
    have hle : (d.take 255).length ≤ 255 := List.length_take_le _ _
    omega
  exact ⟨hwne, hcond'.2, hi, by simpa [getElem_take_255 d i hi] using hget⟩

private theorem good_literals : ∀ s : B, Good (literals s)
  | [] => by simp [literals]; exact Good.nil
  | x :: xs => by
      rw [show literals (x :: xs) = 255 :: x :: literals xs by rfl]
      exact Good.lit (good_literals xs)

private theorem parse_length_le_raw (d : W) (fuel : Nat) (x : Nat) (xs : B) :
    (parse d (fuel + 1) (x :: xs)).length ≤ 2 + (parse d fuel xs).length := by
  dsimp [parse]
  let cands := ([255, x] ++ parse d fuel xs) ::
    ((choices d (x :: xs)).map (fun (w, i) => i :: parse d fuel ((x :: xs).drop w.length)))
  have hraw : ([255, x] ++ parse d fuel xs) ∈ cands := by simp [cands]
  have hle := shortest_le_of_mem (cands := cands) hraw
  have hle' : (shortest cands).length ≤ 2 + (parse d fuel xs).length := by
    simp only [List.length_append, List.length_cons, List.length_nil] at hle
    omega
  simpa [cands] using hle'

private theorem parse_length_le_choice (d : W) (fuel : Nat) (s : B) (w : B) (i : Nat)
    (h : (w, i) ∈ choices d s) :
    (parse d (fuel + 1) s).length ≤ 1 + (parse d fuel (s.drop w.length)).length := by
  cases s with
  | nil => simp [choices] at h
  | cons y ys =>
      dsimp [parse]
      let s : B := y :: ys
      let cands := ([255, y] ++ parse d fuel ys) ::
        ((choices d s).map (fun (w, i) => i :: parse d fuel (s.drop w.length)))
      have hcand : (i :: parse d fuel (s.drop w.length)) ∈ cands := by
        apply List.mem_cons_of_mem
        exact List.mem_map.mpr ⟨(w, i), by simpa [s] using h, rfl⟩
      have hle := shortest_le_of_mem (cands := cands) hcand
      have hle' : (shortest cands).length ≤ (parse d fuel (s.drop w.length)).length + 1 := by
        simpa only [List.length_cons] using hle
      simpa [cands, s, Nat.add_comm] using hle'

private theorem parse_expand (d : W) : ∀ (fuel : Nat) (s : B),
    s.length ≤ fuel → expand d (parse d fuel s) = some s
  | 0, s, hf => by
      have hlen0 : s.length = 0 := Nat.eq_zero_of_le_zero hf
      have hs : s = [] := by
        cases s with
        | nil => rfl
        | cons x xs => simp at hlen0
      subst s
      rfl
  | fuel + 1, [], _ => rfl
  | fuel + 1, x :: xs, hf => by
      dsimp [parse]
      let s : B := x :: xs
      let cands := ([255, x] ++ parse d fuel xs) ::
        ((choices d s).map (fun (w, i) => i :: parse d fuel (s.drop w.length)))
      have hcNon : cands ≠ [] := by simp [cands]
      have hmem := shortest_mem_of_ne_nil (cands := cands) hcNon
      have hall : ∀ c ∈ cands, expand d c = some (x :: xs) := by
        intro c hc
        simp only [cands, List.mem_cons, List.mem_map] at hc
        rcases hc with hraw | ⟨⟨w, i⟩, hwi, rfl⟩
        · subst c
          rw [show [255, x] ++ parse d fuel xs = 255 :: x :: parse d fuel xs by rfl]
          rw [expand_cons_255]
          have hi := parse_expand d fuel xs (by simp at hf ⊢; omega)
          simp [hi]
        · rcases choices_data hwi with ⟨hwne, hp, hi, hdi⟩
          have hdrop : (s.drop w.length).length ≤ fuel := by
            have hlen := prefix_length_eq hp
            have hlen' : w.length + ((x :: xs).drop w.length).length = (x :: xs).length := by
              simpa [s] using hlen
            have hwpos : 0 < w.length := length_pos_of_ne_nil hwne
            have hxlen : xs.length ≤ fuel := by
              simp only [List.length_cons] at hf
              omega
            have hsdrop : s.drop w.length = (x :: xs).drop w.length := by simp [s]
            rw [hsdrop]
            omega
          have hit := parse_expand d fuel (s.drop w.length) hdrop
          have hi255 : (i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
          rw [expand_cons_ne255 d i _ hi255]
          rw [hdi, hit]
          congr 1
          simpa [s] using prefix_append_drop hp
      have hres := hall (shortest cands) hmem
      simpa [cands, s] using hres

private theorem expand_encode (d : W) (s : B) : expand d (encode d s) = some s := by
  unfold encode
  exact parse_expand d s.length s (Nat.le_refl _)

private theorem good_parse (d : W) : ∀ (fuel : Nat) (s : B), Good (parse d fuel s)
  | 0, s => by
      simp [parse]
      exact good_literals s
  | fuel + 1, [] => by
      simp [parse]
      exact Good.nil
  | fuel + 1, x :: xs => by
      dsimp [parse]
      let s : B := x :: xs
      let cands := ([255, x] ++ parse d fuel xs) ::
        ((choices d s).map (fun (w, i) => i :: parse d fuel (s.drop w.length)))
      have hcNon : cands ≠ [] := by simp [cands]
      have hmem := shortest_mem_of_ne_nil (cands := cands) hcNon
      have hall : ∀ c ∈ cands, Good c := by
        intro c hc
        simp only [cands, List.mem_cons, List.mem_map] at hc
        rcases hc with hraw | ⟨⟨w, i⟩, hwi, rfl⟩
        · subst c
          rw [show [255, x] ++ parse d fuel xs = 255 :: x :: parse d fuel xs by rfl]
          exact Good.lit (good_parse d fuel xs)
        · rcases choices_data hwi with ⟨_, _, hi, _⟩
          exact Good.code hi (good_parse d fuel (s.drop w.length))
      have hres := hall (shortest cands) hmem
      simpa [cands, s] using hres

private theorem parse_minimal_good (d : W) (stream : B) (hgood : Good stream) :
    ∀ (fuel : Nat) (s : B), s.length ≤ fuel → expand d stream = some s →
      (parse d fuel s).length ≤ stream.length := by
  cases hgood with
  | nil =>
      intro fuel s hf he
      simp [expand] at he
      subst s
      cases fuel with
      | zero => exact Nat.le_refl _
      | succ f => exact Nat.le_refl _
  | lit hrest =>
      rename_i x rest
      intro fuel s hf he
      rw [expand_cons_255] at he
      cases hx : expand d rest with
      | none => simp [hx] at he
      | some xs =>
          simp [hx] at he
          subst s
          cases fuel with
          | zero =>
              have hpos : 0 < (x :: xs).length := by simp
              omega
          | succ f =>
              have hxf : xs.length ≤ f := by
                simp only [List.length_cons] at hf
                omega
              have hih := parse_minimal_good d rest hrest f xs hxf hx
              have hle := parse_length_le_raw d f x xs
              simp only [List.length_cons]
              omega
  | code hi hrest =>
      rename_i i rest
      intro fuel s hf he
      have hi255 : (i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
      rw [expand_cons_ne255 d i rest hi255] at he
      cases hw : d[i]? with
      | none => simp [hw] at he
      | some w =>
          cases hx : expand d rest with
          | none => simp [hw, hx] at he
          | some xs =>
              simp [hw, hx] at he
              by_cases hwe : w = []
              · subst w
                simp at he
                subst s
                have hih := parse_minimal_good d rest hrest fuel xs hf hx
                simp only [List.length_cons]
                omega
              · have hpfx : w.isPrefixOf s := by
                  rw [← he]
                  simp
                have hdrop : s.drop w.length = xs := by
                  rw [← he]
                  simp
                have hlen2 : w.length + xs.length = s.length := by
                  simpa [List.length_append] using congrArg List.length he
                cases fuel with
                | zero =>
                    have hpos : 0 < s.length := by
                      have hwpos : 0 < w.length := length_pos_of_ne_nil hwe
                      omega
                    omega
                | succ f =>
                    have hihf : xs.length ≤ f := by
                      have hwpos : 0 < w.length := length_pos_of_ne_nil hwe
                      omega
                    have hih := parse_minimal_good d rest hrest f xs hihf hx
                    have hcand : (w, i) ∈ choices d s :=
                      mem_choices_of d s w i hi hw hwe hpfx
                    have hle := parse_length_le_choice d f s w i hcand
                    have hih' : (parse d f (s.drop w.length)).length ≤ rest.length := by
                      rw [hdrop]
                      exact hih
                    simp only [List.length_cons]
                    omega
termination_by stream.length

/-! ## Stream transformations -/

private theorem good_of_expand (d : W) (hd : d.length ≤ 255) (stream : B) :
    ∀ s : B, expand d stream = some s → Good stream := by
  induction hlen : stream.length using Nat.strongRecOn generalizing stream with
  | ind n ih =>
      intro s h
      cases stream with
      | nil => exact Good.nil
      | cons c rest =>
          by_cases hc : c == 255
          · have hceq : c = 255 := beq_iff_eq.mp hc
            subst c
            cases rest with
            | nil => simp [expand] at h
            | cons x xs =>
                rw [expand_cons_255] at h
                cases hx : expand d xs with
                | none => simp [hx] at h
                | some ys =>
                    simp [hx] at h
                    subst s
                    have hlt : xs.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
                    exact Good.lit (ih xs.length hlt xs rfl ys hx)
          · have hcf : (c == 255) = false := Bool.eq_false_of_ne_true hc
            rw [expand_cons_ne255 d c rest hcf] at h
            cases hw : d[c]? with
            | none => simp [hw] at h
            | some w =>
                cases hx : expand d rest with
                | none => simp [hw, hx] at h
                | some ys =>
                    simp [hw, hx] at h
                    have hclen : c < d.length := (List.getElem?_eq_some_iff.mp hw).1
                    have hc255 : c < 255 := by omega
                    subst s
                    have hlt : rest.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
                    exact Good.code hc255 (ih rest.length hlt rest rfl ys hx)

private theorem expand_append_dict (d new : W) (stream : B) (hgood : Good stream) :
    ∀ s : B, expand d stream = some s → expand (d ++ new) stream = some s := by
  revert hgood
  induction hlen : stream.length using Nat.strongRecOn generalizing stream with
  | ind n ih =>
      intro hgood s he
      cases hgood with
      | nil =>
          simpa [expand] using he
      | lit hrest =>
          rename_i x rest
          rw [expand_cons_255] at he ⊢
          cases hx : expand d rest with
          | none => simp [hx] at he
          | some xs =>
              simp [hx] at he
              subst s
              have hlt : rest.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
              have htail := ih rest.length hlt rest rfl hrest xs hx
              simp [htail]
      | code hi hrest =>
          rename_i i rest
          have hi255 : (i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
          rw [expand_cons_ne255 d i rest hi255] at he
          rw [expand_cons_ne255 (d ++ new) i rest hi255]
          cases hw : d[i]? with
          | none => simp [hw] at he
          | some w =>
              have hilen : i < d.length := (List.getElem?_eq_some_iff.mp hw).1
              have hget : (d ++ new)[i]? = some w := by simpa [getElem_append_left d new i hilen] using hw
              rw [hget]
              cases hx : expand d rest with
              | none => simp [hw, hx] at he
              | some xs =>
                  simp [hw, hx] at he
                  subst s
                  have hlt : rest.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
                  have htail := ih rest.length hlt rest rfl hrest xs hx
                  simp [htail]

private theorem getElem_idxOf_eq_some (l : W) (w : B) (hw : w ∈ l) :
    l[l.idxOf w]? = some w := by
  have hlt := List.idxOf_lt_length_of_mem hw
  exact (List.getElem?_eq_some_iff).mpr ⟨hlt, List.getElem_idxOf hlt⟩

private theorem remap_stream (d e : W) (f : Nat → Nat)
    (hf : ∀ i, i < d.length → e[f i]? = d[i]? ∧ f i < 255)
    (stream : B) (hgood : Good stream) :
    ∀ s : B, expand d stream = some s →
      ∃ stream' : B, Good stream' ∧ stream'.length = stream.length ∧
        expand e stream' = some s := by
  revert hgood
  induction hlen : stream.length using Nat.strongRecOn generalizing stream with
  | ind n ih =>
      intro hgood s he
      cases hgood with
      | nil =>
          exact ⟨[], Good.nil, by simp [hlen], by simpa [expand] using he⟩
      | lit hrest =>
          rename_i x rest
          rw [expand_cons_255] at he
          cases hx : expand d rest with
          | none => simp [hx] at he
          | some xs =>
              simp [hx] at he
              subst s
              have hlt : rest.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
              rcases ih rest.length hlt rest rfl hrest xs hx with ⟨t, ht, hlenT, heT⟩
              refine ⟨255 :: x :: t, Good.lit ht, by simpa [hlenT] using hlen, ?_⟩
              rw [expand_cons_255]
              simp [heT]
      | code hi hrest =>
          rename_i i rest
          have hi255 : (i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
          rw [expand_cons_ne255 d i rest hi255] at he
          cases hw : d[i]? with
          | none => simp [hw] at he
          | some w =>
              cases hx : expand d rest with
              | none => simp [hw, hx] at he
              | some xs =>
                  simp [hw, hx] at he
                  have hilen : i < d.length := (List.getElem?_eq_some_iff.mp hw).1
                  have hfi := hf i hilen
                  have hfiw : e[f i]? = some w := by simpa [hw] using hfi.1
                  have hlt : rest.length < n := by rw [← hlen]; simp only [List.length_cons]; omega
                  rcases ih rest.length hlt rest rfl hrest xs hx with ⟨t, ht, hlenT, heT⟩
                  refine ⟨f i :: t, Good.code hfi.2 ht, by simpa [hlenT] using hlen, ?_⟩
                  have hf255 : (f i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
                  rw [expand_cons_ne255 e (f i) t hf255]
                  rw [hfiw, heT]
                  simpa using he

/-! ## Dictionary cost helpers -/

private def wlengths (d : W) : B := Text.lengths d

private theorem wlengths_append (d new : W) : wlengths (d ++ new) = wlengths d ++ wlengths new := by
  unfold wlengths Text.lengths
  simp [List.flatMap_append]

private theorem wlengths_cons_length (a : B) (as : W) :
    (wlengths (a :: as)).length = (uleb a.length ++ a).length + (wlengths as).length := by
  simp [wlengths, Text.lengths, List.length_append]
  omega

private theorem wlengths_sublist_le {l₁ l₂ : W} (h : l₁.Sublist l₂) :
    (wlengths l₁).length ≤ (wlengths l₂).length := by
  induction h with
  | slnil => simp [wlengths, Text.lengths]
  | cons a h ih =>
      simp only [wlengths_cons_length]
      omega
  | cons_cons a h ih =>
      rw [wlengths_cons_length, wlengths_cons_length]
      exact Nat.add_le_add_left ih _

private theorem eraseDups_sublist (l : W) : l.eraseDups.Sublist l := by
  induction hlen : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
      cases l with
      | nil => simp
      | cons a as =>
          rw [List.eraseDups_cons]
          have hle : (as.filter (fun b : B => !b == a)).length ≤ as.length :=
            List.length_filter_le _ _
          have hlt : (as.filter (fun b : B => !b == a)).length < n := by
            rw [← hlen]
            simp
            omega
          have hsub := ih (as.filter (fun b : B => !b == a)).length hlt
            (as.filter (fun b : B => !b == a)) rfl
          exact (List.Sublist.trans hsub List.filter_sublist).cons_cons a

private theorem tableBytes_append_le (d new : W) : tableBytes d ≤ tableBytes (d ++ new) := by
  change ubytes d.length + (wlengths d).length ≤ ubytes (d ++ new).length + (wlengths (d ++ new)).length
  rw [wlengths_append]
  simp only [List.length_append]
  have hu : ubytes d.length ≤ ubytes (d.length + new.length) := ubytes_mono (by omega)
  omega

private theorem wlengths_eraseDups_le (d : W) :
    (wlengths d.eraseDups).length ≤ (wlengths d).length :=
  wlengths_sublist_le (eraseDups_sublist d)

private theorem length_eraseDups_le (d : W) : d.eraseDups.length ≤ d.length :=
  (eraseDups_sublist d).length_le

private theorem tableBytes_eraseDups_le (d : W) : tableBytes d.eraseDups ≤ tableBytes d := by
  change ubytes d.eraseDups.length + (wlengths d.eraseDups).length ≤ ubytes d.length + (wlengths d).length
  have hu : ubytes d.eraseDups.length ≤ ubytes d.length := ubytes_mono (length_eraseDups_le d)
  have hl := wlengths_eraseDups_le d
  omega

private theorem wlengths_length_eq_of_perm {d e : W} (p : d.Perm e) :
    (wlengths d).length = (wlengths e).length := by
  unfold wlengths Text.lengths
  simp only [List.length_flatMap]
  exact perm_map_sum (fun w : B => (uleb w.length ++ w).length) p

private theorem tableBytes_eq_of_perm {d e : W} (p : d.Perm e) : tableBytes d = tableBytes e := by
  change ubytes d.length + (wlengths d).length = ubytes e.length + (wlengths e).length
  have hl := p.length_eq
  have hw := wlengths_length_eq_of_perm p
  have hu : ubytes d.length = ubytes e.length := by rw [hl]
  omega

private theorem rowFrame_len_le_append (d new : W) (s : B) :
    (rowFrame (d ++ new) s).length ≤ (rowFrame d s).length := by
  unfold rowFrame
  rw [List.length_append, List.length_append]
  have he1 := expand_encode d s
  have he2 := expand_append_dict d new (encode d s) (good_parse d s.length s) s he1
  have hmin := parse_minimal_good (d ++ new) (encode d s) (good_parse d s.length s)
    s.length s (Nat.le_refl _) he2
  unfold encode at hmin
  have hlen : (encode (d ++ new) s).length ≤ (encode d s).length := hmin
  have huleb := uleb_len_mono hlen
  omega

/-! ## Length ceilings and reversal -/

private theorem literals_length : ∀ s : B, (literals s).length = 2 * s.length := by
  intro s
  induction s with
  | nil => rfl
  | cons x xs ih =>
      rw [show literals (x :: xs) = 255 :: x :: literals xs by rfl]
      simp only [List.length_cons]
      rw [ih]
      omega

private theorem parse_length_le_twice (d : W) : ∀ (fuel : Nat) (s : B),
    (parse d fuel s).length ≤ 2 * s.length := by
  intro fuel
  induction fuel with
  | zero =>
      intro s
      change (literals s).length ≤ 2 * s.length
      rw [literals_length]
      omega
  | succ fuel ih =>
      intro s
      cases s with
      | nil => simp [parse]
      | cons x xs =>
          have hle := parse_length_le_raw d fuel x xs
          have hih := ih xs
          simp only [List.length_cons] at hle ⊢
          omega

private theorem add_one_le_mul_succ (a b P : Nat) (hP : 1 ≤ P) (h : a ≤ b * P) :
    a + 1 ≤ (b + 1) * P := by
  rw [Nat.add_mul]
  omega

private theorem add_le_mul_succ (a c b P : Nat) (h : a ≤ b * P) (hc : c ≤ P) :
    a + c ≤ (b + 1) * P := by
  rw [Nat.add_mul]
  omega

private theorem parse_floor (d : W) : ∀ (fuel : Nat) (s : B),
    s.length ≤ (parse d fuel s).length * max 1 (peak ((d.take 255).map List.length)) := by
  let P := max 1 (peak ((d.take 255).map List.length))
  have hP : 1 ≤ P := Nat.le_max_left _ _
  intro fuel
  induction fuel with
  | zero =>
      intro s
      rw [show parse d 0 s = literals s by rfl, literals_length]
      have hle1 : s.length ≤ 2 * s.length := by omega
      have hle2 : 2 * s.length ≤ (2 * s.length) * P := Nat.le_mul_of_pos_right _ hP
      exact Nat.le_trans hle1 hle2
  | succ fuel ih =>
      intro s
      cases s with
      | nil => simp [parse]
      | cons x xs =>
          dsimp [parse]
          let s : B := x :: xs
          let cands := ([255, x] ++ parse d fuel xs) ::
            ((choices d s).map (fun (w, i) => i :: parse d fuel (s.drop w.length)))
          have hcNon : cands ≠ [] := by simp [cands]
          have hmem := shortest_mem_of_ne_nil (cands := cands) hcNon
          have hall : ∀ c ∈ cands, (x :: xs).length ≤ c.length * P := by
            intro c hc
            simp only [cands, List.mem_cons, List.mem_map] at hc
            rcases hc with hraw | ⟨⟨w, i⟩, hwi, rfl⟩
            · subst c
              have hih := ih xs
              dsimp [P] at hih ⊢
              let Q := max 1 (peak ((d.take 255).map List.length))
              have hih' : xs.length ≤ (List.length (parse d fuel xs) + 1) * Q := by
                have : xs.length ≤ (List.length (parse d fuel xs)) * Q := by simpa [Q] using hih
                exact Nat.le_trans this (Nat.mul_le_mul_right Q (by omega))
              have hstep := add_one_le_mul_succ xs.length (List.length (parse d fuel xs) + 1) Q (by dsimp [Q]; omega) hih'
              dsimp [Q] at hstep
              omega
            · rcases choices_data hwi with ⟨_, hp, _, _⟩
              have hz : (w, i) ∈ (d.take 255).zipIdx := by
                unfold choices at hwi
                exact (List.mem_filter.mp hwi).1
              have hget : (d.take 255)[i]? = some w := List.mk_mem_zipIdx_iff_getElem?.mp hz
              rcases List.getElem?_eq_some_iff.mp hget with ⟨hwpos, hwidx⟩
              have hwmem : w ∈ d.take 255 := by
                rw [← hwidx]
                exact List.getElem_mem hwpos
              have hwpeak : w.length ≤ peak ((d.take 255).map List.length) :=
                le_peak (List.mem_map.mpr ⟨w, hwmem, rfl⟩)
              have hwP : w.length ≤ P := Nat.le_trans hwpeak (Nat.le_max_right _ _)
              have hlen := prefix_length_eq hp
              have hlen' : w.length + (s.drop w.length).length = xs.length + 1 := by
                simpa [s] using hlen
              have hih := ih (s.drop w.length)
              dsimp [P] at hih hwP ⊢
              have hstep := add_le_mul_succ (s.drop w.length).length w.length
                (List.length (parse d fuel (s.drop w.length))) P hih hwP
              dsimp [P] at hstep
              rw [← hlen']
              simpa [Nat.add_comm] using hstep
          have hres := hall (shortest cands) hmem
          simpa [cands, s, P] using hres

private def revStream : B → B
  | [] => []
  | 255 :: x :: rest => revStream rest ++ [255, x]
  | c :: rest => revStream rest ++ [c]

private theorem revStream_cons_255 (x : Nat) (rest : B) :
    revStream (255 :: x :: rest) = revStream rest ++ [255, x] := rfl

private theorem revStream_cons_of_ne (c : Nat) (rest : B) (hc : (c == 255) = false) :
    revStream (c :: rest) = revStream rest ++ [c] := by
  cases rest with
  | nil => simp [revStream]
  | cons x xs =>
      have hne : c ≠ 255 := by
        intro hEq
        subst c
        simp at hc
      simp [revStream, hne]

private theorem revStream_length (s : B) : (revStream s).length = s.length := by
  induction hlen : s.length using Nat.strongRecOn generalizing s with
  | ind n ih =>
      cases s with
      | nil => simpa [revStream] using hlen
      | cons c rest =>
          by_cases hc : c == 255
          · cases rest with
            | nil =>
                have hceq : c = 255 := beq_iff_eq.mp hc
                subst c
                simpa [revStream] using hlen
            | cons x xs =>
                have hceq : c = 255 := beq_iff_eq.mp hc
                subst c
                rw [revStream_cons_255]
                have hlt : xs.length < n := by
                  rw [← hlen]
                  simp
                  omega
                have hrec := ih xs.length hlt xs rfl
                rw [List.length_append, hrec]
                simpa using hlen
          · rw [revStream_cons_of_ne c rest (Bool.eq_false_of_ne_true hc)]
            have hlt : rest.length < n := by
              rw [← hlen]
              simp
            have hrec := ih rest.length hlt rest rfl
            rw [List.length_append, hrec]
            simpa using hlen

private theorem good_revStream : ∀ (s : B), Good s → Good (revStream s) := by
  intro s h
  induction h with
  | nil => change Good []; exact Good.nil
  | lit h ih =>
      rename_i x rest
      rw [show revStream (255 :: x :: rest) = revStream rest ++ [255, x] by rfl]
      exact good_append ih [255, x] (Good.lit Good.nil)
  | code hi h ih =>
      rename_i i rest
      rw [revStream_cons_of_ne i rest (beq_eq_false_iff_ne.mpr (by omega))]
      exact good_append ih [i] (Good.code hi Good.nil)

private theorem expand_revStream (d : W) : ∀ (s stream : B), Good stream →
    expand d stream = some s → expand (d.map List.reverse) (revStream stream) = some s.reverse := by
  intro s stream hgood
  induction hgood generalizing s with
  | nil =>
      intro he
      simp [revStream, expand] at he ⊢
      subst s
      rfl
  | lit h ih =>
      rename_i x rest
      intro he
      rw [expand_cons_255] at he
      cases hx : expand d rest with
      | none => simp [hx] at he
      | some xs =>
          simp [hx] at he
          subst s
          have hrec := expand_append_good (d.map List.reverse) (good_revStream rest h) [255, x]
          have hih := ih xs hx
          rw [show revStream (255 :: x :: rest) = revStream rest ++ [255, x] by rfl]
          change expand (d.map List.reverse) (revStream rest ++ [255, x]) = some (x :: xs).reverse
          rw [hrec, hih]
          simp [expand, List.reverse_cons]
  | code hi h ih =>
      rename_i i rest
      intro he
      have hi255 : (i == 255) = false := beq_eq_false_iff_ne.mpr (by omega)
      rw [expand_cons_ne255 d i rest hi255] at he
      cases hw : d[i]? with
      | none => simp [hw] at he
      | some w =>
          cases hx : expand d rest with
          | none => simp [hw, hx] at he
          | some xs =>
              simp [hw, hx] at he
              have hrec := expand_append_good (d.map List.reverse) (good_revStream rest h) [i]
              have hih := ih xs hx
              rw [revStream_cons_of_ne i rest hi255]
              rw [← he]
              change expand (d.map List.reverse) (revStream rest ++ [i]) = some (w ++ xs).reverse
              rw [hrec, hih]
              rw [expand_cons_ne255 (d.map List.reverse) i [] hi255]
              simp [hw, List.reverse_append, expand]

private theorem rev_length_le (d : W) (s : B) :
    (encode (d.map List.reverse) s.reverse).length ≤ (encode d s).length := by
  let st := encode d s
  have hgood := good_parse d s.length s
  have he := expand_encode d s
  have hrg := good_revStream st hgood
  have hre := expand_revStream d s st hgood he
  have hmin := parse_minimal_good (d.map List.reverse) (revStream st) hrg
    s.reverse.length s.reverse (Nat.le_refl _) hre
  change (encode (d.map List.reverse) s.reverse).length ≤ (revStream st).length at hmin
  simpa [st, revStream_length] using hmin

/-! ## Soundness and refutation theorems -/

theorem sound_OptimalInverse : OptimalInverse.Goal := by
  intro d s _
  exact expand_encode d s

theorem sound_OptimalParse : OptimalParse.Goal := by
  intro d s stream hd _ hexp
  have hg := good_of_expand d hd stream s hexp
  exact parse_minimal_good d stream hg s.length s (Nat.le_refl _) hexp

theorem sound_TableExtension : TableExtension.Goal := by
  intro d new s _
  have hg := good_parse d s.length s
  have he1 := expand_encode d s
  have he2 := expand_append_dict d new (encode d s) hg s he1
  exact parse_minimal_good (d ++ new) (encode d s) hg s.length s (Nat.le_refl _) he2

theorem sound_AliasPrune : AliasPrune.Goal := by
  intro d ws hd
  let e : W := d.eraseDups
  let f : Nat → Nat := fun i => e.idxOf (d[i]?.getD [])
  have heLen : e.length ≤ 255 := by
    simpa [e] using Nat.le_trans (length_eraseDups_le d) hd
  have hf : ∀ i, i < d.length → e[f i]? = d[i]? ∧ f i < 255 := by
    intro i hi
    let w : B := d[i]'hi
    have hdi : d[i]? = some w := by simp [w]
    have hwmem : w ∈ d := by
      dsimp [w]
      exact List.getElem_mem hi
    have hwmemE : w ∈ e := by simpa [e] using hwmem
    have hlt : f i < e.length := by
      dsimp [f]
      simpa [w, hdi] using List.idxOf_lt_length_of_mem hwmemE
    have hget : e[f i]? = some w := by
      dsimp [f]
      have hgetd : d[i]?.getD [] = w := by simp [hdi]
      rw [hgetd]
      exact getElem_idxOf_eq_some e w hwmemE
    constructor
    · simpa [hdi] using hget
    · exact Nat.lt_of_lt_of_le hlt heLen
  have hrow : ∀ s ∈ ws, (rowFrame e s).length ≤ (rowFrame d s).length := by
    intro s _
    have hg := good_parse d s.length s
    have he := expand_encode d s
    rcases remap_stream d e f hf (encode d s) hg s he with ⟨t, ht, hlenT, heT⟩
    have hmin := parse_minimal_good e t ht s.length s (Nat.le_refl _) heT
    change (encode e s).length ≤ t.length at hmin
    have hlenE : (encode e s).length ≤ (encode d s).length := by
      simpa [hlenT] using hmin
    unfold rowFrame
    rw [List.length_append, List.length_append]
    have hu := uleb_len_mono hlenE
    omega
  unfold charge
  have htbl := tableBytes_eraseDups_le d
  have hsum := sum_map_le_sum_map ws (fun s : B => (rowFrame e s).length)
    (fun s : B => (rowFrame d s).length) hrow
  change tableBytes e + (ws.map (fun s => (rowFrame e s).length)).sum ≤
    tableBytes d + (ws.map (fun s => (rowFrame d s).length)).sum
  exact Nat.add_le_add htbl hsum

theorem sound_ReorderTable : ReorderTable.Goal := by
  intro d e ws hp hd
  let f : Nat → Nat := fun i => e.idxOf (d[i]?.getD [])
  have heLen : e.length ≤ 255 := by rw [← hp.length_eq]; exact hd
  have hf : ∀ i, i < d.length → e[f i]? = d[i]? ∧ f i < 255 := by
    intro i hi
    let w : B := d[i]'hi
    have hdi : d[i]? = some w := by simp [w]
    have hwmem : w ∈ d := by
      dsimp [w]
      exact List.getElem_mem hi
    have hwmemE : w ∈ e := (hp.mem_iff).mp hwmem
    have hlt : f i < e.length := by
      dsimp [f]
      simpa [w, hdi] using List.idxOf_lt_length_of_mem hwmemE
    have hget : e[f i]? = some w := by
      dsimp [f]
      have hgetd : d[i]?.getD [] = w := by simp [hdi]
      rw [hgetd]
      exact getElem_idxOf_eq_some e w hwmemE
    constructor
    · simpa [hdi] using hget
    · exact Nat.lt_of_lt_of_le hlt heLen
  have hrow : ∀ s ∈ ws, (rowFrame e s).length = (rowFrame d s).length := by
    intro s _
    have hg := good_parse d s.length s
    have he := expand_encode d s
    rcases remap_stream d e f hf (encode d s) hg s he with ⟨t, ht, hlenT, heT⟩
    have hmin := parse_minimal_good e t ht s.length s (Nat.le_refl _) heT
    change (encode e s).length ≤ t.length at hmin
    have hle1 : (encode e s).length ≤ (encode d s).length := by simpa [hlenT] using hmin
    have phe : e.Perm d := hp.symm
    let g : Nat → Nat := fun i => d.idxOf (e[i]?.getD [])
    have hgf : ∀ i, i < e.length → d[g i]? = e[i]? ∧ g i < 255 := by
      intro i hi
      let w : B := e[i]'hi
      have hei : e[i]? = some w := by simp [w]
      have hwmem : w ∈ e := by dsimp [w]; exact List.getElem_mem hi
      have hwmemD : w ∈ d := (phe.mem_iff).mp hwmem
      have hlt : g i < d.length := by
        dsimp [g]
        simpa [w, hei] using List.idxOf_lt_length_of_mem hwmemD
      have hget : d[g i]? = some w := by
        dsimp [g]
        have hgete : e[i]?.getD [] = w := by simp [hei]
        rw [hgete]
        exact getElem_idxOf_eq_some d w hwmemD
      exact ⟨by simpa [hei] using hget, Nat.lt_of_lt_of_le hlt hd⟩
    have hgGood := good_parse e s.length s
    have heE := expand_encode e s
    rcases remap_stream e d g hgf (encode e s) hgGood s heE with ⟨u, huG, hlenU, heU⟩
    have hmin2 := parse_minimal_good d u huG s.length s (Nat.le_refl _) heU
    change (encode d s).length ≤ u.length at hmin2
    have hle2 : (encode d s).length ≤ (encode e s).length := by simpa [hlenU] using hmin2
    have hlenEq : (encode e s).length = (encode d s).length := Nat.le_antisymm hle1 hle2
    unfold rowFrame
    rw [List.length_append, List.length_append]
    have hu := congrArg uleb hlenEq
    have huleb : (uleb (encode e s).length).length = (uleb (encode d s).length).length :=
      congrArg List.length hu
    omega
  unfold charge
  have htbl := tableBytes_eq_of_perm hp
  have hsum : (ws.map (fun s => (rowFrame d s).length)).sum =
      (ws.map (fun s => (rowFrame e s).length)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro s hs
    exact (hrow s hs).symm
  rw [htbl, hsum]

private theorem charge_concat (d x y : W) :
    charge d (x ++ y) + tableBytes d = charge d x + charge d y := by
  unfold charge
  simp [List.map_append, List.sum_append]
  omega

theorem sound_ExternalTable : ExternalTable.Goal := by
  intro d blocks hne
  induction blocks with
  | nil => exact (hne rfl).elim
  | cons b bs ih =>
      cases bs with
      | nil => simp [charge]
      | cons b' bs' =>
          have ih' := ih (by simp)
          have hcat := charge_concat d b (b' :: bs').flatten
          simp only [List.map_cons, List.sum_cons] at ih' ⊢
          rw [ih']
          simp only [List.flatten_cons] at hcat ih' ⊢
          have hlen : (b :: b' :: bs').length - 1 = (b' :: bs').length := by simp
          rw [hlen]
          have hmul : ((b' :: bs').length - 1) * tableBytes d + tableBytes d =
              (b' :: bs').length * tableBytes d := by
            obtain ⟨n, hn⟩ : ∃ n, (b' :: bs').length = n + 1 := by
              refine ⟨(b' :: bs').length - 1, ?_⟩
              have hpos : 0 < (b' :: bs').length := by simp
              omega
            rw [hn]
            simp [Nat.add_mul]
          rw [← Nat.add_assoc]
          rw [← hcat]
          rw [Nat.add_assoc]
          rw [Nat.add_comm (tableBytes d) (((b' :: bs').length - 1) * tableBytes d)]
          rw [hmul]

theorem sound_RowBoundary : RowBoundary.Goal := by
  intro d w tail
  unfold rowFrame
  simpa [List.append_assoc] using readU_uleb (encode d w).length (encode d w ++ tail)

theorem sound_LiteralCeiling : LiteralCeiling.Goal := by
  intro d s
  exact parse_length_le_twice d s.length s

theorem sound_TokenFloor : TokenFloor.Goal := by
  intro d s
  exact parse_floor d s.length s

theorem sound_JoinFragments : JoinFragments.Goal := by
  intro d a b
  have ha := expand_encode d a
  have hb := expand_encode d b
  have hab : expand d (encode d a ++ encode d b) = some (a ++ b) := by
    unfold encode at ha ⊢
    have hb' : expand d (parse d b.length b) = some b := by simpa [encode] using hb
    rw [expand_append_good d (good_parse d a.length a) (parse d b.length b)]
    simp [ha, hb']
  have hg := good_append (good_parse d a.length a) (parse d b.length b) (good_parse d b.length b)
  have hmin := parse_minimal_good d (parse d a.length a ++ parse d b.length b) hg
    (a ++ b).length (a ++ b) (Nat.le_refl _) hab
  unfold encode
  simpa [List.length_append] using hmin

theorem sound_ReverseParsing : ReverseParsing.Goal := by
  intro d s
  have h1 := rev_length_le d s
  have h2 := rev_length_le (d.map List.reverse) s.reverse
  have h2' : (encode d s).length ≤ (encode (d.map List.reverse) s.reverse).length := by
    simpa [Function.comp_def] using h2
  exact Nat.le_antisymm h1 h2'

/-- Counterexample: with dictionary `[[1, 2], [1], [2, 3, 4]]` and input `[1, 2, 3, 4]`,
    greedy longest-match emits 5 bytes while DP emits at most 2 bytes. -/
theorem refutation_LongestIsOptimal : ¬ LongestIsOptimal.Goal := by
  intro h
  let d : W := [[1, 2], [1], [2, 3, 4]]
  have hh := h d [1, 2, 3, 4]
  have henc : (encode d [1, 2, 3, 4]).length ≤ 2 := by
    have hopt := sound_OptimalParse d [1, 2, 3, 4] [1, 2] (by decide) (by decide) rfl
    simpa using hopt
  have hch1 : choices d [1, 2, 3, 4] = [([1, 2], 0), ([1], 1)] := rfl
  have hch2 : choices d [3, 4] = [] := rfl
  have hch3 : choices d [4] = [] := rfl
  have hgr : greedy d 4 [1, 2, 3, 4] = [0, 255, 3, 255, 4] := by
    simp [greedy, hch1, hch2, hch3]
  change (greedy d 4 [1, 2, 3, 4]).length = (encode d [1, 2, 3, 4]).length at hh
  rw [hgr] at hh
  simp at hh
  omega

/-- Counterexample: on an empty training prefix, `[]` beats `[[1]]`, but appending
    `[[1, 1], [1, 1]]` reverses the ranking. -/
theorem refutation_TrainOnPrefix : ¬ TrainOnPrefix.Goal := by
  intro h
  have htbl0 : tableBytes ([] : W) = 1 := by
    simp [tableBytes, Text.lengths, ubytes, width]
  have htbl1 : tableBytes ([[1]] : W) = 3 := by
    simp [tableBytes, Text.lengths, uleb_length, ubytes, width]
  have hpre : charge ([] : W) ([] : W) ≤ charge ([[1]] : W) ([] : W) := by
    simp [charge, htbl0, htbl1]
  have hh := h ([] : W) ([[1]] : W) ([] : W) ([[1, 1], [1, 1]] : W) hpre
  have henc0 : encode ([] : W) [1, 1] = [255, 1, 255, 1] := by
    simp [encode, parse, choices, shortest, literals]
  have hrf0 : (rowFrame ([] : W) [1, 1]).length = 5 := by
    simp [rowFrame, henc0, uleb_length, ubytes, width]
  have henc1 : (encode ([[1]] : W) [1, 1]).length ≤ 2 := by
    have hopt := sound_OptimalParse ([[1]] : W) [1, 1] [0, 0] (by decide) (by decide) rfl
    simpa using hopt
  have hrf1 : (rowFrame ([[1]] : W) [1, 1]).length ≤ 3 := by
    unfold rowFrame
    rw [List.length_append, uleb_length]
    have hu : ubytes (encode ([[1]] : W) [1, 1]).length ≤ ubytes 2 := ubytes_mono henc1
    have hu2 : ubytes 2 = 1 := by simp [ubytes, width]
    omega
  simp only [List.nil_append, charge, htbl0, htbl1, List.map_cons, List.map_nil,
    List.sum_cons, List.sum_nil, hrf0] at hh
  omega

/-! ## Unused suffix and symbol amortization -/

private theorem zipIdx_append_one (d : W) (w : B) :
    (d ++ [w]).zipIdx = d.zipIdx ++ [(w, d.length)] := by
  apply List.ext_getElem?
  intro i
  by_cases hi : i < d.length
  · simp [List.getElem?_append, List.getElem?_zipIdx, hi]
  · by_cases h0 : i - d.length = 0
    · have hiEq : i = d.length := by omega
      simp [hiEq]
    · simp [List.getElem?_append, List.getElem?_zipIdx, hi, h0]

private theorem choices_append_eq (d : W) (w : B) (s : B) (hd : d.length < 255)
    (hno : ∀ i < s.length, !(w.isPrefixOf (s.drop i)) = true) :
    choices (d ++ [w]) s = choices d s := by
  unfold choices
  have hdtake : d.take 255 = d := List.take_of_length_le (by omega)
  have htake : (d ++ [w]).take 255 = d ++ [w] := by
    rw [List.take_append, hdtake]
    rw [show List.take (255 - d.length) [w] = [w] by
      apply List.take_of_length_le
      simp
      omega]
  rw [htake, hdtake, zipIdx_append_one]
  have hbad : (!w.isEmpty && w.isPrefixOf s) = false := by
    by_cases hwne : w = []
    · simp [hwne]
    · by_cases hspos : s.length = 0
      · have hs : s = [] := by cases s <;> simp at hspos ⊢
        subst s
        cases w with
        | nil => exact (hwne rfl).elim
        | cons a as => simp
      · have hslenpos : 0 < s.length := by omega
        have hn := hno 0 hslenpos
        simp only [List.drop_zero] at hn
        have hp : (w.isPrefixOf s) = false := Bool.eq_false_of_ne_true (fun ht => by simp [ht] at hn)
        simp [hp]
  simp [hbad]

private theorem parse_append_eq (d : W) (w : B) (s : B) (hd : d.length < 255)
    (hno : ∀ k i, i < (s.drop k).length → !(w.isPrefixOf ((s.drop k).drop i)) = true) :
    ∀ fuel, parse (d ++ [w]) fuel s = parse d fuel s
  | 0 => rfl
  | fuel + 1 => by
      cases s with
      | nil => rfl
      | cons x xs =>
          dsimp [parse]
          have hc0 : choices (d ++ [w]) (x :: xs) = choices d (x :: xs) := by
            apply choices_append_eq d w (x :: xs) hd
            intro i hi
            simpa using hno 0 i hi
          rw [hc0]
          have hnoTail : ∀ k j, j < (xs.drop k).length →
              !(w.isPrefixOf ((xs.drop k).drop j)) = true := by
            intro k j hj
            have hj' : j < ((x :: xs).drop (k + 1)).length := by simpa using hj
            have hres := hno (k + 1) j hj'
            simpa using hres
          have htailRaw := parse_append_eq d w xs hd hnoTail fuel
          have hmap : ((choices d (x :: xs)).map (fun (wu, i) => i :: parse (d ++ [w]) fuel ((x :: xs).drop wu.length))) =
              ((choices d (x :: xs)).map (fun (wu, i) => i :: parse d fuel ((x :: xs).drop wu.length))) := by
            apply List.map_congr_left
            intro p _
            rcases p with ⟨wu, i⟩
            change i :: parse (d ++ [w]) fuel ((x :: xs).drop wu.length) =
              i :: parse d fuel ((x :: xs).drop wu.length)
            have hno' : ∀ k j, j < (((x :: xs).drop wu.length).drop k).length →
                !(w.isPrefixOf ((((x :: xs).drop wu.length).drop k).drop j)) = true := by
              intro k j hj
              have hj' : j < ((x :: xs).drop (wu.length + k)).length := by
                simpa [List.drop_drop] using hj
              have hres := hno (wu.length + k) j hj'
              simpa [List.drop_drop, Nat.add_assoc] using hres
            have htail := parse_append_eq d w ((x :: xs).drop wu.length) hd hno' fuel
            rw [htail]
          apply congrArg shortest
          rw [htailRaw, hmap]

theorem sound_UnusedSuffix : UnusedSuffix.Goal := by
  intro d w ws hd hno
  have hrow : ∀ s ∈ ws, (rowFrame (d ++ [w]) s).length = (rowFrame d s).length := by
    intro s hs
    have hno' : ∀ k i, i < (s.drop k).length →
        !(w.isPrefixOf ((s.drop k).drop i)) = true := by
      intro k i hi
      have hlen : (s.drop k).length = s.length - k := by simp
      have hiTot : k + i < s.length := by omega
      have hres := hno s hs (k + i) hiTot
      simpa [List.drop_drop, Nat.add_comm, Nat.add_left_comm, Nat.add_assoc] using hres
    have hpe := congrArg List.length (parse_append_eq d w s hd hno' s.length)
    have hlenEq : (encode (d ++ [w]) s).length = (encode d s).length := by
      simpa [encode] using hpe
    unfold rowFrame
    rw [List.length_append, List.length_append]
    have hu := congrArg uleb hlenEq
    have huleb : (uleb (encode (d ++ [w]) s).length).length =
        (uleb (encode d s).length).length := congrArg List.length hu
    omega
  unfold charge
  have htbl := tableBytes_append_le d [w]
  have hsum : (ws.map (fun s => (rowFrame (d ++ [w]) s).length)).sum =
      (ws.map (fun s => (rowFrame d s).length)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro s hs
    exact hrow s hs
  omega

private theorem sum_sub_eq_sub_sum_of_forall (f g : B → Nat) : ∀ l : W,
    (∀ s ∈ l, g s ≤ f s) →
    (l.map (fun s => f s - g s)).sum = (l.map f).sum - (l.map g).sum := by
  intro l
  induction l with
  | nil => simp
  | cons a as ih =>
      intro h
      simp only [List.map_cons, List.sum_cons]
      have ha := h a (by simp)
      have htail := ih (by intro x hx; exact h x (by simp [hx]))
      have hle : (as.map g).sum ≤ (as.map f).sum := sum_map_le_sum_map as g f (by
        intro x hx
        exact h x (by simp [hx]))
      omega

private theorem nat_add_lt_iff_sub_lt {a b c d : Nat} (h1 : a ≤ b) (h2 : c ≤ d) :
    b + c < a + d ↔ b - a < d - c := by
  omega

theorem sound_AmortizeSymbol : AmortizeSymbol.Goal := by
  intro d w ws _
  have hrowle : ∀ s ∈ ws, (rowFrame (d ++ [w]) s).length ≤ (rowFrame d s).length := by
    intro s _
    exact rowFrame_len_le_append d [w] s
  have htbl := tableBytes_append_le d [w]
  have hsumle := sum_map_le_sum_map ws (fun s : B => (rowFrame (d ++ [w]) s).length)
    (fun s : B => (rowFrame d s).length) hrowle
  have hdiff := sum_sub_eq_sub_sum_of_forall (fun s : B => (rowFrame d s).length)
    (fun s : B => (rowFrame (d ++ [w]) s).length) ws hrowle
  unfold charge at *
  constructor
  · intro hlt
    rw [hdiff]
    exact (nat_add_lt_iff_sub_lt htbl hsumle).mp hlt
  · intro hlt
    rw [hdiff] at hlt
    exact (nat_add_lt_iff_sub_lt htbl hsumle).mpr hlt

end TinylambOpt.Storage.Compression.PhraseTables
