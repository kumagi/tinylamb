import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_93b2cd7eda
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem parts_append (a b : List Nat) (pa pb : List (List Nat))
    (ha : pa ∈ parts a) (hb : pb ∈ parts b) : pa ++ pb ∈ parts (a ++ b) := by
  induction a generalizing pa with
  | nil =>
      simp [parts] at ha
      subst pa
      simpa using hb
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at ha
      rcases ha with ⟨ps', hps', hmem⟩
      have hrec : ps' ++ pb ∈ parts (xs ++ b) := ih ps' hps'
      rw [List.cons_append, parts]
      cases ps' with
      | nil =>
          dsimp only at hmem
          have hsing : pa = [[x]] := by simpa using hmem
          subst pa
          simp only [List.nil_append, List.cons_append]
          cases pb with
          | nil =>
              exact List.mem_flatMap.mpr ⟨[], by simpa using hrec, by simp⟩
          | cons b1 brest =>
              exact List.mem_flatMap.mpr ⟨b1 :: brest, by simpa using hrec, by simp⟩
      | cons a1 rest =>
          have hmem' : pa = [x] :: a1 :: rest ∨ pa = (x :: a1) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hmem' with rfl | rfl
          · cases pb with
            | nil =>
                simp only [List.append_nil]
                exact List.mem_flatMap.mpr ⟨a1 :: rest, by simpa using hrec, by simp⟩
            | cons b1 brest =>
                simp only [List.cons_append]
                exact List.mem_flatMap.mpr ⟨a1 :: (rest ++ b1 :: brest), hrec, by simp⟩
          · cases pb with
            | nil =>
                simp only [List.append_nil]
                exact List.mem_flatMap.mpr ⟨a1 :: rest, by simpa using hrec, by simp⟩
            | cons b1 brest =>
                simp only [List.cons_append]
                exact List.mem_flatMap.mpr ⟨a1 :: (rest ++ b1 :: brest), hrec, by simp⟩

theorem charge_append (f : Writer) (fee : Nat) (ps qs : List (List Nat)) :
    charge f fee (ps ++ qs) = charge f fee ps + charge f fee qs := by
  unfold charge
  simp [List.map_append, List.sum_append]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_93b2cd7eda
