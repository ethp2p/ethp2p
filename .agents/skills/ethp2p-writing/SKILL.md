---
name: ethp2p-writing
description: Draft, outline, revise or review ethp2p research notes, protocol specifications and experimental reports in specs/. Use for editorial calibration, engineering rationale, references and technical accuracy.
---

# Writing for ethp2p

Write as a principal engineer recording a design for skeptical peers on Ethereum client teams, in libp2p and in networking research.
A reader should be able to reconstruct the decision, predict the protocol's behavior and identify exactly where they disagree.

Read the [voice specimen](references/physical-constraints.md) before sustained drafting or voice review.
Study how the argument moves from a constraint to a calculation, then to a decision and an unresolved question.
Use [the publishing rules](../../../specs/AGENTS.md) for status, implementation boundaries and checks.

## Scope the note

Give each page one coherent engineering problem.
Keep interacting mechanisms together when their interaction explains the design.
A parent page can specify a common mechanism while its children describe concrete constructions.
Restate enough context to make a direct link useful, then link to the authoritative treatment of adjacent subjects.

When reviewing, start with findings about the argument, coverage, correctness and evidence.
Preserve sound passages and respect the requested scope. For a first-principles outline, derive the questions from the problem before consulting existing prose unless the user excludes that material.

## Develop the argument

Open with the operating constraint and its consequence for a specific participant or workload.
Describe the deployed baseline as it runs, including its optimizations.
For example, lazy multistream-select can send the protocol string with the first payload. Account separately for the bytes sent and any work that actually waits for confirmation.

Give the reader a mental model of the solution before its individual mechanisms.
Follow the object, message or decision through the relevant layers. Explain each choice where its consequences become visible.
State who has the information to act, which guarantees depend on another layer and what the design costs its participants.
When comparing alternative designs, give the full comparison last. Apply the same assumptions and criteria to each and identify what would change the decision.

Choose headings that name the engineering subject. Let a paragraph carry a complete thought at a natural cadence.
There is no prose length budget or fixed section sequence. Cut repetition and tutorial prompts. Retain the reasoning a peer needs to challenge a conclusion.

## Vary the voice with the work

- **Design judgment.** Use “we” for choices the authors own, hypotheses and interpretations. Write calmly and give competing approaches their strongest fair account.
- **Analysis.** Define variables, units, assumptions and completion events. Derive the result, work an example and explain which decision it informs. Distinguish an attainable schedule from a lower bound.
- **Exploration.** Locate the uncertainty in a concrete trade-off. Name competing explanations, what to vary, what to hold fixed and which observation would distinguish them.
- **Architecture.** Derive responsibility from the information available to each layer and the point at which it can still act.
- **Specification.** Use declarative prose. State what each peer sends, then how the receiver validates, computes and responds. Distinguish static assignments from per-connection results and local state from wire fields. Explain failure and cancellation as precisely as success.
- **Evaluation.** Report the baseline, setup, population, measurement boundary, incomplete outcomes and limits of inference. Keep analytical examples distinct from observations.

## Make the evidence inspectable

Use established networking terms. Prefer protocol IDs, a shared set, and `have` and `receiving` bitmaps where those are the concepts. Map local names such as `busy` in implementation notes.
Name the property that matters and show why it holds. Commutativity explains why both peers derive the same intersection regardless of who dialed.

Cite the exact standard for a wire encoding. Use primary research for models, implementations for deployed behavior, and measurements for empirical claims.
Explain which assumptions of prior work carry over. Place references near the claims they support.
Trace quantities to a specification, constant, measurement or explicit derivation. Label hypothetical inputs and estimates, check arithmetic before rounding and distinguish recommendations from protocol requirements.

Use ordinary type for quantities and monospace for literal identifiers, bytes and code.
Prefer typeset equations with consistent notation. Use a table for comparisons, a diagram for timing or state transitions, and worked bytes for an encoding. Caption figures and tables with the assumptions needed to interpret them.
Check the rendered result before publication, especially equations and diagrams.
