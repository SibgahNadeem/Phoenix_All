# Disclosure of AI assistance

**Tool:** Grok Bot, an AI assistant, used in November 2026 at the request of team member Eric Bukari.

**What the assistant produced:** the large majority of this repository. That includes:
- the `phoenix/` package, the tests, the Docker and compose files, the scripts, and the `eval/` experiment scripts;
- the local experiment results in `results/` (produced by running those scripts on a single cloud VM);
- the first drafts of `README.md`, `docs/design-doc.md`, `deploy/README.md` and this file.

The git commits are authored as "Grok Bot (AI assistant) for the Phoenix team".

**What the assistant did not do:**
- It did not run anything on two physical computers. Every number in `results/` comes either from the simulated network
  (`mode=sim`) or from 6 processes on one machine (`mode=local`).
- It did not write `CONTRIBUTIONS.md`. That file is a template the students must fill in themselves, honestly.

**What the team must do before submission:**
1. Read and understand every module. In the demo Q&A you must be able to explain the vector-clock actor scheme, sloppy
   quorum with hints, the Merkle comparison, handoff GC and the tombstone GC rule.
2. Re-run `make test` and `make chaos-suite` yourselves.
3. Deploy on your two computers, measure the network, and run the experiments in 2-computer mode. Replace or complement
   the single-machine numbers in the report.
4. Check your course's rules on AI use, and disclose this assistance in the report as required.
5. Review the code critically. An AI can produce plausible but wrong code. The chaos suite found five such bugs during
   development (`docs/design-doc.md` §5), and more may remain.
