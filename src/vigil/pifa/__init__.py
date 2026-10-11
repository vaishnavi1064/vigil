"""Pipeline-induced faults in anomaly detection (PIFA).

The research track asking how stream-processing faults -- duplicates, late and out-of-order
events, incomplete windows -- change what an anomaly detector reports, and whether
completeness-aware scoring (`vigil.caas`) does better than the standard fixes. Library code
lives here so it can be tested like the rest of the platform; configs, runners and SLURM
scripts live in `experiments/pifa/`.

Nothing in this package changes the platform's default behaviour. Every fault, every
weakened guarantee and every alternative scorer is opt-in, and exactly-once remains the
default delivery mode.
"""
