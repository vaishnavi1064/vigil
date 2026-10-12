"""Completeness-aware anomaly scoring (CAAS).

A detector-agnostic wrapper with three independently switchable components, each acting only
on live-available pipeline-state signals (`vigil.pifa.signals`):

  1. **provisional alerts with confirm/retract** -- an alert on a window the signals call
     incomplete or duplicate-suspect is raised as *provisional*, and confirmed or retracted
     when late readings complete the window or its revision horizon runs out. The idea is the
     early / on-time / late triggers of the Dataflow model (Akidau et al., VLDB 2015) applied
     to alerting; it is cited, not claimed.
  2. **completeness-adaptive thresholds** -- the alert threshold is scaled up by an
     uncertainty term built from the window's completeness and its duplicate and late counts,
     so a large deviation still fires on an incomplete window and a small one does not.
  3. **detector-state protection** -- an incomplete or duplicate-suspect window does not update
     the detector's state (a rolling reference, a sequence context); its reconciled version
     does, once late readings complete it, with known repeats removed.

`vigil.caas.scoring` runs component 3 while scoring, because it changes scores;
`vigil.caas.alerts` runs components 1 and 2 over the scored versions, because they change
only which alerts are raised and when. With all three off, CAAS is the reader-side windowing
baseline exactly, which the tests assert.
"""
