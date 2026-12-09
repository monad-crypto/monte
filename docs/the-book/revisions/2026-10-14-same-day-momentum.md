# Same-day momentum match

Written before `same_day_momentum.py` is run. This is the joint check named after the separate same-day and prior-minute checks. It does not replace those outputs.

## Specification

Use the frozen four-parameter cohort, the frozen rig list, and, for the third sample, rigs re-derived on the holdout's first half of all ETH-quoted launches. Eligibility, covariates, caliper, and outcome match `momentum_caliper` in `risk_revision.py`, with controls restricted to the treated launch's UTC day.

At the timestamp of the first rig add, both charts are ungraduated and have at least three non-creator, non-rig buyers. Controls have no rig add yet. Covariates, measured strictly before that timestamp, are curve-flow progress, log buyer count, log creator spending, the change in progress over the prior 60 seconds, and log gross curve-buy ETH over that same 60 seconds. For an add younger than 60 seconds the prior window starts at launch, as in the existing momentum check. A pair must lie within 0.5 control standard deviations on each covariate. Standard deviations are computed on that day's eligible controls. The outcome is graduation by launch plus 24 hours.

The prespecified full-minute cut repeats the match only for adds at age of at least 60 seconds. Both cuts are reported. Neither is chosen after seeing the other.

Intervals are the existing creator-cluster bootstrap and the connected-component bootstrap, 10,000 draws. A gap is detected in a sample only if its interval lies above zero. Existing result files are not overwritten.
