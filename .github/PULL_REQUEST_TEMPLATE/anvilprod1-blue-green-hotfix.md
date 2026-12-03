<!--
This is the PR template for blue-green hotfix PRs against `anvilprod1`.
-->

Linked issue: #0000


## Checklist


### Author

- [ ] `A01` PR is assigned to the author
- [ ] `A02` Status of PR is *In progress*
- [ ] `A03` Target branch is `anvilprod1`
- [ ] `A04` Name of PR branch matches `hotfixes/<GitHub handle of author>/<issue#>-<slug>-anvilprod1-blue-green`
- [ ] `A05` PR is linked to the issue it hotfixes
- [ ] `A06` Status of linked issue is *In progress*
- [ ] `A07` PR description links to linked issue
- [ ] `A08` PR title is `Hotfix anvilprod1: ` followed by title of linked issue
- [ ] `A09` PR title references the linked issue


### Author (hotfixes)

- [ ] `G01` Added `h` tag to commit title <sub>or this PR does not include a temporary hotfix</sub>
- [ ] `G02` Added `H` tag to commit title <sub>or this PR does not include a permanent hotfix</sub>
- [ ] `G03` Added `hotfix` label to PR
- [ ] `G04` This PR is labeled `partial` <sub>or represents a permanent hotfix</sub>
- [ ] `G05` PR carries all applicable `reindex:…` , `mirror:…` and `deploy:…` labels of the preceding incomplete promotion or hotfix PR
- [ ] `G06` PR description contains all applicable notes from the preceding incomplete promotion or hotfix PR


### Author (before every review)

- [ ] `H01` Rebased PR branch on `anvilprod1`, squashed fixups from prior reviews
- [ ] `H02` Ran `make requirements_update` <sub>or this PR does not modify `pyproject.toml`</sub>
- [ ] `H03` Added `R` tag to commit title <sub>or this PR does not modify `uv.lock`</sub>
- [ ] `H04` This PR is labeled `reqs` <sub>or does not modify `uv.lock`</sub>
- [ ] `H05` PR is not a draft
- [ ] `H06` PR is awaiting requested review from system administrator
- [ ] `H07` Status of PR is *Review requested*
- [ ] `H08` PR is assigned to only the system administrator and the author


### System administrator (after approval)

- [ ] `K01` Actually approved the PR
- [ ] `K02` Decided if PR can be labeled `no sandbox`
- [ ] `K03` A comment to this PR details the completed security design review
- [ ] `K04` PR title is appropriate as title of merge commit
- [ ] `K05` `N reviews` label is accurate
- [ ] `K06` Status of PR is *Approved*
- [ ] `K07` PR is assigned to only the operator and the author


### Operator

- [ ] `L01` `anvilprod2` is live and `anvilprod1` is resting
- [ ] `L02` The hotfix can be finished before 5pm on Friday or the weekday before the next UCSC holiday, whichever comes first <sub>We want to avoid the cost of a second OpenSearch domain idling for more than eight hours. If the hotfix has to span a weekend or holiday, it should be paused *before* S01, the push to GitLab.</sub>
- [ ] `L03` Squashed PR branch and rebased onto `anvilprod1`
- [ ] `L04` Sanity-checked history
- [ ] `L05` Pushed PR branch to GitHub


### Operator (sandbox build)

- [ ] `Q01` Added `sandbox` label <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q02` Pushed PR branch to GitLab `anvilprod1` <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q03` Build passes in `hammerbox` deployment <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q04` Reviewed build logs for anomalies in `hammerbox` deployment <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q05` In `hammerbox`, deleted the catalogs specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `deindex:catalogs`</sub>
- [ ] `Q06` In `hammerbox`, deindexed the sources specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `deindex:sources`</sub>
- [ ] `Q07` In `hammerbox`, indexed the sources specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `reindex:sources`</sub>
- [ ] `Q08` In `hammerbox`, indexed the catalogs specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `reindex:catalogs`</sub>
- [ ] `Q09` Started full reindex in `hammerbox` <sub>or this PR is not labeled `reindex:anvilprod`, or carries any of the labels `deindex:catalogs`, `deindex:sources`, `reindex:sources` or `reindex:catalogs`</sub>
- [ ] `Q10` Checked for failures in `hammerbox` <sub>or this PR is not labeled `reindex:anvilprod`</sub>
- [ ] `Q11` Started mirroring in `hammerbox` <sub>or this PR is not labeled `mirror:anvilprod`</sub>
- [ ] `Q12` Checked for failures in `hammerbox` <sub>or this PR is not labeled `mirror:anvilprod`</sub>


### Operator (merge the branch)

- [ ] `R01` All status checks passed and the PR is mergeable
- [ ] `R02` The title of the merge commit starts with the title of this PR
- [ ] `R03` Added PR # reference to merge commit title
- [ ] `R04` Collected commit title tags in merge commit title <sub>but excluded any `p` tags</sub>
- [ ] `R05` Pushed merge commit to GitHub
- [ ] `R06` Status of PR is *Merged stable*


### Operator (main build)

- [ ] `S01` Pushed merge commit to GitLab `anvilprod1`
- [ ] `S02` Build passes on GitLab `anvilprod1`
- [ ] `S03` Reviewed build logs for anomalies on GitLab `anvilprod1`
- [ ] `S04` Deleted PR branch from GitHub
- [ ] `S05` PR is assigned to only the operator
- [ ] `S06` Deleted PR branch from GitLab `anvilprod1`
- [ ] `S07` The status of each linked issue is *Stable*


### Operator (reindex)

- [ ] `T01` Ran the `early_reindex` or `reindex` job in the GitLab pipeline for this PR
- [ ] `T02` Checked for, triaged and possibly requeued messages in both fail queues in `anvilprod1`
- [ ] `T03` Emptied fail queues in `anvilprod1`
- [ ] `T04` Created backport PR and linked to it in a comment on this PR


### Operator (mirroring)

- [ ] `U01` Started mirroring in `anvilprod1` <sub>or this PR is not labelled `mirror:anvilprod`</sub>
- [ ] `U02` Checked for, triaged and possibly requeued messages in mirror fail queue in `anvilprod1` <sub>or this PR is not labelled `mirror:anvilprod`</sub>
- [ ] `U03` Emptied mirror fail queue in `anvilprod1` <sub>or this PR is not labelled `mirror:anvilprod`</sub>


### Operator (go live)

- [ ] `X01` Ran the `go_live` job in the GitLab pipeline for this PR, and it succeeded
- [ ] `X02` Ran the `deploy_browser` job in the GitLab pipeline for this PR, and it succeeded
- [ ] `X03` Restarted the Data Browser pipeline for the [ucsc/anvil/anvilprod branch](https://gitlab.explore.anvilproject.org/ucsc/data-browser/-/pipelines/new?ref=ucsc%2Fanvil%2Fanvilprod) on GitLab, and it succeeded


### Operator (QC period and rest)

To roll back during the QC period, run the `go_live` and `deploy_browser` jobs
in the latest GitLab pipeline for `anvilprod2`.

- [ ] `Y01` Responses to requests made at the floating names carry `X-Azul-Deployment: anvilprod1`
- [ ] `Y02` No alarm fired, the alarm for `5xx` responses in particular
- [ ] `Y03` The Data Browser works, for its default catalog and its main pages
- [ ] `Y04` Manifests in the common formats can be generated through the floating names
- [ ] `Y05` For catalogs that this PR does not change, the responses to `/index/summary` at the canonical names of `anvilprod1` and `anvilprod2` match
- [ ] `Y06` At least one hour has passed since the `go_live` job succeeded
- [ ] `Y07` Ran the `rest` job in the latest GitLab pipeline for `anvilprod2`, no later than one day after the `go_live` job, and it succeeded


### Operator

- [ ] `V01` PR is assigned to no one


## Shorthand for review comments

- `L` line is too long
- `W` line wrapping is wrong
- `Q` bad quotes
- `F` other formatting problem
