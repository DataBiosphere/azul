<!--
This is the PR template for a blue-green promotion PR against `anvilprod1`.
-->

Linked issue: #0000


## Checklist


### Author

- [ ] `A01` PR is assigned to the author
- [ ] `A02` Status of PR is *In progress*
- [ ] `A03` Target branch is `anvilprod1`
- [ ] `A04` Name of PR branch matches `promotions/yyyy-mm-dd-anvilprod1-blue-green`
- [ ] `A05` PR is linked to the promotion issue it resolves
- [ ] `A06` Status of linked issue is *In progress*
- [ ] `A07` PR description links to linked issue
- [ ] `A08` Title of linked issue matches `Promotion yyyy-mm-dd`
- [ ] `A09` PR title starts with title of linked issue followed by ` anvilprod1`
- [ ] `A10` PR title references the linked issue
- [ ] `A11` Propagated the `upgrade`, `API`, `deploy:shared`, `deploy:gitlab`, `deploy:runner`, `backup:gitlab`, `deindex:catalogs`, `deindex:sources`, `reindex:sources`, `reindex:catalogs`, `reindex:anvilprod`, `mirror:partial` and `mirror:anvilprod` labels and associated notes from the PRs included in this promotion <sub>or none of the promoted PRs include any of these labels</sub>


### Author (reindex)

- [ ] `C01` This PR is labeled `reindex:anvilprod` <sub>or the changes introduced by it will not require reindexing of `anvilprod`</sub>
- [ ] `C02` This PR is labeled `deindex:catalogs` and its description lists the catalogs to delete in `anvilprod` <sub>or this PR does not require that, or is not labeled `reindex:anvilprod`</sub>
- [ ] `C03` This PR is labeled `deindex:sources` and its description lists the sources to deindex in `anvilprod` <sub>or this PR does not require that, or is not labeled `reindex:anvilprod`</sub>
- [ ] `C04` This PR is labeled `reindex:sources` and its description lists the sources to index in `anvilprod` <sub>or this PR does not require that, or is not labeled `reindex:anvilprod`</sub>
- [ ] `C05` This PR is labeled `reindex:catalogs` and its description lists the catalogs to index in `anvilprod` <sub>or this PR does not require that, or is not labeled `reindex:anvilprod`</sub>


### Author (mirror)

- [ ] `D01` This PR is labeled `mirror:anvilprod` <sub>or the changes introduced by it will not require mirroring of `anvilprod`</sub>
- [ ] `D02` This PR is labeled `mirror:partial` and its description documents the specific mirroring procedure for `anvilprod` <sub>or requires a full mirroring or is not labeled`mirror:anvilprod`</sub>


### Author (upgrading deployments)

- [ ] `F01` This PR is labeled `upgrade` <sub>or does not require upgrading deployments</sub>
- [ ] `F02` This PR is labeled `deploy:shared` <sub>or does not modify `docker_images.json`, and does not require deploying the `shared` component for any other reason</sub>
- [ ] `F03` This PR is labeled `deploy:gitlab` <sub>or does not require deploying the `gitlab` component</sub>
- [ ] `F04` This PR is labeled `deploy:runner` <sub>or does not require deploying the `runner` image</sub>


### Author (before every review)

- [ ] `H01` PR branch is up to date (if not, merge `anvilprod1` into PR branch to integrate upstream changes)
- [ ] `H02` PR is not a draft
- [ ] `H03` PR is awaiting requested review from system administrator
- [ ] `H04` Status of PR is *Review requested*
- [ ] `H05` PR is assigned to only the system administrator and the author


### System administrator (after approval)

- [ ] `K01` Actually approved the PR
- [ ] `K02` Decided if PR can be labeled `no sandbox`
- [ ] `K03` `N reviews` label is accurate
- [ ] `K04` Status of PR is *Approved*
- [ ] `K05` PR is assigned to only the operator and the author


### Operator

- [ ] `L01` `anvilprod2` is live and `anvilprod1` is resting
- [ ] `L02` The promotion can be finished before 5pm on Friday or the weekday before the next UCSC holiday, whichever comes first <sub>We want to avoid the cost of a second OpenSearch domain idling for more than eight hours. If the promotion has to span a weekend or holiday, it should be paused *before* S01, the push to GitLab.</sub>
- [ ] `L03` Pushed PR branch to GitHub


### Operator (deploy `.shared` and `.gitlab` components)

- [ ] `M01` Ran `_select anvilprod.shared && CI_COMMIT_REF_NAME=anvilprod1 make -C terraform/shared apply_keep_unused` <sub>or this PR is not labeled `deploy:shared`</sub>
- [ ] `M02` Ran `_select anvilprod.gitlab && python scripts/create_gitlab_snapshot.py --no-restart` (see [operator manual](../blob/develop/OPERATOR.rst#backup-gitlab-volumes) for details) <sub>or this PR is not labeled `backup:gitlab`</sub>
- [ ] `M03` Ran `_select anvilprod.gitlab && CI_COMMIT_REF_NAME=anvilprod1 make -C terraform/gitlab apply`(an error from _login_docker_gitlab is benign if the instance was stopped for backup) <sub>or this PR is not labeled `deploy:gitlab`</sub>
- [ ] `M04` Checked the items in the next section <sub>or this PR is labeled `deploy:gitlab`</sub>
- [ ] `M05` PR is assigned to only the system administrator and the author <sub>or this PR is not labeled `deploy:gitlab`</sub>


### System administrator (post-deploy of `.gitlab` component)

- [ ] `N01` Background migrations for [`anvilprod.gitlab`](https://gitlab.explore.anvilproject.org/admin/background_migrations) are complete <sub>or this PR is not labeled `deploy:gitlab`</sub>
- [ ] `N02` PR is assigned to only the operator and the author


### Operator (deploy runner image)

- [ ] `P01` Ran `_select anvilprod.gitlab && make -C terraform/gitlab/runner` <sub>or this PR is not labeled `deploy:runner`</sub>


### Operator (sandbox build)

- [ ] `Q01` Added `sandbox` label <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q02` Pushed PR branch to GitLab `anvilprod1` <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q03` Build passes in `hammerbox` deployment <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q04` Reviewed build logs for anomalies in `hammerbox` deployment <sub>or PR is labeled `no sandbox`</sub>
- [ ] `Q05` Applied upgrade instructions from UPGRADING.rst to `hammerbox` <sub>or this PR is not labeled `upgrade`, or upgrade instructions do not apply to `hammerbox`</sub>
- [ ] `Q06` In `hammerbox`, deleted the catalogs specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `deindex:catalogs`</sub>
- [ ] `Q07` In `hammerbox`, deindexed the sources specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `deindex:sources`</sub>
- [ ] `Q08` In `hammerbox`, indexed the sources specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `reindex:sources`</sub>
- [ ] `Q09` In `hammerbox`, indexed the catalogs specified in the notes <sub>or this PR is not labeled both `reindex:anvilprod` and `reindex:catalogs`</sub>
- [ ] `Q10` Started full reindex in `hammerbox` <sub>or this PR is not labeled `reindex:anvilprod`, or carries any of the labels `deindex:catalogs`, `deindex:sources`, `reindex:sources` or `reindex:catalogs`</sub>
- [ ] `Q11` Checked for failures in `hammerbox` <sub>or this PR is not labeled `reindex:anvilprod`</sub>
- [ ] `Q12` Started mirroring in `hammerbox` <sub>or this PR is not labeled `mirror:anvilprod`</sub>
- [ ] `Q13` Checked for failures in `hammerbox` <sub>or this PR is not labeled `mirror:anvilprod`</sub>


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
- [ ] `S04` Applied upgrade instructions from UPGRADING.rst to `anvilprod1` <sub>or this PR is not labeled `upgrade`, or upgrade instructions do not apply to `anvilprod1`</sub>
- [ ] `S05` Deleted PR branch from GitHub
- [ ] `S06` PR is assigned to only the operator
- [ ] `S07` Deleted PR branch from GitLab `anvilprod1`
- [ ] `S08` Status of linked issue is *Stable*
- [ ] `S09` Status of promoted<sup>1</sup> PRs is *Merged stable*
- [ ] `S10` Status of promoted<sup>1</sup> issues is *Stable*

<sup>1</sup> Promoted issues and PRs are referenced in the titles of the commits
that the promotion branch introduces to the stable branch. Prior to the
promotion, the status of promoted issues (PRs) is *Lower* (*Merged lower*).
Promoted PRs in status *Done* do not need to be moved.


### Operator (reindex)

- [ ] `T01` Ran the `early_reindex` or `reindex` job in the GitLab pipeline for this PR
- [ ] `T02` Checked for, triaged and possibly requeued messages in both fail queues in `anvilprod1`
- [ ] `T03` Emptied fail queues in `anvilprod1`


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
- [ ] `Y08` Ran `_select anvilprod.shared && make -C terraform/shared apply` <sub>or this PR is not labeled `deploy:shared`</sub>


### Operator

- [ ] `V01` PR is assigned to only the system administrator


### System administrator

- [ ] `W01` Removed unused image tags from [pycharm image on DockerHub](https://hub.docker.com/repository/docker/ucscgi/azul-pycharm/tags) <sub>or this promotion does not alter references to that image</sub>
- [ ] `W02` Removed unused image tags from [bigquery_emulator image on DockerHub](https://hub.docker.com/repository/docker/ucscgi/azul-bigquery-emulator/tags) <sub>or this promotion does not alter references to that image</sub>
- [ ] `W03` PR is assigned to no one


## Shorthand for review comments

- `L` line is too long
- `W` line wrapping is wrong
- `Q` bad quotes
- `F` other formatting problem
