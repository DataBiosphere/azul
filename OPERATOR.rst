.. contents::

Getting started as operator
---------------------------

* Read the entire document

* It is **strongly recommended** that you install `SmartGit`_

.. _SmartGit: https://www.syntevo.com/smartgit/download/

* Ask the lead via Slack to:

  - add you to the ``Azul Operators`` GitHub group on DataBiosphere

  - give you Maintainer access to the GitLab ``dev``, ``anvildev``,
    ``anvilprod`` and ``prod`` instances

  - assign to you the ``Editor`` role on the Google Cloud
    projects ``platform-hca-prod`` and ``platform-anvil-prod``

  - remove the ``Editor`` role in those projects from the previous operator

* Email an organisation administrator (cluster-admin@soe.ucsc.edu,
  cc'ing the PM and the system administrator), requesting to:

  - grant you developer access to AWS accounts ``platform-hca-prod`` and ``platform-anvil-prod``

  - revoke that access from the previous operator (mention them by name)

* Confirm access to GitLab:

  #. Add your SSH key to your user account on GitLab under the "Settings/SSH
     Keys" panel

  #. Confirm SSH access to the GitLab instance::

         ssh -T git@ssh.gitlab.dev.singlecell.gi.ucsc.edu
         Welcome to GitLab, @amarjandu!

  #. Add the GitLab instances to the local working copy's ``.git/config`` file
     using::

         [remote "gitlab.dev"]
             url = git@ssh.gitlab.dev.singlecell.gi.ucsc.edu:ucsc/azul.git
             fetch = +refs/heads/*:refs/remotes/gitlab.dev/*
         [remote "gitlab.tempdev"]
             url = git@ssh.gitlab.temp.gi.ucsc.edu:ucsc/azul.git
             fetch = +refs/heads/*:refs/remotes/gitlab.tempdev/*
         [remote "gitlab.anvildev"]
             url = git@ssh.gitlab.anvil.gi.ucsc.edu:ucsc/azul.git
             fetch = +refs/heads/*:refs/remotes/gitlab.anvildev/*
         [remote "gitlab.anvilprod"]
             url = git@ssh.gitlab.explore.anvilproject.org:ucsc/azul.git
             fetch = +refs/heads/*:refs/remotes/gitlab.anvilprod/*
         [remote "gitlab.prod"]
             url = git@ssh.gitlab.azul.data.humancellatlas.org:ucsc/azul.git
             fetch = +refs/heads/*:refs/remotes/gitlab.prod/*

     Each remote is named after the deployment whose GitLab instance it refers
     to, matching the names used in ``README.md`` and in the PR checklists. The
     ``tempdev`` deployment is often in hibernation, in which case its remote
     won't resolve to a running instance.

  #. Confirm access to fetch branches::

         git fetch -v gitlab.dev
         From ssh.gitlab.dev.singlecell.gi.ucsc.edu:ucsc/azul
         = [up to date]        develop                    -> gitlab.dev/develop
         = [up to date]        issues/amar/2653-es-2-slow -> gitlab.dev/issues/amar/2653-es-2-slow`

* Standardize remote repository names. If the name of the remote repository on
  GitHub is set to ``origin`` rename the remote repository to ``github``. Run::

    git remote rename origin github

Operator jobs
-------------

First order of business: add a calendar event for the next scheduled operator
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

As soon as your shift begins and before performing any other actions as an
operator create the following Google Calendar event in the `Team Boardwalk
calendar`_.

Create an all-day calendar event for the two weeks after your current stint,
using the title ``Azul Operator: <name>`` with the name of the operator who will
be serving next.

If you are aware of any schedule irregularities, such as one operator performing
more than one consecutive stints, create events for those as well.

.. _`Team Boardwalk calendar`: https://calendar.google.com/calendar/u/0/r?cid=dWNzYy5lZHVfMDRuZ3J1NXQzNDB0aWd0cW5qYWQ5Nm5jOWtAZ3JvdXAuY2FsZW5kYXIuZ29vZ2xlLmNvbQ

Apply Amazon OpenSearch Service updates
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Every two weeks, an issue labeled ``operator`` and titled *Apply Amazon
OpenSearch software updates* is created automatically from the `issue
template`_ of the same name. That issue lists a checklist item for each
OpenSearch domain and drives the process described below. Note that service
software updates are distinct from updates to the upstream version of
OpenSearch (a fork of ElasticSearch) used by an AWS OpenSearch domain. While
the latter are discretional and applied via a change to TerraForm
configuration, some of the former are mandatory.

Unless we intervene, AWS will automatically force the installation of any update
about which we receive a ``High`` severity notification, typically two weeks
after the notification was sent. Read `Amazon notification severities`_ for more
information.  The operator must prevent the automatic installation of such
updates. It would be disastrous if an update were to be applied during a reindex
in ``prod``. Instead, the operator must apply the update manually, as soon as
possible, and well before Amazon would apply it automatically.

Pending updates are announced in the *Notifications* pane of the *Amazon
OpenSearch Service Console*, as notifications with subject ``Service Software
Update``, in both the ``prod`` and ``dev`` AWS accounts.

To update an OpenSearch domain, select it in the Amazon OpenSearch Service
console. Under *General information*, the *Service software version* should
have an *Update available* hyperlink. Click on it and follow the subsequent
instructions. Note that, somewhat counterintuitively, main deployments are
updated before their respective ``sandbox``, and that team members need to be
notified about any disruptions to their personal deployments, say, when the
``sandbox`` domain is being updated.

Once the upgrade process is completed for the ``dev`` or ``prod`` OpenSearch
domain, perform a smoke test using the respective Data Browser instance.

.. _`issue template`: ./.github/ISSUE_TEMPLATE/opensearch_updates.md
.. _`Amazon notification severities`: https://docs.aws.amazon.com/opensearch-service/latest/developerguide/managedomains-notifications.html#managedomains-notifications-severities

Review counts
^^^^^^^^^^^^^

When verifying accuracy of the ``review count`` label, search for the string
``hannes-ucsc requested`` on the PR page. Make sure to check for comments that
indicate if a review count was not bumped.

Testing a PR in the ``sandbox``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The operator sets ``sandbox`` label on a PR before pushing the PR branch to
GitLab. If the resulting sandbox build passes, the PR is merged and the label
stays on. If the build fails, the label is removed. Only one un-merged PR should
have the label.

If the tests fail while running a sandbox PR, an operator should do minor
failure triage as described below.

Triaging ``sandbox`` failures
"""""""""""""""""""""""""""""

* If the PR fails because of out-of-date requirements on a PR with the ``[R]``
  tag the operator should rerun ``make requirements_update``, `committing the
  changes separately`_ with a title like ``[R] Update requirements``. It is not
  necessary to re-request a review after doing so.

* For integration test failures, check if the PR has the ``reindex`` tag. If so,
  running an early reindex may resolve the failure.

* Determine if the failure could have been caused by the changes in the PR. If
  so, there is no need to open up a new ticket. Bounce the PR back to the "In
  progress" column and notify the author of the failure. Ideally provide a link.

* All other build failures need to be tracked in tickets. If there is an
  existing ticket, comment on it with a link to the failed job and move the
  ticket to Triage. If there is no existing ticket resembling the failed build,
  create a new one, with a link to the failed build, a transcript of any
  relevant error messages and stack traces from the build output, and any
  relevant log entries from CloudWatch.

Triaging GitLab build failures on ``dev`` and ``prod``
""""""""""""""""""""""""""""""""""""""""""""""""""""""

If a GitLab build fails on a main deployment, the operator must evaluate the
impact of that failure. This evaluation should include visiting the Data Browser
to verify it isn't broken.

To restore the deployment to a known working state, the operator should rerun
the deploy job of previous passing pipeline for that deployment. This can be
done without pushing anything and only takes a couple of minutes. The branch for
that deployment must then be reverted to the previously passing commit.

.. _committing the changes separately: https://github.com/DataBiosphere/azul/issues/2899#issuecomment-804508017

Reindexing
^^^^^^^^^^

During reindexing, watch the OpenSearch domain for unassigned shards, using the
AWS console. The ``azul-prod`` CloudWatch dashboard has a graph for the shard
count. It is OK to have unassigned shards for a while but if the same
unassigned shards persist for over an hour, they are probably permanently
unassigned. Follow the procedure outlined in `this AWS support article`_, using
either Kibana or Cerebro. Cerebro has a dedicated form field for the index
setting referenced in that article. In the past, unassigned shards have been
caused by AWS attempting to make snapshots of the indices that are currently
being written to under high load during reindexing. Make sure that
*Automated Snapshots Enabled* under *Snapshot* on the *Cluster configuration*
tab of the OpenSearch domain page in the AWS console is shown as *No*. If this
check fails, file a support ticket with AWS urgently requesting snapshots to be
disabled.

.. _this AWS support article: https://aws.amazon.com/premiumsupport/knowledge-center/opensearch-in-memory-shard-lock/

After every reindex, the operator must check the queues, using ``python
scripts/manage_queues.py list`` to ensure that the work and fail queues are
empty. If there are failed messages, perform the following steps.

1) Use the same script to dump those messages, one JSONL file per fail queue,
   using ``--delete`` to simultaneously remove them from the queue.

2) Triage the failures and decide if a code change is required before attempting
   to reprocess the failed messages again. Discuss the remedy with the system
   administrator.

3) Feed each of those files back into the corresponding work queue. Use the
   retry queue only if it is evident that a majority of the messages need the
   increased memory and the longer timeout of the retry lambda. When there are
   failed tallies *and* failed notifications, feed the tallies first, as they
   are downstream from notifications.

This may cause the previously failed messages to succeed. Repeat this procedure
until the set of failed messages stabilizes, i.e., the fail queues are empty or
no previously failed message succeeded.

By default the script refuses to dump a queue while any work queue holds
messages, because the lambdas reading work queues could produce more messages in
the queue being dumped, risking an incomplete dump. After a reindex those queues
are usually empty. If they are not, pass ``--safe`` to disable the lambdas for
the duration of the dump. This is the only way to dump a busy deployment
completely. Alternatively, you could use ``--unsafe`` to force a dump that is
probably incomplete. Note that ``--unsafe`` is refused in combination with
``--delete``, which would leave the messages split between a file that is
known to be incomplete and the queue that still holds the rest.

Dumping to a file that already exists is refused as well, so every repetition of
this procedure needs either a new value for the destination file parameter or
``--append``. You could also use ``--overwrite`` if you are sure the messages in
the existing file can be discarded if, say, the file was created without
``--delete``.

When feeding a queue, the script records its progress in a ``.progress`` file
alongside the input file, and skips those messages when it is run again, say,
after an interruption. Remove that file to feed the dump from the beginning
instead.

The script refuses to feed to a queue that is not compatible with the messages
being fed. Tallies cannot be fed into a notifications queue or vice versa. It
also refuses to feed a dump taken from another deployment, unless ``--foreign``
is used to explicitly override that safety check.

Reindexing a specific catalog or sources in GitLab
""""""""""""""""""""""""""""""""""""""""""""""""""

From the GitLab web app, select the ``reindex`` or ``early_reindex`` job for
the pipeline that needs reindexing of a specific catalog. From there, you
should see an option for defining the key and value of additional variables to
parameterize the job with.

To specify a catalog to be reindexed, set ``Key`` to ``azul_current_catalog``
and ``Value`` to the name of the catalog, for example, ``dcp3``. To specify the
sources to be reindexed, set ``Key`` to ``azul_current_sources`` and
``Value`` to a space-separated list of sources globs, e.g.
``*:hca_dev_* *:lungmap_dev_*``. Check the inputs you just
made. Start the ``reindex`` job by clicking on ``Run job``. Wait until the job
has completed.

Repeat these steps to reindex any additional catalogs.


Updating the AMI for GitLab instances
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

As part of the upgrades isssue, operators must check for updates to the AMI for
the root volume of the EC2 instance running GitLab. We use a hardened — to the
requirements of the CIS Hardened Image Level 1 on Amazon Linux 2023. The license
to use the AMI for an EC2 instance is sold by CIS as a subscription on the AWS
Marketplace:

https://aws.amazon.com/marketplace/pp/prodview-fqqp6ebucarnm

The license costs $0.024 per instance/hour. Every AWS account must subscribe
separately.

There are ways to dynamically determine the latest AMI released by CIS under the
subscription but in the spirit of reproducible builds, we would rather pin the
AMI ID and adopt updates at our own discretion to avoid unexpected failures.

Note that the AMI versioning scheme (e.g., ``v01``, ``v11``) indicates the month
of release, and is not a monotonically increasing value.

To obtain the latest compatible AMI ID, select the desired ``….gitlab``
component, say, ``_select dev.gitlab`` and run

::

    aws ec2 describe-images \
            --owners aws-marketplace \
            --filters="Name=name,Values=*prod-fvm47vekg24oc*" \
        | jq -r '.Images[] | .CreationDate+"\t"+.ImageId+"\t"+.Name' \
        | sort \
        | tail -1

This prints the date, ID and name of the latest CIS-hardened AMI. Update the
``ami_id`` variable in ``terraform/gitlab/gitlab.tf.json.template.py`` to refer
to the AMI ID. Update the image name in the comment right above the variable so
that we know which semantic product version the AMI represents. AMIs are
specific to a region so the variable holds a dictionary with one entry per
region. If there are ``….gitlab`` components in more than one AWS region (which
is uncommon), you need to select at least one ``….gitlab`` component in each of
these regions, rerun the command above for each such component, and add or
update the ``ami_id`` entry for the respective region. Instead of selecting a
``….gitlab`` component, you can just specify the region of the component using
the ``--region`` option to ``aws ec2 describe-images``.

Updating software packages via release version upgrade in AL2023 instances
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Amazon Linux 2023 uses deterministic versioning, so package updates require
upgrading to a specific release version rather than using the default already
hard-coded in the AMI. Otherwise, packages would never be updated. To obtain the
Amazon Linux 2023 release version, SSH into the GitLab instance, say,
``anvildev.gitlab``, and run::

    sudo dnf check-release-update

This prints the list of available AL2023 releases. Note that the most recent
release is listed last. Each entry shows the release version string and the
command to apply it. Copy the version string (e.g., ``2023.10.20260302``) from
the last entry in the command's output and update the ``AL2023_release``
variable in ``terraform/gitlab/gitlab.tf.json.template.py``.

Upgrading GitLab & ClamAV
^^^^^^^^^^^^^^^^^^^^^^^^^

Operators check for updates to the Docker images for GitLab and ClamAV as part
of the biweekly upgrade process, and whenever a GitLab security releases
requires it. An email notification is sent to ``azul-group@ucsc.edu`` when a
GitLab security release is available. Discuss with the lead the **Table of
Fixes** referenced in the release blog post to determine the urgency of the
update. When updating the GitLab version, either as part of the regular update
or when necessary, check if there are applicable updates to the `GitLab runner
image`_ as well. Use the latest runner image whose major and minor version match
that of the GitLab image. When upgrading across multiple GitLab versions, follow
the prescribed GitLab `upgrade path`_. You will likely only be able to perform
a step on that path per biweekly upgrade PR.

.. _upgrade path: https://docs.gitlab.com/ee/update/index.html#upgrade-paths

Before upgrading the GitLab version, create a backup of the GitLab volume. See
`Backup GitLab volumes`_ for help.

Upgrade direct Python dependencies
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Run ``uv tree --outdated --depth 1`` to identify the packages that are
candidates for an upgrade. It lists the direct dependencies, those declared in
``pyproject.toml``, and annotates each one for which a more recent release
exists with the version of that release. Omitting ``--depth 1`` includes the
transitive dependencies, but note that the release it reports for one of those
may not actually be installable, because another package restricts the range of
versions that dependency is allowed to occupy. When updating:

- Update to the latest mature release (a release with a high patch number or
  where the most recent patch release is at least a couple of months old) and go
  backward if problems occur.

- Document each of these problems with a dedicated FIXME, with its respective
  ticket & reference, when non-trivial code base changes are necessary due to a
  package version upgrade.

- Reference the GitHub link in a comment beside the conflictive package.

- If updating a package causes a trivial change or a dismissable warning when
  including a FIXME (e.g., deprecation warnings), it should be done on its own
  commit, to easily identify the dependencies forcing the change and the given
  resolution.

``uv tree --outdated`` reports only the most recent release, which is not
enough to judge whether that release is mature. For the release history of a
package, including the date of each release, consult its page on PyPI, under
*Release history*.

Upgrading a dependency means editing its pin in ``pyproject.toml``, running
``make requirements_update`` to update the lock file, and ``make requirements``
to install the result.

As always, each of the committed changes should be tested, and should
independently succeed all feature branch checks in GitHub, etc. Perform the
following for smoke-testing basic operations and functions:

 #. Recreate the project's virtualenv from scratch, run the ``requirements``
    target, run the ``envhook`` target and end with ``requirements_update``.

 #. Run the ``test``, and ``deploy`` targets in personal deployment (or via
    sandbox) and then run the integration test.

Increase GitLab data volume size
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When the CloudWatch alarm for high disk usage on the GitLab data volume goes
off, you must attach a new, larger volume to the instance. Run the command below
to create both a snapshot of the current data volume and a new data volume with
the specified size restored from that snapshot.

Discuss the desired new size with the system administrator before running the
command::

    python scripts/create_gitlab_snapshot.py --new-size [new_size]

When this command finishes, it will leave the instance in a stopped state. Take
note of the command logged by the script. You'll use it to delete the old data
volume after confirming that GitLab is up and running with the new volume
attached.

Next, deploy the ``gitlab`` TF component in order to attach the new data volume.
The only resource with changes in the resulting plan should be
``aws_instance.gitlab``. Once the ``gitlab`` TF component has been deployed,
start the GitLab instance again by running::

    python scripts/create_gitlab_snapshot.py --start-only

Finally, SSH into the instance to complete the setup of new data volume. Use the
``df`` command to confirm the size and mount point of the device, and
``resize2fs`` to grow the size of the mounted file system so that it matches
that of the volume. Run::

    df | grep /mnt/gitlab # Verify the name of the mounted device (e.g. /dev/nvme1n1) and note the available size
    sudo resize2fs <device_name> # Match the device name emitted by the previous command
    df # Verify the new available size is larger

The output of the last ``df`` command should inform of the success of these
operations. A larger available size compared to the first run indicates that
the resizing operation was successful. You can now delete the old data volume by
running the deletion command you noted earlier.

Backup GitLab volumes
^^^^^^^^^^^^^^^^^^^^^

Use the ``create_gitlab_snapshot.py`` script to back up the EBS data volume
attached to each of our GitLab instances. The script will stop the instance,
create a snapshot of the GitLab EBS volume, tag the snapshot and finally restart
the instance::

	python scripts/create_gitlab_snapshot.py

For GitLab or ClamAV updates, use the ``--no-restart`` flag in order to leave
the instance stopped after the snapshot has been created. There is no point in
starting the instance only to have the update terminate it again.

Prune GitLab volume backups
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use the ``prune_gitlab_snapshots.py`` script to delete old snapshots of the
GitLab data volume. Without arguments, the script only lists the snapshots it
would keep and those it would delete. Use the ``--delete`` flag to actually
delete them::

	python scripts/prune_gitlab_snapshots.py --delete

The docstring of that script describes which snapshots are kept.

Updating the Swagger UI
^^^^^^^^^^^^^^^^^^^^^^^

Operators should regularly check for available updates to the Swagger UI. The
current version used by Azul is hardcoded in ``scripts/update_swagger.py``. The
latest upstream version is available as the `latest release tag`_.

Scheduled upgrade PR's should only include minor and hotfix updates to the
Swagger UI. If a new major version is available, open a new issue instead. To
perform the update, edit the ``tag`` variable in the ``update_swagger`` script
and run it. The script copies the files from the `dist directory`_, but at the
specified version, which may be different on the master `branch`, which the link
points to.

.. _latest release tag: https://github.com/swagger-api/swagger-ui/releases/latest

.. _dist directory: https://github.com/swagger-api/swagger-ui/tree/master/dist

If, after running the script, there are nontrivial changes to the
``swagger-initializer.js`` or ``oauth2-redirect.html`` files, cancel the update
and open a new issue instead. You may need to try updating to an older,
intermediate version. Forward trivial changes to those two files to their
respective Mustache template copies, and commit the changes to the script and
all modified files in the ``swagger/`` directory. The commit message must
include the new tag, as well as a link to the upstream source in the commit
body, e.g.::

    Update Swagger UI to v<release version> (#issue-number)

    https://github.com/swagger-api/swagger-ui/tree/v<release version>/dist


Export AWS Inspector findings
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

#. ``_select anvilprod``

#. Run ``python scripts/export_inspector_findings.py`` to generate a CSV file

#. Open the `Anvilprod Inspector Findings spreadsheet`_

#. Select ``File`` > ``Import`` to import the generated CSV, and on the ``Import
   file`` dialog use these options:

    - Import location: Insert new sheet(s)

    - Convert text to numbers, dates, and formulas: Checked

#. Rename the new tab using ``YYYY-MM-DD`` with the date of the upgrade issue,
   and move it to the front of the stack

#. Apply visual formatting (e.g. column width) to the sheet using a previous
   sheet as a guide

.. _Anvilprod Inspector Findings spreadsheet: https://docs.google.com/spreadsheets/d/1RWF7g5wRKWPGovLw4jpJGX_XMi8aWLXLOvvE5rxqgH8/edit#gid=1657352747

Adding snapshots to lower deployments
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When adding a new snapshot to ``dev`` or ``anvildev``, the operator should also
add the snapshot to ``sandbox`` or ``anvilbox``, respectively.

The ``post_deploy_tdr.py`` script will fail if the computed common prefix
contains an unacceptable number of subgraphs. If the script reports that the
common prefix is too long, truncate it by 1 character. If it's too short, append
1 arbitrary hexadecimal character. Pass the updated prefix as a keyword argument
to the ``mksrc`` function for the affected source(s), including a partition
prefix length of 1. Then refresh the environment and re-attempt the deployment.

Adding snapshots to stable deployments
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

We decide on a case-by-case basis whether PRs which update or add new snapshots
to a stable deployment should be filed against that deployment's branch instead
of ``develop``. When deciding whether to perform snapshot changes directly or to
include them in a routine promotion, the system admin considers the scope of
changes to be promoted. It would be a mistake to promote large changes in
combination with snapshots because that would make it difficult to diagnose
whether indexing failures are caused by the changes or the snapshots.

Removing catalogs from stable deployments and setting a new default
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

As with snapshots, we decide on a case-by-case basis whether PRs which remove
catalogs or set a new default for a stable deployment should be filed against
that deployment's branch instead of ``develop``.

When setting a new default catalog in a stable deployment, the operator shall
also delete the old default catalog, as well as the integration test catalog
belonging to it, unless the ticket explicitly specifies not to delete them. An
integration test catalog is named after the catalog it corresponds to, with an
``-it`` suffix. To delete a catalog, run::

    python scripts/reindex.py --delete --catalogs <name>

Add a note to the PR naming those catalogs, and label the PR
``deindex:catalogs`` together with the label for the deployment,
``reindex:prod`` or ``reindex:anvilprod``. The note takes effect only under
both labels: every template requires it under them (``C06`` in the default
template, ``C02`` in the promotion ones) and gates the operator's deletion item
(``T01``) on them. Without another modifier, such as ``reindex:sources``, the
label ``deindex:catalogs`` also keeps the label for the deployment from calling
for a full reindex. The templates for the blue-green procedure have no deletion
item, because the instance that wakes for it doesn't index the deleted catalogs
in the first place. If the PR targets ``develop``, the labels and the note must
also reach the promotion PR that carries it to that stable deployment (``V01``
in the default template, ``A11`` in the promotion ones).

Promoting to stable deployments
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Promotions should happen weekly on Wednesdays, at 3pm. We promote earlier in the
week in order to triage any potential issues during reindexing. We promote at
3pm to give a cushion of time in case anything goes wrong.

Both stable deployments are promoted on the same date, under one issue, but each
with its own branch, PR and template. The steps below name ``prod``; for
``anvilprod`` they apply in kind, with the `anvilprod promotion PR template`_ in
place of the `promotion PR template`_.

To do a promotion:

#. Decide together with the lead up to which commit to promote. This commit will
   be the HEAD of the promotion branch.

#. Create a new GitHub issue for the promotion.

#. Make sure your ``prod`` branch is up to date with the remote.

#. Create the promotion branch at the commit chosen above.

#. File a PR on GitHub from the promotion branch, using the `promotion PR
   template`_, and follow that template's checklist from there on. The checklist
   prescribes the title of the issue, the name of the branch, the reviewer, the
   contents of the merge commit title and the order in which the merge commit is
   pushed.

#. Once the PR is approved, announce in the `#team-boardwalk Slack channel`_
   that you plan to promote.

Never rebase a promotion branch, and never push one to GitLab. Of the promotion,
only the merge commit on the stable branch is pushed to GitLab.

.. _promotion PR template: /.github/PULL_REQUEST_TEMPLATE/prod-promotion.md
.. _anvilprod promotion PR template: /.github/PULL_REQUEST_TEMPLATE/anvilprod-promotion.md

Backporting from stable deployments to ``develop``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The steps below name ``prod``; backporting from ``anvilprod`` works the same.

For each stable deployment there should only ever be one open backport PR
against ``develop``. If more commits accumulate on that deployment's branch,
waiting to be backported, close the existing backport PR first. The new PR will
include the changes from the old one.

#. Make a branch from ``prod`` at the most recent commit being backported. Name
   the branch following this pattern::

       backports/<7-digit SHA1 of most recent backported commit>

#. Open a PR from your branch, targeting ``develop``. The PR title should be

   ::

       Backport: <7-digit SHA1 of most recent backported commit> (#<Issue number(s)>, PR #<PR number>)

   Repeat this pattern for each of the older backported commits, if there are
   any. An example commit title would be

   ::

       Backport: 32c55d7 (#3383, PR #3384) and d574f91 (#3327, PR #3328)

   Be sure to use the PR template for backports by appending
   ``&template=backport.md`` to the URL in your browser's address bar.

#. Request the review and set the assignees as prescribed by that template's
   checklist.

#. Perform the merge::

       git merge prod --no-ff

#. Push the merge commit to ``develop``. It is normal for the branch history to
   look very ugly following the merge.

.. _#team-boardwalk Slack channel: https://ucsc-gi.slack.com/archives/C705Y6G9Z


Deploying the Data Browser
^^^^^^^^^^^^^^^^^^^^^^^^^^

The Data Browser is deployed in two steps. The first step is building the
``ucsc/data-browser`` project on GitLab. This is initiated by pushing a branch
whose name matches ``ucsc/*/*`` to one of our GitLab instances. The resulting
pipeline produces a tarball stored in the package registry on that GitLab
instance. The second step is running the ``deploy_browser`` job of the
``ucsc/azul`` project pipeline on that same instance. This job creates or
updates the necessary cloud infrastructure (CloudFront, S3, ACM, Route 53),
downloads the tarball from the package registry and unpacks that tarball to the
S3 bucket backing the Data Browser's CloudFront distribution.

Typically, CC requests the deployment of a Data Browser instance on Slack,
specifying the commit (tag or sha1) they wish to be deployed. After the
system administrator approves that request, the operator pushes the specified tag
(if a tag was specified) to the GitLab instance for the Azul ``{deployment}``
that backs the Data Browser instance to be deployed. Then the specified tag (or
commit, if no tag was specified) is merged into one of the
``ucsc/{atlas}/{deployment}`` branches. That branch is then is pushed to the
``DataBiosphere/data-browser`` project on GitHub, and the ``ucsc/data-browser``
project on GitLab (same instance as above). For the merge commit title,
SmartGit's default can be used, as long as the title reflects the commit (tag or
sha1) specified by CC.

The ``{atlas}`` placeholder can be ``hca``, ``anvil`` or ``lungmap``. Not all
combinations of ``{atlas}`` and ``{deployment}`` are valid. Valid combinations
are ``ucsc/anvil/anvildev``, ``ucsc/anvil/anvilprod``, ``ucsc/hca/dev``,
``ucsc/hca/prod``, ``ucsc/lungmap/dev`` or ``ucsc/lungmap/prod``, for example.
The ``ucsc/data-browser`` pipeline on GitLab blindly builds any branch, but
Azul's ``deploy_browser`` job is configured to only use the tarball from exactly
one branch (see ``deployments/*.browser/environment.py``) and it will always use
the tarball from the most recent pipeline on that branch.


Running a ZAP vulnerability scan
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Setting up ZAP
""""""""""""""

Follow these steps to set up the ZAP application for scanning the HCA and
AnVIL systems. This set up only needs to be completed once, and for future scans
you can simply jump to `Launching ZAP`_.

#. Download ZAP from https://www.zaproxy.org/ .

#. Install & open ZAP.

#. From the popup, select the *No, I do not want to persis this session at this
   moment in time* option and click *Start*.

#. Confirm that ZAP is configured to run in standard mode by first selecting
   *Edit* from the app menu bar, then *ZAP Mode*, then selecting *Standard
   Mode*.

#. To prevent ZAP scans from exceeding Azul's request rate limit and being
   temporarily blocked by the system, you will need to configure the maximum
   rate of requests that ZAP will send out. From the app menu bar, select
   *Tools*, then *Options*, then *Network*, then *Rate Limit*. Add and enable a
   three request per second rule for the match string ``anvilproject.org``, and
   another rule for the match string ``humancellatlas.org``.

#. With the *Options* window open, select *Check for Updates* from the list of
   options. Confirm that both *Check for updates on startup*, and *Check for
   updates to the add-ons you have installed* are enabled.

#. Click *OK* to close the *Options* window, and then proceed to exit the ZAP
   application.

Launching ZAP
"""""""""""""

All scans need be run with authenticated requests. The process for running an
authenticated scan is to first obtain an Azul authentication token, and then
launch the ZAP application with the token set as an environment variable. ZAP
will then use your token to add an authentication header to all requests made
during the scan. See the `ZAP documentation`_ for more information.

.. _`ZAP documentation`: https://www.zaproxy.org/docs/getting-further/authentication/handling-auth-yourself/

Follow these steps to get an authorization token from Azul:

#. Open the Swagger UI for the appropriate (HCA or AnVIL) Azul service.

#. Click *Authorize*, select all scopes, click *Authorize*, then *Close* to
   complete the authorization.

#. Using the Swagger UI, execute an endpoint such as ``/index/catalogs``.

#. Locate the example ``curl`` command that Swagger produces for you, and copy
   the token value from the ``Authorization`` header (e.g. ``Bearer ya29.a0…``).

Using the token copied above, you can now set an environment variable and launch
ZAP from the command line. Open a terminal window, and run:

#. ``export ZAP_AUTH_HEADER_VALUE="<TOKEN-VALUE-HERE>"``

#. ``/Applications/ZAP.app/Contents/MacOS/ZAP.sh``

After the ZAP application has opened, follow the steps below to `create a new
session`_ and run a scan. After your scan has completed and you have generated
a report, close the ZAP application, and then repeat the steps above to start
each additional scan with a fresh authentication token.

.. _`create a new session`: #zap-context-and-sessions

ZAP Context and Sessions
""""""""""""""""""""""""

With the ZAP application open, and prior to running any scan, start a new
session and import `azul-zap-scan.context`_ from the azul-private repo.
Failure to do so will pollute the scan results with known false positives and
findings from the previous scan. A new session is created each time you launch
ZAP. Alternatively, to manually open a new session, select *File* from the
application menu bar, and then select *New Session*.

To import the context file select *File* from the application menu bar, followed
by *Import Context…* and then proceed to find the `azul-zap-scan.context`_ file
and click *Open*. Confirm the context is *In Scope* by double-clicking the newly
imported context and ensuring the checkmark is present in the *In Scope*
checkbox. After clicking *OK*, a red dot will be shown in the icon next to the
entry labeled *Azul Context*. Lastly, delete the ``Default Context`` by
right-clicking it and selecting the *Delete* option.
˚
If you are prompted with options to persist the ZAP session, select the *No, I
do not want to persis this session at this moment in time* option and click
*Start*.

You may now continue with either a `Data Portal / Browser scan`_ or `Azul
Indexer / Service API scan`_.

.. _`azul-zap-scan.context`: https://github.com/DataBiosphere/azul-private/blob/main/azul-zap-scan.context
.. _`Portal / Browser scan`: #running-a-portal-browser-scan
.. _`Azul Indexer / Service API scan`: #running-an-azul-indexer-service-api-scan

Running a Data Portal / Browser scan
""""""""""""""""""""""""""""""""""""

#. Using the *Quick Start* tab, click *Automated Scan*.

#. Enter the desired URL (e.g. https://anvilproject.org/) in the *URL to attack*
   field.

#. Enable the *Use traditional spider* option.

#. Select *If modern* from the *Use ajax spider* option, and *Firefox Headless*
   from the *With* option.

#. Click *Attack* to begin the scan.

#. Wait until all the scans (Ajax spider, passive scans, etc.) have completed.
   In practice, this can take up to four hours depending on the target URL. Note
   that you will not receive a notification when the scans have completed.
   Instead, take note of the *Current Status* values in the ZAP window footer.
   Proceed when all scan counts show ``0``.

#. Continue with the steps below to `generate a report`_.

.. _`generate a report`: #generating-a-zap-report

Running an Azul Indexer / Service API scan
""""""""""""""""""""""""""""""""""""""""""

In order to run an API scan you must first import the OpenAPI definition:

#. From the app menu bar, select *Import*, then *Import an OpenAPI Definition*.

#. Enter the URL of the OpenAPI definition (e.g.
   https://service.explore.anvilproject.org/openapi.json) in the *URL* field.

#. Click *Import* to complete start the import.

After the import of the OpenAPI definition completes, you can then proceed to
run an automated scan using the same steps as when running an `Data Portal /
Browser scan`_. For the *URL to attack*, enter the base URL of the Azul indexer
or service with no additional path components (e.g.
https://service.explore.anvilproject.org/).

Note that the scan may trigger a WAF alarm even if the rate limit is configured
properly. This is because of two mechanisms: first, the ``PUT /manifest/files``
endpoint has a much stricter rate limit which would be impractical for the rest
of the scan. Second, the inherent nature of the penetration testing means that
many requests will be blocked by Amazon's common ruleset. When these blocked
requests exceed 50% of total requests, an alarm is triggered.

.. _`Data Portal / Browser scan`: #running-a-data-portal-browser-scan

Generating a ZAP Report
"""""""""""""""""""""""

After a scan has completed, use the following steps to save a report of the
scan results.

#. From the app menu bar, select *Report*, then *Generate Report*.

#. Navigate to the *Template* tab of the *Generate Report* window, and select
   *Modern HTML Report with themes and options* from the *Template* option.

#. Select the light theme *Corporate [Light / Blue]* from the *Theme* option.

#. Navigate to the *Scope* tab, and enter a value such as "AnVIL Data Portal"
   in the *Report Title* field.

#. Under "Sites", select only the URL targeted by the scan, to avoid noise
   from third party sites such as Google typekit.

#. The *Report Name* field specifies the name of the file to be created. Enter
   a value such as "2025-01-01-anvil-data-portal.html" in this field. (Note, do
   this last, since changing the *Sites* selection will cause the *Report Name*
   field to be replaced with an autogenerated value.)

#. Click *Generate Report* to complete the export.

Note that the export creates both the file named in the *Report Name* field and
a directory of the same name, but without the ``.html`` extension. The
directory contains the static resources (style sheets, scripts, images, etc.)
used by the file. Both the file and the directory are needed for the report to
be fully functional, so you will need to upload both.


Troubleshooting
---------------

Credentials expire in the middle of a long-running operation
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

In some instances, deploying a Terraform component can take a long time. While
``_login`` now makes sure that there are four hours left on the current
credentials, it can't do that if you don't call it before such an operation.
Note that ``_select`` also calls ``_login``. The following is a list of
operations which you should expect to take an hour or longer:

- the first time deploying any component

- deploying a plan that creates or replaces an Elasticsearch domain

- deploying a plan that involves ACM certificates

- deploying a ``shared`` component after modifying
  ``azul_docker_images`` in ``environment.py``, especially on a slow uplink

To make things worse, if the credentials expire while Terraform is updating
resources, it will not be able to write the partially updated state back to the
shared bucket. A subsequent retry will therefore likely report conflicts due to
already existing resources. The rememdy is to import those existing resources
into the Terraform state using ``terraform import``.

Push errors
^^^^^^^^^^^

Rebasing a PR branch rewrites it, so pushing it afterwards is rejected as a
non-fast-forward update. Force-push it with ``git push --force-with-lease``,
which, unlike ``--force``, refuses the push if someone else has updated the
branch since you last fetched it.

If an error occurs when pushing to the develop branch, ensure that the branch
you would like to merge in is rebased on develop and has completed its CI
pipeline. If there is only one approval (from the primary reviewer) an operator
may approve a PR that does not belong to them. If the PR has no approvals (for
example, it belongs to the primary reviewer), the  operator may approve the PR
and seek out another team member to perform the second needed review. When
making such a pro-forma review, indicate this within the review summary
(`example`_).

.. _example: https://github.com/DataBiosphere/azul/pull/2646#pullrequestreview-572818767

PR Closed automatically and can't be reopened
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

This can happen when a PR is chained on another PR and the base PR is merged and
its branch deleted. To solve this, first restore the base PR branch. The
operator should have a copy of the branch locally that they can push. If not,
then the PR's original author should.

Once the base branch is restored, the ``Reopen PR`` button should again be
clickable on the chained PR.

Integration test time out
^^^^^^^^^^^^^^^^^^^^^^^^^

This can happen on the rare occasion that the IT's random selection of bundles
happens to pick predominantly large bundles that need to be partitioned before
they can be indexed. This process can divide bundles into partitions, and divide
partitions into sub-partitions, since technically bundles are partitions with an
empty prefix.

In the AWS console, run the CloudWatch Insights query below with the indexer log
groups selected to see how many divisions have occurred::

    fields @timestamp, @log, @message
    | filter @message like 'Dividing partition'
    | parse 'Dividing partition * of bundle *, version *, with * entities into * sub-partitions.' as partition, bundle, version, enities, subpartitions
    | display partition, bundle, version, enities, subpartitions
    | stats count(@requestId) as total_count by bundle, partition
    | sort total_count desc
    | sort @timestamp desc
    | limit 1000

Note that when bundles are being partitioned, errors of exceeded rate & quota
limits should be expected::

    [ERROR] TransportError: TransportError(429, '429 Too Many Requests /azul_v2_prod_dcp17-it_cell_suspensions/_search')

    [ERROR] Forbidden: 403 GET https://bigquery.googleapis.com/bigquery/v2/projects/...: Quota exceeded: Your project:XXXXXXXXXXXX exceeded quota for tabledata.list bytes per second per project. For more information, see https://cloud.google.com/bigquery/docs/troubleshoot-quotas


Follow these steps to retry the IT job:

#. Cancel the ongoing IT job (if in progress)

#. Comment on `issue #4299`_ with a link to the failed job

#. Purge the queues::

    python scripts/manage_queues.py purge_all

#. Rerun the IT job

.. _`issue #4299`: https://github.com/DataBiosphere/azul/issues/4299

GitHub bot account
------------------

Continuous integration environments (GitHub, GitLab) may need a GitHub token to
access GitHub's API. To avoid using a personal access token tied to any
particular developer's account, we created a Google Group called
``azul-group@ucsc.edu`` of which the system administrator is the owner. The
system administrator used that group email to register a bot account in GitHub.
That's ok, according to GitHub's own documentation:

    User accounts are intended for humans, but you can give one to a robot, such as a continuous integration bot, if necessary.

    (https://docs.github.com/en/github/getting-started-with-github/types-of-github-accounts#personal-user-accounts)

Only the system administrator knows the credentials (password and 2FA token) for
the GitHub bot account but any member of the group can request the password to
be reset. All members will receive the password reset email. Only the system
administrator knows the 2FA recovery codes.

Handing over operator duties
----------------------------

#. Old operator must finish any merges in progress. The sandbox should be empty.
   The new operator should inherit a clean slate. This should be done before the
   first working day of the new operator's shift.

#. Old operator must re-assign `all tickets in the approved column`_ to the new
   operator.

#. Old operator must re-assign expected indexing failure tickets to the new
   operator, along with ticket that tracks operator duties.

#. New operator must request the necessary permissions, as specified in `Getting
   started as operator`_.

.. _all tickets in the approved column: https://github.com/DataBiosphere/azul/pulls?q=is%3Apr+is%3Aopen+reviewed-by%3Ahannes-ucsc+review%3Aapproved
