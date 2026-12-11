# Blue-green mode deployments (#6026)


## Problem

Reindexing a stable deployment degrades the service for external users: responses are slow, the index is incomplete, manifests fail, and code deployed ahead of the reindex can fail on documents that haven't been reindexed yet (see the 2026-09-24 recurrence in `prod`). The goal is to reindex out of sight of users and switch over once the new index is complete, without permanently doubling the cost of the deployment.

This design uses `anvilprod` as the example. `prod` would follow the same pattern.


## Definitions

A *deployment* is a set of resources configured by a directory in `deployments/` and named after that directory, such as `anvilprod`. The name is the value of `AZUL_DEPLOYMENT_STAGE`. A deployment consists of its main component and of other components, such as `anvilprod.base`, each configured by a directory of its own. `dev`, `anvilprod` and the personal deployment `hannes` are deployments, and so are `anvilprod1` and `anvilprod2`. In the code, the `Deployment` class represents a deployment.

Every deployment is in one of two *modes*. A deployment that sets `azul_blue_green_mode` to `1` is in *blue-green mode* (see *Configuration*). Any other deployment is *stand-alone*, which is the default.

Deployments in blue-green mode form *triads*. A triad is the set of three deployments that serve users together: an alias and its two instances. During the migration, the instances are in blue-green mode while the alias isn't yet (see *Migration*).

The *alias* is the member of a triad whose name has no numeric suffix, such as `anvilprod`. It owns what its instances share: the floating domain names and the user state (see *User state*). It has no API and no OpenSearch domain.

An *instance* is a member of a triad whose name is that of its alias followed by either `1` or `2`, such as `anvilprod1`. In a stand-alone deployment, a numeric suffix has no meaning, as in the personal deployment `hannes2`. Components take the role of the deployment they belong to: `anvilprod1.base` is the `base` component of instance 1. Each instance has its own API, Lambda functions and OpenSearch domain. Each instance is in one of three states:

- *live*: serves the floating domain names

- *standby*: fully provisioned, reachable only at its canonical domain names

- *resting*: its expensive resources, most importantly the OpenSearch domain, don't exist

Exactly one instance is live at any time. A live instance never rests. Deploying a resting instance *wakes* it.

Each instance has *canonical* domain names, such as `service.1.explore.anvilproject.org`, which always lead to that instance. The alias has *floating* domain names, such as `service.explore.anvilproject.org`, which lead to whichever instance is live.


## Configuration

Only the scripts, the Terraform config templates and the GitLab jobs read `azul_blue_green_mode`. The Lambdas don't, so its name is lowercase, which keeps it from being exported to them (see *Self-referencing URLs*).

Each member of the triad has its own `environment.py`, and the three files are kept in sync manually, as is already done for hammerbox and anvilprod, or for a personal deployment and the sandbox it is based on:

- `deployments/anvilprod1/environment.py` and `deployments/anvilprod2/environment.py` must be identical except for `AZUL_DEPLOYMENT_STAGE` and `AZUL_SUBDOMAIN_TEMPLATE`. This is stricter than the relationship between hammerbox and anvilprod: if a promotion that adds a catalog changed only the file of the instance it switches to, the other instance would come back without that catalog when it is woken for the next switch.

- `deployments/anvilprod/environment.py` configures the alias, whose main component needs little more than the domain names. However, the `shared`, `gitlab` and `browser` components inherit from it through the existing component mechanism, so whatever they read must remain in that file.

A unit test enforces the first rule. For every triad, the test loads `env()` from the `environment.py` files of both instances, removes `AZUL_DEPLOYMENT_STAGE` and `AZUL_SUBDOMAIN_TEMPLATE` from both, and asserts that the remainders are equal. It also asserts that the alias has a directory. A forgotten sync thereby fails the build instead of breaking an instance at the next switch.


## Terraform components

| Component | `anvilprod` | `anvilprod1`, `anvilprod2` |
|---|---|---|
| main | alias mode: floating domain names | full instance |
| `base` | APAT KMS key, user tables, storage bucket | manifest KMS key, HMAC key, GCP service account |
| `shared` | single, as today | — |
| `gitlab` | single, as today | — |
| `browser` | single | — |

The alias's main, `base` and `browser` components are deployed by the instance pipelines (see *Deploying the alias*). `shared` and `gitlab` are deployed manually, as today.

In *alias mode*, the main component owns only the floating domain names (the ACM certificates, the API Gateway custom domain names and the Route 53 A records). It doesn't own the base path mappings that connect a floating custom domain name to an instance's API. Those are maintained by `scripts/manage_deployment.py` (see *The state jobs*).

The instances' main components are configured like any other main deployment (see *Configuration*), with `AZUL_SUBDOMAIN_TEMPLATE` set to `*.1` or `*.2`, and the same `AZUL_DOMAIN_NAME` as `anvilprod`. All resource names are qualified with `AZUL_DEPLOYMENT_STAGE`, so the two instances don't collide. These files also exist on `develop`. Which instance a build deploys is not configured in the source (see *Branches and pipelines*).

### `shared` and the ECR images

`shared` remains single. It mirrors upstream images into ECR and, on every regular `apply`, deletes the images that the current commit doesn't use. The two-phase `shared` deploy that already exists (`apply_keep_unused`, then `apply`) covers this. The second phase may run only from a commit that every instance is on, except for resting ones.

The Lambda image repository is unaffected. Its tags are qualified with the stage (`anvilprod1-service`, …), and `--delete-unused` doesn't touch it.

### Mirror buckets

anvilprod mirrors open-access files to an external bucket (`AZUL_MIRROR_BUCKET`), which both instances share. Each instance also provisions its own open-access and managed-access mirror buckets. The integration test catalogs are always mirrored to those, and since `AZUL_MANAGED_ACCESS_MIRROR_BUCKET` isn't set, so are the managed-access files of the other catalogs. These buckets hold only test data, so keeping one set per instance costs next to nothing, and copying the files anew when an instance wakes is cheap.

Sharing the provisioned buckets between the instances would mix the test data of both instances' integration tests, which may run concurrently. An external managed-access bucket would also require adding it to the boundary policy of the `gitlab` component, which currently permits only the provisioned buckets and `AZUL_MIRROR_BUCKET`.

### User state

User state belongs to the alias, so that a switch doesn't sign users out or invalidate their APATs. It consists of the `users` and `access_tokens` DynamoDB tables and the KMS key that signs APATs, all of which `anvilprod.base` owns. Confining the resources that the alias owns and the instances use to the `base` component means that the instances depend only on the alias's `base` component, not on its main component. In blue-green mode, `config.dynamo_user_table_name`, `config.dynamo_access_token_table_name` and the KMS alias of `config.apat_kms_key` use the name of the alias deployment instead of that of the instance deployment, so that both instances use the same tables and key. The IAM policies of the Lambdas are derived from the same properties and follow suit.

The user tables move from the main component into the `base` component in every deployment, regardless of the mode. No other resource of the main component refers to them: the IAM policies refer to the tables by name. The move uses `removed` blocks that don't destroy the tables in the main component, and `import` blocks in the `base` component, as was done when the KMS keys moved into the `base` component. Only the user tables move. The source and object cache tables remain in the main component.

The storage bucket, which holds the manifests and the cached health status, belongs to the alias, too, and moves into the `base` component in every deployment, in the same way as the user tables. In blue-green mode, `aws.storage_bucket` uses the name of the alias deployment, so the bucket keeps the name it had in the legacy instance. That name is on the allow-list of buckets that Terra accepts imports of manifests from, such as the verbatim PFB manifest of the *Export to Terra* feature, and a bucket specific to each instance would have to be added to that list. Sharing the manifests is safe: the object key of a manifest is derived from the commit, the content of the index, the base URL of the request and the filters, so two instances only produce the same key for the same manifest. The cached health status is specific to each instance, so its object key includes the name of the instance. In the alias, the bucket is protected by `prevent_destroy`.

The other state remains specific to each instance: the manifest KMS key, the HMAC key, and the source and object caches. Signed manifest keys can only be verified by the instance that signed them.

During the QC period of a blue-green promotion, the two instances run different commits and read and write the same user records. A change to the format of these records must therefore remain readable by the previous commit for one promotion, so that rolling back works.


## State

Which instance is live is stored in an SSM parameter shared by the members of the triad. Its name is `/azul/anvilprod/live` and its value is the number of the live instance. Only the `go_live` job writes it. The base path mappings of the floating custom domain names follow the parameter: they point at the API of the live instance, except while its stage is being replaced (see *Replacing the stage of the live instance*), which is why the mappings alone can't serve as the record. Each of the two floating custom domain names, one for the service and one for the indexer, has a mapping, and `get-base-path-mapping` reflects a change immediately, even though the change takes up to about 80 seconds to propagate (see *Switching the base path mappings*).

The rest of the state isn't stored, but observed. An instance that isn't live is standby if its OpenSearch domain exists, and resting otherwise.

The parameter and the mappings can disagree only if a run of the `go_live` job was interrupted, or if a mapping was changed by other means. Running the job again repairs that (see *The state jobs*). During the migration, the parameter doesn't exist until the first `go_live` job runs, and the mappings point at the API of the legacy instance, so neither instance is live (see *Migration*).

### Resting and waking

The `rest` job destroys the OpenSearch domain of the instance of the pipeline it runs in, together with its cache-health alarms. It does so with a targeted `terraform destroy` of the same resources that the main-component part of the `_hibernate` convenience function destroys, which is used routinely in tempdev. A targeted destroy also destroys any resources that depend on its targets.

Waking is implicit. Deploying a resting instance recreates whatever the `rest` job destroyed, so pushing to the branch of a resting instance (see *Branches and pipelines*) wakes it. The `deploy` job doesn't look at the state, and the Terraform configuration of an instance doesn't depend on it. Only the provisioners described in *Replacing the stage of the live instance* consult the state, when they run.

### Switching the base path mappings

Switching the base path mapping of an edge-optimized custom domain name from one REST API to another in the same account and region causes no downtime, but takes up to about 80 seconds to propagate (see *How we tested the base path mapping switch*). For about 40 seconds after the call, every request still reaches the old API. For the next 30 to 40 seconds, either API may answer, presumably depending on which CloudFront server handles the request. After that, only the new API answers.

The `go_live` job therefore polls the floating names until only the new instance answers, with a timeout of a few minutes. For about half a minute after the job ran, consecutive requests from the same client may be served by different instances.

### Replacing the stage of the live instance

A deploy that changes the API definition of an app replaces its API Gateway stage. Chalice replaces the `aws_api_gateway_deployment` whenever the MD5 of the API definition it generates changes. That definition isn't the tracked `openapi.json`, and changes that `openapi.json` doesn't reflect, such as one to the headers of the gateway responses, change it too. The deployment has no `create_before_destroy` (see #4752), and API Gateway doesn't delete a deployment that a stage points at, so the `aws_api_gateway_stage` declares `replace_triggered_by` on the deployment. The stage's base path mappings, method settings and WAF association declare `replace_triggered_by` on the stage, so they are replaced along with it.

API Gateway also doesn't delete a stage that any base path mapping points at. Today, Terraform deletes the mappings before the stage and recreates them afterwards, so the API is unavailable until the recreated mappings have propagated, for about a minute, during which requests get `403` responses. In anvilprod, that happened on 8 occasions in the year up to 2026-11-28 (see *How we tested replacing a stage*). In blue-green mode, the floating mappings aren't managed by Terraform, so an in-place deploy that replaces the stage of the live instance would fail, and only after Terraform had already destroyed the stage's canonical mapping and its WAF association.

Two provisioners on the `aws_api_gateway_stage` of each app of every instance therefore move the floating mappings out of the way:

- A destroy-time provisioner runs `scripts/manage_deployment.py detach` immediately before the stage is deleted. If the SSM parameter names the instance, the subcommand deletes the floating mappings that point at the stage. A destroy-time provisioner may only refer to the resource itself, which provides the ID of the REST API and the name of the stage.

- A creation-time provisioner runs `scripts/manage_deployment.py attach` immediately after the stage is created. If the SSM parameter names the instance, the subcommand creates the floating mappings that are missing, pointing at the stage.

The floating names of the affected app are then unavailable for about as long as they are today, and only during deploys that replace the stage of the live instance. If the apply fails between deleting and creating the stage, the next deploy creates the stage, and the creation-time provisioner restores the mappings. A creation-time provisioner that fails marks the stage as tainted, so that the next apply replaces it again, which is why `attach` must be idempotent. Deploys of a standby or resting instance, and deploys in stand-alone mode, are unaffected.

Requests to the canonical names fail for a while, too, after their mappings are replaced along with the stage, or created when an instance is first deployed or wakes. Resting an instance destroys its mappings, along with everything else that depends on its OpenSearch domain (see *Resting and waking*). On tempdev, the first deploy of `tempdev2` was followed by about 20 seconds of `403` responses, which failed the integration test that started right afterwards. The `deploy` job therefore ends with `make wait_ready`, which runs `scripts/manage_deployment.py wait_ready`. The subcommand polls `/health/basic` at the deployment's own custom domain names, the way the `go_live` subcommand polls the floating names (see *The state jobs*), until every response carries the deployment's name in the `X-Azul-Deployment` header for 15 consecutive rounds, two seconds apart. It works in either mode, and adds about 30 seconds to every deploy.

### Identifying the instance

Every response from the REST APIs of the service and the indexer carries the header `X-Azul-Deployment`, whose value is the name of the deployment that produced it, such as `anvilprod1`. The header is one of the headers that `AzulChaliceApp.standard_headers()` returns, in every deployment, regardless of the mode. That method already supplies the headers that the middleware adds to the responses of the Lambdas, and the headers of the responses that API Gateway produces itself, such as its default `4XX` and `5XX` responses. The Lambdas know the name of their deployment, so they don't need to know the state. The header shows which instance answered a request made at a floating name, which helps with diagnosing problems during the period in which both instances answer, and is what the `go_live` job and the QC period use to verify the switch. Likewise, the title of the OpenAPI document, which the Swagger UI shows as its heading, ends in the name of the app qualified with the name of a deployment: that of the instance if the document was requested at the instance's own names, and that of the alias otherwise. Responses that the WAF produces, such as the `429` responses of its rate limit, and errors that CloudFront produces before a request reaches API Gateway, don't carry the header.


## Branches and pipelines

The `anvilprod` branch is retired. Instead, each instance has a branch named after it, `anvilprod1` and `anvilprod2`, on both GitHub and GitLab. A promotion or hotfix PR targets the branch of the instance it is deployed to: an in-place promotion or a hotfix targets the branch of the live instance, a blue-green promotion that of the resting instance. After merging the PR, the operator pushes the branch to GitLab:

```
git push gitlab.anvilprod anvilprod1
```

The history of each branch on GitHub records which commits were deployed to the instance, and when. The tip of a branch is the commit last deployed to the instance, whether the instance is live, standby or resting. Which instance is live is recorded in an SSM parameter (see *State*).

Merging a promotion into the branch of the resting instance brings that branch up to date, even though it may lag behind by several promotions: the promotion branch is based on `develop`, into which every hotfix is backported before the next promotion. The diff of a blue-green promotion PR is correspondingly larger than that of an in-place one. Both branches only ever move forward, so they are protected against force pushes and deletion, as the `anvilprod` branch is today.

The name of the branch being built selects the instance:

```python
'azul_shared_deployments': json.dumps({
    …
    'anvilprod1': ['anvilprod1', 'anvilprod', 'hammerbox'],
    'anvilprod2': ['anvilprod2', 'anvilprod', 'hammerbox'],
})
```

The first entry of each list is the instance that GitLab deploys when it builds the branch. The `anvilprod` entries let the operator select the alias in a checkout of either branch, for example to deploy the `shared` and `gitlab` components, and `hammerbox` remains the sandbox for PRs that target either branch.

The variable is overridden in two places, both of which need entries for the instance branches as well. The runner of every GitLab instance overrides it in the `environment.local.py` that its jobs copy into the project root, which narrows the mapping to the deployments of that GitLab instance and maps every other branch to its sandbox. Without the entries, GitLab would build the instance branches as `hammerbox`. The override lives outside the repository, so the operator updates it manually (see *Migration*). GitHub CI overrides the variable to select the deployment whose configuration the unit tests run with, keyed by the branch a PR targets. Without the entries, PRs that target an instance branch would be tested with the configuration of `dev`.

Everything that names the `anvilprod` branch must name the instance branches instead, such as `azul_shared_deployments`, `K.target_deployments` in the generator of the PR templates, the names of promotion branches, backports of hotfixes, and checks of whether a commit has reached a stable branch. The latter look at the branch of the live instance.

In blue-green mode, every pipeline is an instance pipeline. It tests the commit before deploying anything, including the alias's components, which matters because hotfixes made during a promotion are committed directly to the instance's branch and pushed to GitHub and GitLab.

![GitLab pipelines for blue-green deployments](blue-green-pipelines.svg)

| Stage | Jobs |
|---|---|
| `test` | `test` |
| `deploy` | `deploy_alias_base`, `deploy_alias`: the alias's `base` and main components; `deploy_base`, `deploy`: the instance |
| `early_reindex` | `early_reindex` (manual) |
| `integration_test` | `integration_test`, against the canonical names |
| `teardown` | `on_success`, `on_failure` |
| `reindex` | `reindex` (manual) |
| `state` | `go_live`, `rest` (manual) |
| `deploy_browser` | `deploy_browser` (manual): the alias's `browser` component |

### GitLab configuration

The GitLab configuration moves from `.gitlab-ci.yml` into the `.gitlab` directory, and is rendered from templates, as the PR templates in the `.github` directory already are. `make -C .gitlab` renders three files:

- `.gitlab/stand-alone.yml`, the pipeline of deployments in stand-alone mode, which is today's pipeline

- `.gitlab/blue-green.yml`, the pipeline of the instances of deployments in blue-green mode, as shown above

- `.gitlab/stub.yml`, which replaces `.gitlab-ci.yml` and includes one of the other two, depending on the branch being built

The stub includes `blue-green.yml` for the branch of every instance, and `stand-alone.yml` for all other branches. It looks at the instances rather than the alias, because during the migration, the instances are in blue-green mode before the alias is:

```yaml
include:
  - local: .gitlab/blue-green.yml
    rules:
      - if: $CI_COMMIT_BRANCH =~ /^(anvilprod)[12]$/
  - local: .gitlab/stand-alone.yml
    rules:
      - if: $CI_COMMIT_BRANCH !~ /^(anvilprod)[12]$/
```

The template derives the names of the deployments from their configuration. A generic pattern like `[12]$` would also match feature branches that happen to end in a digit. Since each pipeline is defined for one mode only, no job needs to be excluded depending on the mode, and no `needs:` refers to a job that might be absent. The only job that short-circuits depending on the mode is described in *Deploying the alias*.

The rendered files are committed. GitHub CI checks their freshness by rendering them and asserting that the working copy is clean afterwards.

The project setting *CI/CD configuration file* of every GitLab instance changes from `.gitlab-ci.yml` to `.gitlab/stub.yml`. The setting applies to all branches of the project, so a branch that doesn't contain the `.gitlab` directory yet fails to build once it is changed. The PR that introduces the directory therefore instructs the operator to change the setting on the GitLab instance before pushing the PR branch to it, and to change it back if the sandbox build fails. The setting on the GitLab instances of the stable deployments is changed when the PR is promoted to them.

### Deploying the alias

Three jobs deploy the alias's components: `deploy_alias_base` deploys `anvilprod.base`, `deploy_alias` deploys the alias-mode main component `anvilprod`, and `deploy_browser` deploys `anvilprod.browser`. Each job removes the numeric suffix from the name of the deployment being built to select its component. The jobs need names of their own because job names must be unique within a pipeline, and the instance's `deploy_base` and `deploy` jobs already exist. `deploy_alias_base` and 
`deploy_alias` short-circuit while the alias isn't in blue-green mode, which is the case only during the migration (see *Migration*).

To short-circuit, each of the two jobs selects the alias's component, for example with `_set_deployment anvilprod.base`, and checks the alias's configuration with `python -m azul -t config.blue_green_mode`, as the `test` job checks `config.deployment.is_lower_sandbox`. If the alias isn't in blue-green mode, the job exits successfully before running Terraform. `config.blue_green_mode` is a new property that reflects `azul_blue_green_mode`. The check is needed only for as long as some deployment remains to be migrated, but it also guards against the alias's mode being switched off by mistake, in which case the instance pipelines would otherwise apply the configuration of a full main deployment to `anvilprod`.

`deploy_alias_base` and `deploy_alias` run in the `deploy` stage, before the instance's `deploy_base`. The instance depends on the user state that the alias's `base` component owns (see *User state*): the instance's main component looks up the APAT key with a data source, and the integration test needs the user tables. The `go_live` job depends on the alias's main component, whose floating custom domain names it maps to the instance. Deploying the alias's main component changes nothing about which instance serves users, because the base path mappings aren't managed by Terraform, and the integration test, which uses the canonical names, wouldn't exercise it anyway.

`deploy_browser` is a manual job in a stage of its own, after the `state` stage, and is placed in the GitLab `resource_group: blue_green` (see *The state jobs*). The `browser` component configures what users of the Data Browser get, for example its response headers, so it should change only along with the instance serving them. The operator runs the job in the pipeline of the live instance at the end of an in-place promotion or hotfix, and after the `go_live` job in a blue-green one. Being manual, a failure of the job isn't reflected in the GitHub status check, so the operator checks its outcome.

Both instance pipelines deploy the alias's components, possibly from different commits, for example when a hotfix is pushed to the previously live instance during the QC period of a blue-green promotion. This is harmless as long as the two commits configure the floating domain names and the user tables the same way, because the base path mappings aren't managed by Terraform.

The Data Browser doesn't inherit Azul's default catalog. Its sites are deployed from the tarballs of the most recent successful Data Browser builds, so deploying the `browser` component from the pipeline of a standby instance doesn't change which catalog the Data Browser defaults to. Making a new catalog the default requires a change to the Data Browser's repository, pushed to GitHub and GitLab. Once the Data Browser build succeeds, the operator runs the `deploy_browser` job in the most recent pipeline of the live instance, which picks up the new tarball. In a blue-green promotion, this must happen after the `go_live` job has run, because only the new instance has the new catalog.

### The state jobs

The `go_live` and `rest` jobs are manual jobs in the `state` stage of every instance pipeline. Both are placed in the GitLab `resource_group: blue_green`, which makes GitLab run them one at a time, together with the `deploy_browser` job. All instance branches share the same pipeline, which can't name the alias, so the name of the resource group is a constant. A GitLab instance builds at most one triad, so the constant serializes the same jobs that a resource group named after the triad would.

A single script, `scripts/manage_deployment.py`, implements both jobs, with one subcommand per job. The `Makefile` has a target for each subcommand, `make go_live` and `make rest`, and each job runs its target, as the `reindex` job runs `make reindex`. Only the script updates the SSM parameter that says which instance is live, and the floating base path mappings. Each subcommand checks its precondition before making any change. The operator can also run the targets from a local checkout, for example when GitLab is unavailable.

The `go_live` subcommand makes the instance of the pipeline it runs in live:

1. Refuse unless the floating custom domain names exist, the instance's index is complete, and its canonical names answer `/health/basic`. The floating custom domain names exist once the `deploy_alias` job has run. The index is complete when every catalog's indices exist and the indexer queues are empty. The job's `needs: [integration_test]` ensures that the integration test passed.

2. Write the number of the instance to the SSM parameter, then point each floating custom domain name's base path mapping at the instance's API and stage.

3. Poll `/health/basic` through the floating names until every response carries the instance's name in the `X-Azul-Deployment` header, for up to a few minutes (see *Switching the base path mappings* and *Identifying the instance*).

Running the `go_live` job again is harmless, and repairs a run that was interrupted during step 2. The subcommand doesn't require the other instance to be on the same commit, because rolling back makes an instance on the previous commit live.

The `rest` subcommand makes the instance of the pipeline it runs in rest. It refuses if the SSM parameter names the instance, or if either base path mapping points at the instance's API, and destroys the instance's OpenSearch domain as described in *Resting and waking*. Running the `rest` job again is harmless, and completes a run that was interrupted. The operator runs the job in the most recent pipeline of the instance, which was built from the commit that last deployed it. The targeted destroy therefore uses the same Terraform configuration and provider versions as the instance's Terraform state. That pipeline may be old, and its job image, tagged with the pipeline's ID, must still be in the GitLab registry. If it isn't, the operator runs `make rest` from a local checkout of that commit instead.


## Integration test

The integration test needs no changes. It runs in the instance's pipeline, with the instance's configuration, so `config.service_endpoint` and `config.indexer_endpoint` resolve to the canonical names, and every AWS resource it touches is qualified with the instance's stage. The OAuth flow in the attended mode of the test redirects to a local HTTP server, so the canonical names don't need to be registered with Google as redirect URIs.

The test doesn't cover the floating path, from the floating custom domain name through the base path mapping to the instance. The check at the end of the `go_live` job and the QC period cover it.


## Self-referencing URLs

During a request, the service derives its base URL from the `Host` header (`AzulChaliceApp.base_url`). A user who calls a floating name receives URLs with that name, and the integration test, which calls a canonical name, receives URLs with the canonical name. This needs no changes.

Outside a request, `base_url` falls back to `config.lambda_endpoint`, which will be the canonical name. The compact and curl manifests use that fallback: they are generated in Step Functions and embed `/repository/files` URLs. Users would receive manifests that refer to the canonical name, and those URLs would break once that instance rests after a later switch.

The fix is to capture the base URL of the request that starts the manifest's Step Functions execution, carry it in the execution's state, next to the `ManifestKey` and the filters, and have `generate()` build its URLs from it rather than from `app.base_url`. The base URL is also part of the input to the manifest hash, which keeps a manifest generated on a standby instance from being served from the cache after the `go_live` job has run. The `ManifestKey` itself doesn't contain the base URL, so the encoded keys in URLs don't get longer. Taking the value from the state also prevents a race with the `go_live` job between starting the execution and generating the manifest.

The manifest generators are the only code that hands out URLs to users outside of a request (see *Which code builds URLs outside of a request*). The deployed code therefore never needs to know which instance is live.

URLs that refer to state held by one instance, such as signed manifest keys and manifest fetch tokens, break after a switch no matter which name they use, because each instance has its own HMAC key. They break when the `go_live` job has run, whether the old instance rests or not, so they don't constrain the QC period.


## Sign-in

The Data Browser obtains tokens through `/user/authorize` using Google's authorization code flow in a popup, for which the redirect URI is `postmessage`. Google checks the Data Browser's origin against the OAuth client's authorized JavaScript origins, and that origin doesn't change. The Data Browser only uses the floating names, so nothing needs to be registered for the instances.

The Swagger UI uses the authorization code flow, with `/user/authorize` as the token URL and `{base URL}/swagger/oauth2-redirect.html` as the redirect URI. The base URL comes from the `Host` header, so signing in to the Swagger UI of an instance at its canonical name requires that name's redirect URI to be registered with the OAuth client of the triad. The redirect URIs of both instances, such as `https://service.1.explore.anvilproject.org/swagger/oauth2-redirect.html`, are registered once, in addition to the one for the floating name. This lets the operator try authenticated endpoints on a standby instance before the `go_live` job has run.

Both instances use the same OAuth client ID (`AZUL_GOOGLE_OAUTH2_CLIENT_ID`), and therefore the same client secret. In blue-green mode, `config.oauth2_client_secret_path()` uses the name of the alias instead of the name of the instance, so that both instances read the one secret `dcp/azul/anvilprod/service/google_oauth2_client_secret`. That is where the secret already resides, and the service Lambda may already read any secret in the account. Secrets that the `base` component provisions, such as the HMAC key and the credentials of the Google service accounts, remain specific to each instance.


## Log forwarding

The indexer of the main deployment of an AWS account forwards the access logs that the account's logs bucket receives to CloudWatch Logs. Two Lambda functions do that, one for the access logs of ALBs and one for the server access logs of S3 buckets. S3 invokes them through the notification configuration of the logs bucket, which Chalice generates as an `aws_s3_bucket_notification` resource in the main component. `config.enable_log_forwarding` normally selects the deployment whose name matches `config.main_deployment_stage`, which is derived from the name of the account. In the account of anvilprod, that is `anvilprod`, the alias, which has no Lambda functions in blue-green mode. Instead, both instances retain the functions that forward the logs in that mode, but only the most recently deployed one wires its functions into the logs bucket configuration.

`config.enable_log_forwarding` is true for the instances of the main deployment, that is, for a deployment whose alias's name matches `config.main_deployment_stage`. The forwarder functions don't receive the endpoint of the instance's OpenSearch domain in their environment, which every other Lambda function does. They don't use the domain, and without the reference, they don't depend on it, so resting an instance doesn't destroy them, nor their permissions or the bucket's notification configuration, which depend on them.

A bucket has only one notification configuration, so both instances manage the same configuration. Each deploy of an instance points it at that instance's forwarders, and the plans of the other instance then show an update to it. The instance deployed most recently forwards the logs, whether it is live or not, and no logs are lost when the configuration changes, because the forwarders of both instances exist throughout. Destroying an instance entirely, rather than resting it, would delete the configuration, until the next deploy of the other instance restores it.

The forwarders write the logs to their own log groups, so the forwarded logs are split between the log groups of the two instances, and those of the legacy instance hold the logs up to the migration. They are only consumed ad hoc, with CloudWatch Logs Insights, and a query must select the log groups of all three deployments.

During the migration, the first deploy of `anvilprod1`, in its second step, points the notification configuration at the forwarders of `anvilprod1`, while the configuration is still in the Terraform state of the legacy instance. In the fourth step, applying alias mode to `anvilprod` would destroy the resource, and with it the configuration that `anvilprod1` relies on. The alias mode of the main component therefore forgets the resource with a `removed` block, without destroying it, as it does for the base path mappings.

Delivering the logs to CloudWatch Logs directly, which both ALBs and S3 now support, would make the forwarders unnecessary (#8522).

## Promotions

A promotion or hotfix switches instances if it requires a full reindex, a catalog-wide reindex, or the addition of a catalog, and may do so if it requires reindexing a large source. A catalog-wide reindex affects the performance that all external users observe, and so does adding a catalog. Every other promotion or hotfix is deployed to the live instance in place.

The `reindex:` and `deindex:` labels of a PR describe the changes to the index that it requires, which determine the procedure it may follow. The label naming the deployment, such as `reindex:anvilprod`, says that the PR requires changes to the index of that deployment. On its own, it calls for a full reindex. Four labels modify it, each calling for one action instead, and requiring the description of the PR to name the catalogs or sources it applies to. The label `reindex:partial` is renamed to `reindex:sources`, and the other three are added:

| Modifier | Action | Procedure |
|---|---|---|
| `deindex:catalogs` | delete catalogs | in place, or blue-green |
| `deindex:sources` | deindex sources | in place, or blue-green |
| `reindex:sources` | index some, but not all, sources of a catalog | in place, or blue-green |
| `reindex:catalogs` | index all sources of a catalog, including a catalog that is added | blue-green |
| *none* | reindex every catalog | blue-green |

A PR may carry several modifiers, for example `deindex:sources` and `reindex:sources` to replace a source. It may follow the in-place procedure unless it carries `reindex:catalogs`, or the label of the deployment without any modifier. The modifiers only take effect together with the label of the deployment, so a PR that only removes a catalog carries `reindex:anvilprod` and `deindex:catalogs`, and follows the in-place procedure, since removing a catalog requires no reindex. A PR without a `reindex:` label for the deployment follows the in-place procedure, too.

Reindexing a large source can affect the performance that external users observe as much as reindexing a catalog does, so the author of a PR labeled `reindex:sources` may choose the blue-green procedure, for example for MOHD or eMERGE. The labels describe the changes to the index, and the name of the promotion branch selects the procedure (see *PR templates*). In the blue-green procedure, the modifiers don't matter, because the instance that wakes indexes every configured catalog and source from scratch.

A resting instance wakes without any OpenSearch indices, so a switch always indexes every catalog from scratch. Adding `anvil17` to a deployment with `anvil16` means indexing both. That is acceptable for now. Restoring an unchanged catalog's indices from a snapshot of the live domain would be an optimization for promotions that change neither the index schema nor the aggregation logic.

### In-place promotions

Precondition: the other instance is resting. This rules out an in-place promotion during the QC period of a switch.

1. Phase 1 of the `shared` deploy (`apply_keep_unused`)

2. Merge into `anvilprodL`, where L is the live instance, and push `anvilprodL` to GitLab

3. Partial reindex in the `anvilprodL` pipeline, if one is required

4. Run the `deploy_browser` job in the `anvilprodL` pipeline

5. Phase 2 of the `shared` deploy (`apply`). The resting instance doesn't use the mirrored images, and it will be deployed from the then-current commit when it wakes.

### Blue-green promotions

L is the live instance, S the resting instance that becomes live.

1. Phase 1 of the `shared` deploy (`apply_keep_unused`)

2. Merge into `anvilprodS` and push `anvilprodS` to GitLab. The `deploy` job wakes S, and the `integration_test` job runs.

3. Run the `early_reindex` or `reindex` job in the `anvilprodS` pipeline

4. Run the `go_live` job in the `anvilprodS` pipeline

5. Run the `deploy_browser` job in the `anvilprodS` pipeline

6. QC period (see *QC period*). L is still on the previous commit with a complete index, so rolling back is a matter of running the `go_live` and `deploy_browser` jobs in the latest `anvilprodL` pipeline.

7. Run the `rest` job in the latest `anvilprodL` pipeline. L rests on the previous commit. Rolling back after this step requires waking L by pushing to its branch, and reindexing it.

8. Phase 2 of the `shared` deploy (`apply`). Every instance that isn't resting is on the current commit.

### QC period

The QC period of a blue-green promotion begins when the `go_live` job has run and ends with the `rest` job. It lasts at least one hour and at most one day. During it, both instances are active, so rolling back is a matter of running the `go_live` and `deploy_browser` jobs in the latest pipeline of the previously live instance. After the `rest` job, rolling back requires waking that instance and reindexing it from scratch. Both instances also each have an OpenSearch domain from the moment the resting instance wakes, which is when the operator pushes the merge commit to its branch on GitLab, until the `rest` job. To avoid the cost of a second domain idling for more than eight hours, the operator starts a blue-green promotion or hotfix only if it can be finished before 5pm on Friday or on the weekday before the next UCSC holiday, whichever comes first. A promotion or hotfix that must span a weekend or holiday is paused before that push.

During the QC period, the operator checks that:

- the responses to requests made at the floating names carry the new instance's name in the `X-Azul-Deployment` header (see *Identifying the instance*)

- no alarm fires, the alarm for `5xx` responses in particular

- the Data Browser works, for its default catalog and its main pages

- manifests in the common formats can be generated through the floating names

- for catalogs the promotion doesn't change, the responses to `/index/summary` at the canonical names of the two instances match, which indicates that the reindex is complete. Differences are expected where the promotion changes how documents are indexed.

The QC period is concerned with the switch, not with the approval of a release (see *AnVIL releases*).

### AnVIL releases

An AnVIL release adds a catalog, say `anvil17`, and later removes its predecessor, `anvil16`. L is the live instance, S the resting one.

1. A blue-green promotion or hotfix to S adds `anvil17`. S wakes and indexes both `anvil16` and `anvil17` from scratch.

2. The `go_live` and `deploy_browser` jobs run in the `anvilprodS` pipeline. `anvil16` remains the default catalog, so users notice no change.

3. Once the QC of the switch passes, the `rest` job runs in the latest `anvilprodL` pipeline.

4. Internal users preview `anvil17` by appending `?catalog=anvil17` to the Data Browser URL.

5. Once they approve the release, a change to the Data Browser's repository makes `anvil17` its default catalog, and the operator runs the `deploy_browser` job in the latest `anvilprodS` pipeline again (see *Deploying the alias*).

6. An in-place promotion or hotfix to S removes `anvil16` and makes `anvil17` the default catalog of Azul. Removing a catalog only deletes indices, so it requires no switch. Should the release be rejected instead, `anvil17` is removed the same way.

The preview follows the `go_live` job because the Data Browser only uses the floating names. It has no easy way of using the canonical names of a standby instance. Even if a future release of the Data Browser had one, previewing the standby instance would keep both instances active for the duration of the review, which often takes one or two weeks. With the preview following the `go_live` job, both instances are active only during the QC period of the switch, which is concerned with `anvil16` on S, not with the release.


## Migration

The migration of anvilprod into blue-green mode takes six steps. Some time may pass between the first and the second, and the third follows the second once `anvilprod1` is reindexed. The fourth, a hotfix PR, precedes the third if it is merged before `anvilprod1` goes live. Otherwise, it follows a rollback of the third, which is then repeated. The fifth follows the third in quick succession. The sixth may follow at any time, and is best combined with the next promotion that requires a switch (see *Promotions*). The second through fifth steps are likely to require hotfixes, which, except for the fourth step, are committed directly to `anvilprod1` and pushed to GitHub and GitLab, without a PR.

During the migration, the instances are in blue-green mode while the alias isn't. `deployments/anvilprod1/environment.py` and `deployments/anvilprod2/environment.py` set `azul_blue_green_mode` to `1` from the first step on, but `deployments/anvilprod/environment.py` does so only in the fifth. Until then, `anvilprod` is the existing deployment in stand-alone mode, the *legacy instance*, and the `deploy_alias_base` and `deploy_alias` jobs short-circuit. Otherwise, the first pipeline of `anvilprod1` would apply alias mode to the components of `anvilprod`, which would destroy the legacy instance while it still serves users.

`anvilprod1` gets an OpenSearch domain of its own, and is reindexed from scratch, like any instance that wakes for a blue-green promotion.

### 1. Merge the preparatory PR

A PR against `develop`. Its branch is tested in `sandbox` and `anvilbox`, merging it deploys `dev` and `anvildev`, and the next promotions of `develop` deploy it to `prod` and `anvilprod`, the latter after testing it in `hammerbox`. It makes the following changes:

- The user tables move from the main component into the `base` component, in every deployment (see *User state*).

- The GitLab configuration moves into the `.gitlab` directory, including the operator's steps for changing the project setting (see *GitLab configuration*).

- Every response carries the `X-Azul-Deployment` header, and the OpenAPI document names the deployment in its title (see *Identifying the instance*). Manifests capture the base URL of the request, which changes their hashes once (see *Self-referencing URLs*).

- The code for blue-green mode, which has no effect while the mode is off: alias mode for the main and `base` components, including `removed` blocks that don't destroy the base path mappings and the notification configuration of the logs bucket; log forwarding by both instances (see *Log forwarding*); the use of the deployment's name for user state and the OAuth client secret; `scripts/manage_deployment.py` and its `make` targets; the `azul_shared_deployments` entries of the instance branches, in `environment.py` and in the override of GitHub CI; and the short-circuit of the alias jobs.

- `deployments/anvilprod1` and `deployments/anvilprod2`, which set `azul_blue_green_mode` to `1`. Nothing builds them until their branches exist.

- The generator of the PR templates, which provides the templates for PRs that target the instance branches (see *PR templates*), and the renamed `reindex:` labels. The migration itself doesn't use the new templates, and the templates for PRs that target the `anvilprod` branch remain until the branch is retired.

The description of the PR spells out the following steps as notes for the operator, in addition to the usual ones. The operator performs them for the lower deployments when merging the PR, and for each stable deployment when merging the promotion PR that reaches it. The PR carries the labels `deploy:gitlab` and `upgrade`, the latter for the move of the user tables, which has an entry in `UPGRADING.rst`, and the author of each promotion PR propagates them along with the notes, as the template for promotion PRs requires. No label tracks the first step, so it reaches the promotion PRs only as a note.

1. On every GitLab instance the PR reaches, change the project setting *CI/CD configuration file* to `.gitlab/stub.yml` before pushing a branch that contains the `.gitlab` directory to it, and change it back if the build fails (see *GitLab configuration*). On the GitLab instances of `prod` and `anvilprod`, that happens when the promotion PR is pushed to them.

2. Deploy the `gitlab` component of every deployment the PR reaches, so that its boundary policy allows the GitLab instance to read and write the SSM parameter that records which instance is live (see *State*). For `prod`, this is only needed for the boundary policy to match the configuration, since `prod` isn't in blue-green mode.

3. For the promotion to anvilprod only, add the entries of the instance branches to the `azul_shared_deployments` override on the runner of anvilprod's GitLab instance (see *Branches and pipelines*). The override lives outside the repository. Its entries have no effect until the instance branches are pushed to GitLab, in the second step of the migration.

4. Once, when merging the PR into `develop`, rename the label `reindex:partial` on GitHub to `reindex:sources`, so that the PRs that carry it keep it under its new name, and create the labels `reindex:catalogs`, `deindex:catalogs` and `deindex:sources` (see *Promotions*). The labels are those of the repository, so this step doesn't recur for the promotion PRs. PRs that are still open at that point and that carry `reindex:partial` for a deletion of catalogs need `deindex:catalogs` instead.

### 2. Promote and bring up `anvilprod1` as the standby instance

The second step of the migration begins once the promotion PR to anvilprod has been merged and the pipeline of its merge commit has deployed `anvilprod`, still in stand-alone mode. The promotion PR to anvilprod uses the template for PRs that target the `anvilprod` branch, like any promotion before the migration.

The legacy instance serves users throughout this step.

1. Register the redirect URIs of the Swagger UI of both instances with the OAuth client (see *Sign-in*).

2. Create the `anvilprod1` and `anvilprod2` branches on GitHub from the tip of the `anvilprod` branch, which is retired, and protect them like the `anvilprod` branch: require approving reviews and the status checks `gitlab/anvilprod/hammerbox` and `test`, and prohibit force pushes and deletion. The existing branch protection rule names the `anvilprod` branch exactly, so it doesn't cover the instance branches. PRs that target an instance branch are still tested in `hammerbox`, so the required checks are the same. A branch is created on GitLab when it is first pushed there, which starts a pipeline that deploys the instance. For `anvilprod2`, that happens when it first wakes.

3. Protect the `anvilprod1` and `anvilprod2` branches on anvilprod's GitLab instance, with the same settings as the `anvilprod` branch there. Whoever may push to the branch of an instance on GitLab may deploy the instance, and run its `go_live` and `rest` jobs. If the existing rule names the `anvilprod` branch exactly, as the one on GitHub does, it doesn't cover the instance branches. GitLab lets a branch be protected before it exists, so that the protection is in place before the first push creates the branch.

4. From a local checkout, apply `anvilprod1.base`, which creates the GCP service accounts of the instance, and give them the access that the accounts of `anvilprod` have (see [Google Cloud, TDR and SAM](https://github.com/DataBiosphere/azul/blob/develop/README.md#234-google-cloud-tdr-and-sam) and [Terra workspace for requester-pays with TDR](https://github.com/DataBiosphere/azul/blob/develop/README.md#323-terra-workspace-for-requester-pays-with-tdr) in the README). Register both accounts with SAM, by running `register_with_sam()` of `scripts/post_deploy_tdr.py`. Have an administrator of the respective SAM groups add the indexer account to the group that grants it access to the indexed snapshots, and the public account to the group that grants it access to the public ones. Add both accounts as collaborators with the role "Writer" to the Terra workspace whose Google project `AZUL_TDR_REQUESTER_PAYS_PROJECT` names. The `deploy` job registers the accounts too, but it verifies their access to the snapshots right after, and fails if they aren't members of the groups yet. An account can only be added to a group once it is registered, so registering must precede the first `deploy` job. Without the role in the workspace, mirroring fails, which the integration test exercises.

5. Push `anvilprod1` to GitLab. The alias jobs short-circuit, the `deploy` job creates the OpenSearch domain of `anvilprod1`, and the `integration_test` job runs.

6. Run the `early_reindex` or `reindex` job in the `anvilprod1` pipeline.

### 3. Go live with `anvilprod1`

1. Run the `go_live` job in the `anvilprod1` pipeline. It points the base path mappings of the floating custom domain names, which are still in the Terraform state of the legacy instance, at `anvilprod1`.

2. Run the `deploy_browser` job in the `anvilprod1` pipeline.

3. QC period. To roll back, point the base path mappings back at the API of the legacy instance with `update-base-path-mapping`, and delete the SSM parameter, so that the provisioners of `anvilprod1` don't move the mappings back (see *Replacing the stage of the live instance*). The legacy instance is unchanged, so it is still up to date.

Until the next step, the floating base path mappings remain in the Terraform state of the main component of the legacy instance, which records them as pointing at the API of the legacy instance. Deploying that component would point them back at it, making the legacy instance live again without updating the SSM parameter. Normally, nothing deploys it: the `anvilprod` branch is retired, and the alias jobs short-circuit. The operator must not deploy it manually either.

### 4. Share the storage bucket via hotfix PR

A hotfix PR against `anvilprod1`.

On 2026-12-06, the first run of step 3 found that Terra rejects the import of manifests from the storage bucket of `anvilprod1`, such as the verbatim PFB manifest of the *Export to Terra* feature, because only the storage bucket of the legacy instance is on Terra's allow-list. The floating names were rolled back to the legacy instance, as described in step 3 of *3. Go live with `anvilprod1`*. The hotfix makes the instances share the storage bucket of the alias, which has the name of the legacy instance's bucket (see *User state*), so that Terra's allow-list doesn't need to change.

1. Before merging the PR, with `anvilprod1` selected in a local checkout of its branch, run `make package` in both `lambdas/indexer` and `lambdas/service`, and `terraform plan` for the main component, without applying it. The plan must update the IAM policies of the Lambda functions to refer to the storage bucket of the legacy instance and destroy the storage bucket of `anvilprod1` with the resources attached to it. Apart from the usual updates to the Lambda functions, it must not change anything else.

2. Merge the PR and push `anvilprod1` to GitLab. The `deploy` job applies the plan. From then on, `anvilprod1` writes manifests and its cached health status to the storage bucket of the legacy instance. That bucket remains in the Terraform state of the main component of the legacy instance until the next step, in which `anvilprod.base` adopts it.

3. If `anvilprod1` was rolled back in step 3, repeat that step. Check that a verbatim PFB manifest requested at the floating name can be exported to Terra.

The hotfix reaches `develop` through the backport in step 5 of *5. Enable blue-green mode via hotfix*. In every stand-alone deployment, the `base` component then adopts the storage bucket, and the main component forgets it, which requires an entry in `UPGRADING.rst` for personal deployments.

### 5. Enable blue-green mode via hotfix

A commit to `anvilprod1`, without a PR.

1. Empty the provisioned mirror buckets of the legacy instance, which lack `force_destroy`. They hold only test data (see *Mirror buckets*).

2. Commit the change of `azul_blue_green_mode` to `1` in `deployments/anvilprod/environment.py` to `anvilprod1`. With `anvilprod` selected in a local checkout of that commit, run `terraform plan` for the main component, without applying it, as step 6 of *Implementation* did for tempdev. The plan must forget the notification configuration of the logs bucket, the base path mappings and the storage bucket with the resources attached to it rather than destroy them. The rehearsal on tempdev couldn't exercise the notification configuration (see step 11 of *Implementation*), nor the storage bucket, which moved to the alias after the rehearsal. With `anvilprod.base` selected, run `terraform plan` for the `base` component, too. The plan must import the storage bucket of the legacy instance and the five resources attached to it, without changing them.

3. Push `anvilprod1` to GitHub and GitLab. The `deploy_alias_base` and `deploy_alias` jobs apply alias mode to `anvilprod.base` and `anvilprod`. This destroys the remainder of the legacy instance, including the manifest KMS key, the HMAC key and the GCP service account of `anvilprod.base`, which the instances' `base` components replace. It keeps the floating domain names, the user tables, the APAT key and the storage bucket, which `anvilprod.base` imports, and removes the base path mappings and the notification configuration of the logs bucket from the Terraform state of `anvilprod` without destroying them. Destroying the security groups of the legacy instance's Lambda functions has to wait until AWS releases the network interfaces that the Lambda service created for the functions, which took 22 minutes on tempdev and can take more than half an hour. The `deploy_alias` job may therefore run into its timeout. If it does, run it again, which completes the remaining deletions.

4. Run the `deploy_browser` job in the `anvilprod1` pipeline.

5. Backport `anvilprod1` into `develop`, with a backport PR, so that it carries the change of `azul_blue_green_mode`, the hotfix PR of the fourth step and any other hotfix made during the second through fifth steps. Except for the fourth step, these hotfixes were committed without PRs, so no checklist prompts the backport, and the backport PR's title can't reference the PRs that introduced them. The backport must be merged before the promotion of the sixth step, because `anvilprod2` was created from the retired `anvilprod` branch and receives these commits only through `develop`.

`anvilprod2` doesn't exist yet, apart from its branch on GitHub. Bringing it up is the sixth step.

### 6. Another promotion to bring up `anvilprod2`

A blue-green promotion to `anvilprod2`, combined with the setup that `anvilprod1` received in the second step. It is the first switch between two instances, and the first time an instance rests.

1. Perform a blue-green promotion to `anvilprod2`, with `anvilprod1` as the live instance L and `anvilprod2` as the resting instance S (see *Blue-green promotions*), up to and including pushing the merge commit to GitHub. The first push of `anvilprod2` to GitLab creates the branch there and wakes the instance, and the `rest` job at the end of the promotion rests `anvilprod1`.

2. Before pushing the merge commit to GitLab, from a local checkout of the `anvilprod2` branch, apply `anvilprod2.base`, and give its GCP service accounts the access described in step 4 of *2. Promote and bring up `anvilprod1` as the standby instance*. The setup must be complete before the first pipeline of `anvilprod2`, whose `deploy` job verifies the accounts' access to the snapshots. Doing it after the merge applies `anvilprod2.base` from the code being promoted rather than from the stale tip of `anvilprod2`, which still points at the commit `anvilprod2` was created from, and doesn't require overriding `CI_COMMIT_REF_NAME`, since `azul_shared_deployments` only allows deploying `anvilprod2.base` from the `anvilprod2` branch.

3. Continue the promotion by pushing the merge commit to GitLab.


## PR templates

The steps are spelled out verbatim, with instance names, in one template per instance and mode:

- `anvilprod1-promotion.md`, `anvilprod2-promotion.md`: in-place promotion of that instance

- `anvilprod1-blue-green-promotion.md`, `anvilprod2-blue-green-promotion.md`: blue-green promotion to that instance

- `anvilprod1-hotfix.md`, `anvilprod2-hotfix.md`: in-place hotfix of that instance

- `anvilprod1-blue-green-hotfix.md`, `anvilprod2-blue-green-hotfix.md`: blue-green hotfix to that instance, for example one that adds a catalog (see *AnVIL releases*)

Each template targets its instance's branch: `anvilprod1-promotion.md` and `anvilprod1-blue-green-promotion.md` both say "Target branch is `anvilprod1`". `scripts/pull_request.py` already derives the template from the name of the promotion branch (`promotions/<date>-<name>` → `<name>-promotion.md`) and the target branch from the item in the template, so branch names such as `promotions/2026-11-21-anvilprod2` and `promotions/2026-11-21-anvilprod2-blue-green` work without changes to the script. The template generator derives the file names from the target branch and the procedure, and the target deployments from the target branch (`K.targets_by_path`, `K.target_deployments`). It has the instance branches as target branches, with `hammerbox` as their sandbox, and for each of them, it emits one template per procedure, in place and blue-green (`K.procedures`). Each template's `T` names the instance the PR is deployed to and the other instance.

The templates for PRs that target the `anvilprod` branch, `anvilprod-promotion.md` and `anvilprod-hotfix.md`, remain until the second step of the migration retires that branch. The preparatory PR reaches anvilprod through a promotion PR against the `anvilprod` branch, which uses `anvilprod-promotion.md` from `develop`, and any hotfix for anvilprod before the second step of the migration targets that branch, too. Removing the two templates afterwards, along with `anvilprod` among the target branches of the generator, is part of #8518.


## Open questions

None at the moment.


## Deferred issues

These issues came up while implementing and rehearsing blue-green mode, but are left for later:

- #8518 Blue-green clean-up: removing the `import` blocks and the `removed` blocks that move the user tables and the storage bucket into the `base` component, once every deployment has been upgraded, and the PR templates for the `anvilprod` branch, once the migration has retired it (see *PR templates*).

- #8519 IT test_can_bundle_configured_catalogs fails for AnVIL biosample bundles with a link lacking inputs: the integration test of an instance may need a retry.

- #8520 Deploys of API changes cause brief 403 outage: the floating names of the live instance are unavailable for about a minute whenever a deploy replaces its stage (see *Replacing the stage of the live instance*).

- #8521 Redundant ECR lookups when rendering API Gateway config.

- #8522 Adopt vended log delivery for ALB and S3 access logs: delivering the logs to CloudWatch Logs directly would make the log forwarders and their notification configuration unnecessary (see *Log forwarding*).

- #3520 AzulChaliceLocalIntegrationTest fails when IT catalog name changes: the class is renamed so that it runs after the test that creates the indices it needs, which every new OpenSearch domain, and thereby every wake, requires. The rename is a workaround.


## Implementation

The changes are implemented and tested on tempdev in the following order, so that each step is tested before the next depends on it. Changes that also apply in stand-alone mode come first, followed by the code for blue-green mode, which has no effect while the mode is off, and finally a rehearsal of the migration and of a blue-green promotion. Steps 1 through 4 can each be a small PR to `develop` that precedes the preparatory PR (see *Migration*).

The steps relate to the migration as follows. Steps 1 through 9, together with the generator of the PR templates, make up the preparatory PR, the first step of the migration, unless some of them are merged into `develop` separately. Steps 10 and 11 rehearse the second, third and fifth steps of the migration on tempdev, with `tempdev` as the legacy instance and `tempdev1` taking its place, and step 12 rehearses the sixth step, with `tempdev2` taking the place of `anvilprod2`. Any branch can be deployed to tempdev, so the rehearsals use the feature branch and precede merging into `develop`. Once the preparatory PR has been promoted to anvilprod, the remaining steps of the migration follow there.

In the short term, tempdev remains in blue-green mode after the rehearsals. The commit that turns on blue-green mode for `tempdev` in step 11 is therefore part of the preparatory PR, as are `deployments/tempdev1` and `deployments/tempdev2`.

### Changes that also apply in stand-alone mode

1. Move the user tables into the `base` component, with `removed` and `import` blocks and an entry in `UPGRADING.rst`. On tempdev, the plans for the `base` and main components must import the tables and forget them, respectively, without destroying or recreating them. The remaining steps depend on this one.

2. Add the `X-Azul-Deployment` header to `AzulChaliceApp.standard_headers()`. On tempdev, both a regular response and a `404` response from API Gateway must carry the header.

3. Capture the base URL of the request in the state of the manifest's Step Functions execution, and include it in the manifest hash. Unit tests, and on tempdev, the file URLs in a curl manifest must remain the same.

4. Move the GitLab configuration into the `.gitlab` directory, with the templates, `stand-alone.yml`, the stub and the freshness check in GitHub CI. On tempdev, after the project setting of its GitLab instance is changed, the pipeline must be the same as before.

### Code for blue-green mode

5. The configuration: `azul_blue_green_mode` and `config.blue_green_mode`, the role determined by the name of the deployment, the use of the deployment's name for the user tables, the APAT key and the OAuth client secret, the unit test that keeps the instance files in sync, and `deployments/tempdev1` and `deployments/tempdev2`. Unit tests only.

6. Alias mode for the main and `base` components, including the `removed` blocks for the base path mappings. On tempdev, render the configuration of the alias with the mode turned on locally and run `terraform plan`, without applying it. The plans must keep the floating domain names, the user tables and the APAT key, and destroy everything else. Should they recreate anything, the design must be corrected before any further code is written.

7. `scripts/manage_deployment.py`, with its `go_live` and `rest` subcommands and the corresponding `make` targets, the SSM parameter that says which instance is live, and the `detach` and `attach` subcommands with the provisioners on the stages of instances that run them. The boundary policy of the `gitlab` component must allow the GitLab instance to read and write the parameter. The first real test of the subcommands is in step 10.

8. `blue-green.yml`, with the alias jobs and their short-circuit, the manual `deploy_browser` job, the `state` stage and the `resource_group`, as well as the stub's pattern for the instance branches. The `azul_shared_deployments` override on the runner of tempdev's GitLab instance must be updated manually to include `tempdev1` and `tempdev2`.

9. Log forwarding by both instances, with the `removed` block for the notification configuration of the logs bucket in the alias mode of the main component (see *Log forwarding*). A unit test must show that the indexer app can be imported without the endpoint of the OpenSearch domain in the environment. Unit tests only. The first real test is in step 10.

### Rehearsals on tempdev

10. Steps 2 and 3 of the migration. Register the redirect URIs of the Swagger UI of both instances with the OAuth client of tempdev, and check that signing in to the Swagger UI of `tempdev1` works. Apply `tempdev1.base` locally and, since tempdev's catalogs require access to TDR, give its GCP service accounts access as described in step 4 of *2. Promote and bring up `anvilprod1` as the standby instance*: registration with SAM, membership in the groups `azul-anvil-dev` and `azul-anvil-public-dev`, and the role "Writer" in the Terra workspace `azul-requester_pays-tempdev`. Push `tempdev1` to tempdev's GitLab instance, check that the alias jobs short-circuit, and reindex. The deploy must point the notification configuration of the logs bucket, which is still in the Terraform state of the legacy instance, at the forwarders of `tempdev1`, and the forwarded logs must appear in the log groups of `tempdev1`. Run the `go_live` job, observing the `X-Azul-Deployment` header and the timing of the switch. Roll back to the legacy instance with `update-base-path-mapping` and by deleting the SSM parameter, and run the `go_live` job again.

11. Step 5 of the migration. Empty the mirror buckets of the legacy instance, commit the change of `azul_blue_green_mode` in `deployments/tempdev/environment.py`, push `tempdev1` and run the `deploy_browser` job. This applies the plans checked in step 6. Alias mode must forget the notification configuration of the logs bucket rather than destroy it, so that `tempdev1` keeps forwarding the logs. Remove the entries for `develop` and for any other branch from the `azul_shared_deployments` override on the runner of tempdev's GitLab instance, leaving only those of the instance branches. Otherwise, pushing another branch to that instance would run the pipeline of stand-alone mode against the alias, as if it were a full deployment. Without the entries, the pipeline of any branch other than an instance branch fails before deploying anything. The override of anvilprod's runner doesn't need this change, because it maps other branches to `hammerbox`, and the `anvilprod` branch is retired. On tempdev, the mirror buckets of the legacy instance were already empty, so the rehearsal didn't exercise emptying them. The `deploy_alias` job destroyed them without error. Log forwarding was implemented after this rehearsal, whose alias mode therefore destroyed the forwarders of the legacy instance and the notification configuration, so the rehearsal didn't exercise the `removed` block for the latter either (see step 2 of *5. Enable blue-green mode via hotfix*).

12. Step 6 of the migration. Apply `tempdev2.base` locally and give its GCP service accounts access, as in step 10. tempdev doesn't use promotion PRs, so push `tempdev2` to tempdev's GitLab instance instead, reindex, and run the `go_live` and `deploy_browser` jobs. Roll back during the QC period by running the `go_live` job in the latest `tempdev1` pipeline, switch forward again, and run the `rest` job in the latest `tempdev1` pipeline. Wake `tempdev1` with a push. Each deploy of an instance must point the notification configuration of the logs bucket at the forwarders of that instance, and resting `tempdev1` must leave its forwarders and the notification configuration in place. Then push `tempdev2`, which is live at that point, once more for an in-place deployment. For that push, use a change to the API definition, so that the stage of the live instance is replaced, and check that the provisioners detach and reattach the floating mappings, and how long the floating names are unavailable (see *Replacing the stage of the live instance*).

### Merging into `develop`

13. The generator of the PR templates, with the instance branches as target branches, the blue-green variants of promotions and hotfixes, and the new `reindex:` labels. tempdev doesn't use promotions, so this step can't be rehearsed there. Once the `anvilprod` branch is retired, every PR targets `anvilprod1` or `anvilprod2`, so the templates for these must reach anvilprod with the preparatory PR, or before it. The migration itself doesn't need them, since its hotfixes are committed directly to `anvilprod1`.

14. The preparatory PR, with whatever of steps 1 through 9 and 13 wasn't merged into `develop` separately, and with the configuration of anvilprod's instances: `deployments/anvilprod1` and `deployments/anvilprod2`, with their `base` components, which set `azul_blue_green_mode` to `1`, and the entries of the instance branches in `azul_shared_deployments`, in `environment.py` and in the override of GitHub CI. Step 5 adds the same for tempdev, except for the override of GitHub CI, which only matters for PRs that target an instance branch.


## Appendix

### Why not use DNS alias records

Switching the floating names by repointing DNS alias records doesn't work with edge-optimized API Gateway custom domain names. A custom domain name can exist only once, so both instances can't own `service.explore.anvilproject.org`. CloudFront also routes by the `Host` header, so a request for the floating name reaching the distribution of `service.1.…` would most likely be rejected. This hasn't been tested, but the existing DRS alias also needed a custom domain name of its own, not just a DNS record.

Switching the base path mapping (`update-base-path-mapping` with patch operations on `/restapiId` and `/stage`) avoids that problem. It doesn't depend on DNS TTLs, takes effect within about 80 seconds (see *Switching the base path mappings*), and switching back is the same operation.

### How we tested the base path mapping switch

The switch was tested on 2026-11-25 in tempdev, by switching the mapping of `service.temp.gi.ucsc.edu` from the service's REST API to the indexer's and back with `update-base-path-mapping`, while two pollers requested `/openapi.json` twice per second, one from a laptop and one from a CloudShell in `us-west-1`, and recorded which app answered:

| | Laptop | CloudShell |
|---|---|---|
| To indexer: first response from the new API | +40 s | +41 s |
| To indexer: last response from the old API | +67 s | +73 s |
| Back to service: first response from the new API | +43 s | +44 s |
| Back to service: last response from the old API | +80 s | +75 s |
| Failed requests | 0 of about 2,000 | 0 of 2,315 |

Both locations saw nearly the same timing.

The pollers must stay below the WAF's rate limit of 1,000 requests per IP in 5 minutes. A first attempt at 10 requests per second per poller was blocked with `429` responses and yielded no data.

### How we tested replacing a stage

On 2026-11-28, in tempdev, a base path mapping that Terraform doesn't manage, standing in for a floating mapping in blue-green mode, was added to `indexer.temp.gi.ucsc.edu` with the base path `experiment`, pointing at the indexer's stage. A targeted `terraform apply -replace=aws_api_gateway_deployment.indexer` then destroyed the stage's canonical mapping, method settings and WAF association, and failed when it tried to delete the stage:

```
BadRequestException: Deleting stage tempdev failed. Please remove all base path mappings related to the stage in your domains: indexer.temp.gi.ucsc.edu
```

After the extra mapping was deleted, the same apply succeeded. A poller requesting `/health/basic` every two seconds got mostly `403` responses, interspersed with a few `200` responses, for about a minute, until the recreated canonical mapping had propagated.

How often deploys replace the stages of a stable deployment can be determined from the `DeleteStage` events that CloudTrail records. In the account of anvilprod, the log group of the trail, which retains a year of events, shows that deploys from GitLab replaced the stages of `anvilprod` on 8 occasions between 2025-12-05 and 2026-11-20: 7 times the service's and 4 times the indexer's, both at once on two of those occasions.

### How we rehearsed going live

On 2026-11-29, step 10 of the implementation was rehearsed on tempdev. The `go_live` job in the pipeline of `tempdev1` switched the floating names of tempdev from the legacy instance to `tempdev1`. The mappings were then pointed back at the legacy instance with `update-base-path-mapping`, the SSM parameter was deleted, and the `go_live` job ran again. A poller on a laptop requested `/health/basic` from both floating names every two seconds and recorded the `X-Azul-Deployment` header of each response:

| Switch | First response from the new target | Last response from the old target |
|---|---|---|
| `go_live` to `tempdev1` | +37 s to +40 s | +68 s to +72 s |
| Rollback to the legacy instance | +50 s to +54 s | +59 s to +64 s |
| `go_live` to `tempdev1` again | +49 s to +52 s | +64 s |

The ranges span the two floating names. None of the more than 900 requests failed. Each `go_live` job took a little over two minutes, most of it spent waiting for its own poll to see 15 consecutive rounds of responses from `tempdev1`.

### How we rehearsed the second instance

On 2026-11-29 and 2026-11-30, step 12 of the implementation was rehearsed on tempdev. A poller on a laptop requested `/version` from `service.temp.gi.ucsc.edu` and recorded the `X-Azul-Deployment` header of each response. The times are relative to the moment the `go_live` job changed the mappings:

| Switch | First response from the new instance | Last response from the old instance | `go_live` done |
|---|---|---|---|
| `go_live` to `tempdev2` | +40 s | +74 s | +96 s |
| Rollback to `tempdev1` | +45 s | +73 s | +109 s |
| `go_live` to `tempdev2` again | +40 s | +75 s | +99 s |

For the first switch, the poller sent ten requests per second, exceeded the WAF's rate limit of 1,000 requests per IP in five minutes, and the old instance answered its last requests with `429` responses. For the other two, it sent two requests per second, and none of its 640 requests failed.

The first deploy of `tempdev2` was followed by about 20 seconds of `403` responses at its own names, which the integration test ran into. The `rest` job took about 18 minutes and destroyed 92 resources of `tempdev1`. Waking `tempdev1` created a new OpenSearch domain in 13.5 minutes, which refused connections for several more, so that the `deploy` job failed reading the node IDs for the CloudWatch dashboard, and succeeded when retried.

An in-place deploy to `tempdev2` with a throwaway route, which changed the API definition of both apps, replaced the stages of the live instance. The `detach` provisioners removed the floating mappings, and the `attach` provisioners recreated them 27 seconds later. Requests to `service.temp.gi.ucsc.edu` didn't fail while the mapping was gone. Starting 16 seconds after the mapping was recreated, 66 of 111 requests over the following 55 seconds got `403` responses, with at most seven failures in a row. None of the other 5,183 requests failed. The `wait_ready` step of the `deploy` job then waited 81 seconds for `tempdev2` to answer at its own names.

The next deploy to `tempdev2` removed the throwaway route, which replaced the stages again. This time, the `attach` provisioners recreated the floating mappings 38 seconds after the `detach` provisioners removed them, and the removal took effect first: starting 36 seconds after the mapping of `service.temp.gi.ucsc.edu` was removed, 114 of 170 requests over the following 85 seconds got `403` responses, among them 67 in a row, about 33 seconds without a single successful request. None of the other 5,230 requests failed. In both deploys, the floating names were unavailable for about as long as they are when a deploy replaces the stage in stand-alone mode (#8520).

The same deploy rehearsed log forwarding (step 9 of the implementation). The logs of tempdev hadn't been forwarded since step 11, when alias mode destroyed the forwarders of the legacy instance and the notification configuration of the logs bucket. The deploy created the forwarders of `tempdev2`, without the endpoint of the OpenSearch domain in their environment, and pointed the notification configuration at them, and the forwarded logs appeared in their log groups within minutes. Waking `tempdev1` then pointed the configuration at the forwarders of `tempdev1`, and resting it destroyed its other Lambda functions, but neither its forwarders nor the configuration. Three quarters of an hour after `tempdev1` had come to rest, its forwarders forwarded 400 records of ALB logs and 89 of S3 server access logs in ten minutes.

### Which code builds URLs outside of a request

A search of `src/` and `lambdas/` for every use of `base_url`, `self_url`, `lambda_endpoint`, `service_endpoint`, `indexer_endpoint`, `drs_endpoint`, `drs_domain` and `api_lambda_domain` found the following uses outside of a request. Code outside of a request comprises the indexer's SQS handlers, the manifest Step Functions Lambda, the scheduled health check and the log forwarders.

| Use | Context | Reaches users | Assessment |
|---|---|---|---|
| `Controller._file_url`, via the compact and curl manifest generators | Step Functions | yes | Fixed by capturing the request's base URL for the manifest generation |
| `HealthController._api_endpoint` and `HealthController._lambda` | scheduled health check | no | Checks the instance itself, so the canonical names are correct |
| `AzulClient`, for the indexer endpoint | operator scripts, integration test, reindex | no | The canonical names are correct |
| `DSSBundle.drs_uri` and `dss_drs_object_uri` | indexing, DRS | yes | Only used by the DSS repository plugin, which no deployment uses |
| `FedRAMPInventoryService` | scheduled GitLab job | no | Compliance inventory, which may need to list the names of both instances |

Every other use builds URLs from the `Host` header of the current request. Mirror URIs are S3 URIs, and the DRS URIs that the TDR repository plugins put into the index are TDR's. The search would miss a URL built from a hard-coded host name.
