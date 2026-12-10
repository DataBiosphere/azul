# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## H: `/user/authorize` fails with a 500 without a refresh token

`TokenForCodeResponse` requires a refresh token (`src/azul/oauth2.py:81`), so
`token_for_code` fails a plain assertion on a response without one
(`src/azul/oauth2.py:167`), which `_authorize` re-raises
(`src/azul/service/user_controller.py:570`). Google only returns a refresh token
if the client passes `access_type=offline` and, after the first authorization,
`prompt=consent`. A client that doesn't gets an `AssertionError` and a 500. This
should be a 401 or a 403, which one is undecided. Not filed.


## H: `/user/authorize` answers an outage at Google with a 400

Inferred from the code, not tested. `token_for_code` asserts with `R` that
Google's token endpoint responded with a 200
(`src/azul/oauth2.py:165`), and `_authorize` turns every `R` assertion into a
400 (`src/azul/service/user_controller.py:570`). A 5xx from Google therefore
yields a 400, which blames the client and trips no alarm. It should be a 5xx.
An authorization code that Google rejects, because it expired or was already
used, should still yield a 400. Not filed.


## M: Derive the message of a documented error from its docstring

The OpenAPI spec already takes the description of each case of a 401 or 403
from the docstring of its exception class (`DocumentedError`,
`src/azul/chalice.py:144`), but the message in the response body is still a
string hard-coded in the class's `__init__` or in a mixin, and different cases
sometimes share one, like the two cases that use the mixin
`RepositoryRejectedAccessTokenError` (`src/azul/chalice.py:303`). Deriving the
message from the docstring as well would collect all of a case's text in one
place, give each case a distinct message, and make most leaf `__init__` methods
unnecessary. Some conventions need to be settled first:

- how a dynamic detail is added to the docstring, like the message that
  `RequesterPaysRequiredError` (`src/azul/service/repository_controller.py:81`)
  forwards from the DRS server, or the name of the contract in
  `UnacceptedContractError` (`src/azul/service/index_controller.py:128`)

- whether the sentence that the mixin `ReauthorizationRequiredError`
  (`src/azul/chalice.py:337`) appends moves into the docstrings of the classes
  that use it, and thereby into the spec

- what a message makes of Markdown, like backticks and the link in the
  description of `UnacceptedContractError`, which only the controller can
  provide

Further considerations: without a cause, `_error_description`
(`src/azul/chalice.py:232`) is the message, and `rfc6749_nqschar` substitutes
`'` for `"` and `/` for `\` in it, so a test should keep those out of
docstrings, for the challenge to match the body. Docstrings would become a
runtime dependency, missing under `python -OO`. Messages would grow from a few
words to one or two sentences. Many unit tests and the integration test compare
messages. Not filed.


## M: Rename APAT to API token (APIT)

Both the personal access token (APAT) and the OAuth 2.0 access token use the
term "access". The APAT should be called an API token, abbreviated APIT. The
term occurs on about 390 lines, mostly in `src/azul/service/user_service.py`,
`src/azul/service/user_controller.py` and `test/service/test_user_controller.py`,
including class names like `UnverifiedPersonalAccessTokenAuthentication` and
`InvalidPersonalAccessTokenError`, as well as the descriptions in the OpenAPI
spec. The paths of the endpoints, `/user/token` and `/user/revoke`, don't contain
the term, but the value `api_token` of the parameter `type` of `/user/token`
already uses the new one. APATs are on `prod` and `anvilprod`, so the rename
changes a released API. Not filed.


## M: The `/user` endpoints verify the access token in the handler

`ServiceController._authentication` (`src/azul/service/controller.py:334`)
verifies an access token before the handler runs, and translates
`InvalidAccessTokenError` and `RejectedAccessTokenError` into an
`InvalidBearerTokenError`. `UserController` derives from `Controller` instead,
by way of the response controller mixins, and `Controller._authentication`
(`src/azul/chalice.py:1602`) doesn't verify. The token
is verified by the `UserService` method that the handler calls, through
`_verify_user_access_token` (`src/azul/service/user_service.py:621`), and
`_rejecting_unusable_token` (`src/azul/service/user_controller.py:725`)
translates the same two exceptions a second time.
Verifying the token upfront, as `ServiceController` does, would remove the
duplicate and leave the context manager with the cases of a service account
and an unknown user. Not filed.


## M: A rotated refresh token is ignored

When Google returns a new refresh token while Azul refreshes an access token,
Azul keeps using the one stored by the last `/user/authorize`. It should store
and use the new one. That write would go through `_update_user`, and it bears on
`authorization_time`, which currently doubles as the time the stored refresh
token was issued. Whether Google rotates refresh tokens for Azul's client type
is unverified. Not filed.


## M: How this branch refers to #8500

This branch implements the fix proposed in #8500, and
`test_repository_deauthorized_apat` covers the responses that the issue
expects, but none of the branch's commits cite the issue. Which of them should
cite it, and whether the PR should link #8500 in addition to #452, so that it
closes both, is undecided.


## M: Limit the expiration of APATs to 7 days

APATs expire 30 days after they are minted (`_apat_expiration`,
`src/azul/service/user_service.py:369`). Lowering that to 7 days would limit to
a week how long the victim's logins can revive an APAT minted with a stolen
access token (see "APATs revived by the victim's logins" below). It would also
shorten the life of the command line of a `curl` manifest, which embeds an APAT
that the manifest controller mints automatically
(`src/azul/service/manifest_controller.py:643`). The OpenAPI spec doesn't
mention the lifetime. Not filed.


## M: Document on #452 the limits of the mitigation

An APAT minted with a stolen access token outlives the session of that token
(see "APATs revived by the victim's logins" below). Together with the shorter
expiration above, this branch mitigates that as far as is possible without the
cooperation of the Data Browser. Closing the gap further would mean only minting
an APAT within a short time after the login that started the token's session,
say 15 minutes, both in `/user/token` and in the manifest controller. The Data
Browser, and any other UI, would then have to be modified to send the user
through the authorization code flow again before requesting an APAT or a `curl`
manifest. #452 should document this, and that it wasn't done. Not done.


## L: The indexer's OpenAPI spec omits authentication

Inferred from the generated spec and the code, not tested. The indexer
authenticates requests by their HMAC signature (`_authenticate`,
`lambdas/indexer/app.py:104`, through `auth_from_request`,
`src/azul/hmac.py:54`), but its spec declares no security scheme and no
security requirements, globally or for any of its 16 operations. Older than this
branch. Not filed.


## L: Exception classes named `…Exception`

Most of Azul's exception classes end in `Error`, as is the convention in Python,
but 14 end in `Exception`, outside of `attic/`:

- `DRSStatusException` (`src/azul/drs.py:494`)
- `LimitedTimeoutException` (`src/azul/http.py:314`)
- `TooManyRequestsException` (`src/azul/http.py:320`)
- `IndexExistsAndDiffersException` (`src/azul/indexer/index_service.py:112`)
- `EventualConsistencyException` (`src/azul/indexer/index_service.py:1006`)
- `NotInLambdaContextException` (`src/azul/resources.py:85`)
- `BadArgumentException` (`src/azul/service/__init__.py:17`)
- `SchemaUpdateException` (`src/azul/service/avro_pfb.py:663`)
- `UnknownUserException` (`src/azul/service/user_service.py:224`)
- `ServiceAccountException` (`src/azul/service/user_service.py:231`)
- `TerraClientException` (`src/azul/terra.py:288`)
- `TerraStatusException` (`src/azul/terra.py:307`)
- `TerraNameConflictException` (`src/azul/terra.py:314`)
- `TerraConcurrentModificationException` (`src/azul/terra.py:321`)

Renaming `UnknownUserException` to `UnknownUserError`, and
`ServiceAccountException` to `ServiceAccountError`, was tried on this branch and
undone. Older than this branch. Not filed.


## L: APATs revived by the victim's logins

A deviation from the design in #452. An APAT is suspended while the user's most
recent login is past the reauthorization limit. A login by the legitimate user
therefore revives APATs an attacker minted, up to the APATs' 30-day expiration
(`_apat_expiration`, `src/azul/service/user_service.py:369`). Accepted so far,
not revisited.


## L: Revoked APATs can become valid again

Inferred from the code, not tested. A user item that expires and is recreated by
a new login starts over with `min_jti = max_jti = 0`
(`src/azul/service/user_service.py:479`). Once the user has minted n new APATs,
every unexpired older APAT with a jti below n passes the check in
`exchange_token` (`src/azul/service/user_service.py:1021`), revoked ones
included. Possible fixes: jtis that are never reused, or checking `iat` against
a stored value. Not filed.


## L: A revoked authorization yields misleading errors for APATs

When Google rejects the user's stored refresh token, or the access tokens in the
APAT session, most likely because the user's authorization was revoked,
requests authenticated with the user's APATs got responses that misrepresented
the cause and didn't name the remedy. `exchange_token` checks a cached access
token with Google again only after `reverification_interval`
(`src/azul/service/user_service.py:375`), so a revocation can go unnoticed for
up to five minutes. Filed as #8500. This branch implements all five parts of the
fix proposed there. The reproduction in the issue hasn't been repeated against
this branch.
