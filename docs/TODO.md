# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## The indexer's OpenAPI spec omits authentication

Inferred from the generated spec and the code, not tested. The indexer
authenticates requests by their HMAC signature (`_authenticate`,
`lambdas/indexer/app.py:104`, through `auth_from_request`,
`src/azul/hmac.py:54`), but its spec declares no security scheme and no
security requirements, globally or for any of its 16 operations. Older than this
branch. Not filed.


## Authentication errors and their challenges

Section 15.5.2 of RFC 9110 says that a 401 MUST carry a `WWW-Authenticate`
header, and section 3.1 of RFC 6750 assigns a status and an error code to each
way a request can fail to authenticate with a bearer token. Azul deviates from
both, and the two have to be fixed together, since the error code is part of
the challenge.

Only the 401s raised as `InvalidBearerTokenError` (`src/azul/chalice.py`) carry
a challenge. Those raised by the middleware and the plain `UnauthorizedError`s
have none: for a missing token on the `/user` endpoints, for example, or for an
unusable personal access token on the repository endpoints. The documentation
of the 401 responses nevertheless promises the header whenever this application
rejected the bearer token (`InvalidBearerTokenError.headers_spec`). Every 401
should carry at least a bare `Bearer` challenge.

The middleware (`_authenticate`, `lambdas/service/app.py:275`) also deviates
from RFC 6750 in its statuses and error codes:

- An `Authorization` header that isn't two words gets a 401. It should get a
  400 with `error="invalid_request"`, for a malformed request.

- A token with an unexpected syntax gets a 401 without a challenge. It should
  carry `error="invalid_token"`.

- A scheme other than `Bearer` gets a 401, which is right. The RFC treats it
  like a missing token, so the challenge should carry no error code.

Finally, the `error` attribute of the challenges that are sent holds the name of
an exception class, not one of the RFC's error codes. Rule 1 for access tokens
put it there. One option is the RFC's code in `error` and the class name in
`error_description`.


## TDR's refusals get the default challenge

Inferred from the code, not tested. `UserCredentialsProvider.insufficient_access`
(`src/azul/terra.py:257`) returns a plain `UnauthorizedError`, which the TDR
client raises when TDR answers a request made with a user's access token with a
401 or 403 (`_check_response`, `src/azul/terra.py:593`), when a snapshot isn't
visible to the user (`_lookup_source`, `:426`), and when BigQuery refuses access
(`check_bigquery_access`, `:444`). The resulting 401 reaches the service's
fallback (`_default_challenge_middleware`, `src/azul/chalice.py`), which adds a
bare `Bearer` challenge and logs a warning. A 401 from TDR should carry
`error="invalid_token"`, and a lack of access would rather be a 403, possibly
with `error="insufficient_scope"`. The documented 401 cases don't mention it
either. Related to #4463, which concerns Azul conflating 401 and 403. Which
service endpoints reach this path hasn't been traced.


## Exception classes named `…Exception`

Most of Azul's exception classes end in `Error`, as is the convention in Python,
but 14 end in `Exception`, outside of `attic/`:

- `DRSStatusException` (`src/azul/drs.py:477`)
- `LimitedTimeoutException` (`src/azul/http.py:314`)
- `TooManyRequestsException` (`src/azul/http.py:320`)
- `IndexExistsAndDiffersException` (`src/azul/indexer/index_service.py:112`)
- `EventualConsistencyException` (`src/azul/indexer/index_service.py:1006`)
- `NotInLambdaContextException` (`src/azul/resources.py:85`)
- `BadArgumentException` (`src/azul/service/__init__.py:17`)
- `SchemaUpdateException` (`src/azul/service/avro_pfb.py:663`)
- `UnknownUserException` (`src/azul/service/user_service.py:214`)
- `ServiceAccountException` (`src/azul/service/user_service.py:221`)
- `TerraClientException` (`src/azul/terra.py:268`)
- `TerraStatusException` (`src/azul/terra.py:272`)
- `TerraNameConflictException` (`src/azul/terra.py:279`)
- `TerraConcurrentModificationException` (`src/azul/terra.py:286`)

Renaming `UnknownUserException` to `UnknownUserError`, and
`ServiceAccountException` to `ServiceAccountError`, was tried on this branch and
undone. Older than this branch. Not filed.


## A builtin `PermissionError` becomes a 401

Inferred from the code, not tested. The source controller turns any
`PermissionError` from listing the sources into a 401 saying that the repository
rejected the access token, by raising `RepositoryRejectedBearerTokenError`
(`src/azul/service/source_controller.py:48` and
`src/azul/service/source_controller.py:76`). `PermissionError` is a builtin
subclass of `OSError` that Python raises for `EACCES` and `EPERM`, among others,
so a bug or a misconfiguration under `list_sources` or `list_source_ids` would be
reported as a client problem instead of a 500 that trips an alarm. Of the two
deliberate raises, only the one for a token that SAM rejects
(`src/azul/terra.py:371`) is about the token. The other one, for an unsupported
kind of authentication (`src/azul/plugins/repository/tdr.py:159`), suggests a bug
in Azul, and whether any path reaches it hasn't been checked. The SAM case should
raise a dedicated exception that the controller catches and passes as the
`cause` of the `RepositoryRejectedBearerTokenError`, whose constructor takes no
`cause` so far. The TDR case should become an assertion if it is unreachable.
Passing the builtin as the `cause` would put `('Unsupported authentication',
<class '…'>)` into the challenge. Related to "TDR's refusals get the default
challenge" and "The repository's DRS 401 differs from the source controller's".
Not filed.


## The repository's DRS 401 differs from the source controller's

Inferred from the code, not tested. When the repository's DRS server answers a
request for a file's download URL with a 401, the repository controller raises
a plain `InvalidBearerTokenError` with the message of the `DRSStatusException`
(`src/azul/service/repository_controller.py:350`), which reads `Unexpected
response from <url>` (`src/azul/drs.py:480`). When the repository rejects the
access token while the sources are listed, the source controller raises a
`RepositoryRejectedBearerTokenError` instead, whose message is `Access token
rejected by repository`. Both cases are the repository rejecting the access
token, so both should raise `RepositoryRejectedBearerTokenError`, the DRS case
possibly with the `DRSStatusException` as the `cause`. The current message also doesn't
state what's wrong, and it exposes the URL of the DRS server. Not filed.



## An unaccepted kind of token gets a 401 or a 403

An endpoint that doesn't accept the kind of token in the request rejects it
with either status. A controller that doesn't accept APATs answers one with a
401 and `error="invalid_token"` (`_authentication`, `src/azul/chalice.py:1279`).
`UserController` accepts APATs (`src/azul/service/user_controller.py:98`), only
to answer them with a 403 (`_access_token`,
`src/azul/service/user_controller.py:731`), and it answers the access token of a
service account with a 403 as well (`_rejecting_unusable_token`,
`src/azul/service/user_controller.py:750`). In each case, the token is valid,
and a fresh token of the same kind wouldn't help, so all should be a 403. That
matches `insufficient_scope` in section 3.1 of RFC 6750 ("The request requires
higher privileges than provided by the access token"), whereas `invalid_token`
is meant for a token that is "expired, revoked, malformed, or invalid for other
reasons". The documentation of the 401 responses lists the unaccepted APAT
(`_unaccepted_personal_access_token`, `src/azul/service/controller.py:88`).

None of the 403s carries a `WWW-Authenticate` header. Read literally, section 3
of RFC 6750 requires the challenge whenever the request "does not contain an
access token that enables access to the protected resource", which would call
for `Bearer error="insufficient_scope"` on these 403s. Related to #4463, which
concerns Azul conflating 401 and 403. Not filed.


## Rename APAT to API token (APIT)

Both the personal access token (APAT) and the OAuth 2.0 access token use the
term "access". The APAT should be called an API token, abbreviated APIT. The
term occurs on about 250 lines, mostly in `src/azul/service/user_service.py`,
`src/azul/service/user_controller.py` and `test/service/test_user_controller.py`,
including class names like `UnverifiedPersonalAccessTokenAuthentication` and
`InvalidPersonalAccessTokenError`, as well as the descriptions in the OpenAPI
spec. The paths of the endpoints, `/user/token` and `/user/revoke`, don't contain
the term. Whether APATs have been promoted to `prod` hasn't been checked. Not
filed.


## The `/user` endpoints verify the access token in the handler

`ServiceController._authentication` (`src/azul/service/controller.py:294`)
verifies an access token before the handler runs, and translates
`InvalidAccessTokenError` and `RejectedAccessTokenError` into an
`InvalidBearerTokenError`. `UserController` derives from `Controller` instead,
whose `_authentication` (`src/azul/chalice.py:1249`) doesn't verify. The token
is verified by the `UserService` method that the handler calls, through
`_verify_user_access_token` (`src/azul/service/user_service.py:608`), and
`_rejecting_unusable_token` (`src/azul/service/user_controller.py:736`)
translates the same two exceptions a second time, with a different message.
Verifying the token upfront, as `ServiceController` does, would remove the
duplicate and leave the context manager with the cases of a service account
and an unknown user. Not filed.


## `UnknownSessionError` is documented with a cause that doesn't occur

Inferred from the code, not tested. The docstring of `UnknownSessionError`
(`src/azul/service/user_service.py:295`) names an access token obtained in
exchange for an APAT as the typical cause. No response hands such a token to a
client: the only controller that accepts APATs and exchanges them for access
tokens is `RepositoryController`, whose responses carry source specs or a download
location, and every `/user` endpoint answers an APAT with a 403. Only
`test_apat_session_token` (`test/service/test_user_controller.py:1490`) uses such
a token, obtained by calling `UserService.exchange_token` directly.

The causes that do occur are an access token obtained before the introduction of
sessions (`test_legacy_user`, `test/service/test_user_controller.py:1509`), and a
race in which a new authorization evicts or drops the token's session after the
request verified the token but before it looked up the session. The tokens of
such a session are unregistered only after the user item is written
(`_unregister_dropped_access_tokens`, `src/azul/service/user_service.py:1284`).

The documented 401 for this case, "The access token can't be traced back to an
authorization of this application by the user"
(`src/azul/service/controller.py:121`), describes neither cause precisely. The
message, currently "Access token cannot be exchanged", depends on how these are
resolved. Not filed.


## APATs revived by the victim's logins

A deviation from the design in #452. An APAT is suspended while the user's most
recent login is past the reauthorization limit. A login by the legitimate user
therefore revives APATs an attacker minted, up to the APATs' 30-day expiration
(`_apat_expiration`, `src/azul/service/user_service.py:346`). Accepted so far,
not revisited.


## Commit history

The commits of each set, session tracking and revocation, need to be numbered
so that each set becomes a split commit, `[a 1/N]` through `[a N/N]`.


## `/user/authorize` fails with a 500 without a refresh token

`authorize` reads `response['refresh_token']` unconditionally
(`src/azul/service/user_service.py:451`). Google only returns a refresh token if
the client passes `access_type=offline` and, after the first authorization,
`prompt=consent`. A client that doesn't gets a `KeyError` and a 500. This
should be a 401 or a 403, which one is undecided. Not filed.


## `/user/authorize` answers an outage at Google with a 400

Inferred from the code, not tested. `token_for_code` asserts with `R` that
Google's token endpoint responded with a 200
(`src/azul/oauth2.py:165`), and `_authorize` turns every `R` assertion into a
400 (`src/azul/service/user_controller.py:592`). A 5xx from Google therefore
yields a 400, which blames the client and trips no alarm. It should be a 5xx.
An authorization code that Google rejects, because it expired or was already
used, should still yield a 400. Not filed.


## A rotated refresh token is ignored

When Google returns a new refresh token while Azul refreshes an access token,
Azul keeps using the one stored by the last `/user/authorize`. It should store
and use the new one. That write would go through `_update_user`, and it bears on
`authorization_time`, which currently doubles as the time the stored refresh
token was issued. Whether Google rotates refresh tokens for Azul's client type
is unverified. Not filed.


## Revoked APATs can become valid again

Inferred from the code, not tested. A user item that expires and is recreated by
a new login starts over with `min_jti = max_jti = 0`
(`src/azul/service/user_service.py:457`). Once the user has minted n new APATs,
every unexpired older APAT with a jti below n passes the check in
`exchange_token` (`src/azul/service/user_service.py:969`), revoked ones
included. Possible fixes: jtis that are never reused, or checking `iat` against
a stored value. Not filed.


## A stored access token may have been revoked

`exchange_token` only checks the expiration of the stored access token, so a
token revoked by a logout breaks the user's APATs. Filed as #8500. Whether this
branch changes that hasn't been checked.
