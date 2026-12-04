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
