# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## Documented 401 responses

Found by reading the code, not by sending requests. The descriptions of 400
responses may stay general, so they aren't listed here.

1) Three descriptions say "the user has not completed the authorization code
   flow": the 401 of `/user/revoke` (`src/azul/service/user_controller.py:300`),
   the list of 401 causes for `/user/reauthorize`
   (`src/azul/service/user_controller.py:375`), and `_user_error_responses`
   (`src/azul/service/user_controller.py:713`). The recommendation was to drop
   that clause or to list the causes positively. Undecided.

2) `/user/token` (`src/azul/service/user_controller.py:254`): the description
   lacks a user without a user item (`UnknownUserException`), and a token that
   belongs to no session, for example one issued before the deployment of this
   branch (`UnknownSessionError`). Its phrase "or the access token it was
   exchanged for, was completed more than {hours} hours ago" is garbled.

3) `/user/reauthorize` (`src/azul/service/user_controller.py:375`): the list of
   reasons lacks a token that belongs to no session (`UnknownSessionError`).

4) No 401 documents the `WWW-Authenticate` header that rule 1 added. OpenAPI
   can declare it under `headers` in the response object.

5) `/user/authorize` documents no 401, but a malformed `Authorization` header
   gets one from the middleware (`_authenticate`, `lambdas/service/app.py:275`).
   A client has no reason to send that header to this endpoint.

6) Outside `/user`, and older than this branch: the index endpoints
   (`src/azul/service/index_controller.py:432`, `:455`) and the repository
   endpoints (`src/azul/service/repository_controller.py:239`, `:255`) verify a
   token if one is sent, but don't document the 401 for an invalid one. The 401
   of the registered-access summary (`src/azul/service/index_controller.py:322`)
   only mentions a missing token.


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
