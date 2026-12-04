# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## Rules for service account access tokens

The premise: every endpoint outside `/user` accepts a service account's access
token, and the `/user` endpoints reject it because they only apply to users.
The rules have yet to be written down and enforced. Current behavior:

- `/user/revoke` responds with a 403, "Cannot revoke without having authorized
  this application" (`src/azul/service/user_controller.py:609`)

- The other `/user` endpoints respond with a 401, "Valid access token required"

- All other endpoints authenticate the token. The registered-access summary is
  the exception in effect: it treats a missing user item as an unaccepted
  contract and responds with a 403, "Registered access requires the acceptance
  of the current version of contract …"
  (`src/azul/service/index_controller.py:542`). A service account can't accept
  a contract because `PATCH /user` is one of the `/user` endpoints. Whether
  that is intended is open.

A generalization of the 403 to all `/user` endpoints was implemented and then
discarded, pending the rules.

The rules:

1) Invalid access tokens should be rejected with a 401. This includes invalid
   service access tokens. The response should include the following header:

   WWW-Authenticate: Bearer error="...", error_description="..."

   where `error` is type(e).__name__ and `error_description` is str(e), and `e`
   is the underlying exception. We may need to subclass UnauthorizedError to 
   add attributes for error and error_description.

2) Once a service access token makes it past validation, the /user endpoints
   should reject it with a 403.

3) The current behavior of the registered-access summary is OK.



## Wording of the 401 on `/user` endpoints

Two descriptions still say "the user has not completed the authorization code
flow":

- the list of 401 causes for `/user/reauthorize`
  (`src/azul/service/user_controller.py:379`)

- `_user_error_responses` (`src/azul/service/user_controller.py:672`)

The recommendation was to drop that clause or to list the causes positively.
Undecided.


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
