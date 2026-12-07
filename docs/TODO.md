# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## A documented 401 or 403 case can be a string

The controller mixins that document the causes of a 401 and a 403
(`HasUnauthorizedResponses` and `HasForbiddenResponses`,
`src/azul/service/controller.py`) accept a case either as a string or as an
exception class, which `_unauthorized_cases` maps to a description. For
consistency, every case should have an exception class of its own, even one
raised at a single site, and the string cases should go, both the attributes
like `_missing_token` and `_repository_forbidden`, and the strings written
inline. A case's class would be the most specific exception that occurs only in
that case: the exception the controller translates, if any, or else the one it
raises. Existing classes cover the unexpected token syntax
(`UnexpectedBearerTokenSyntaxError`), the repository's rejection of the token
(`RepositoryRejectedBearerTokenError`), the repository's refusal of access
(`RepositoryForbiddenError`) and the token of a service account
(`ServiceAccountException`). New ones are needed for the unsupported scheme
(`lambdas/service/app.py:297`), raised as a `MissingBearerTokenError`, the
unaccepted APAT, raised as a `ForbiddenError` at two sites
(`src/azul/chalice.py:1314` and `src/azul/service/user_controller.py:731`),
which could share one class, the unaccepted contract
(`src/azul/service/index_controller.py:585`) and the registered access limited
to identities that exclude the user
(`src/azul/service/index_controller.py:574`). Whether the missing token for
registered access (`src/azul/service/index_controller.py:572`) is a case of its
own, or the same as `_missing_token`, is undecided. The 403 for the excluded
identity isn't documented at all, and neither are the 403s for requester pays
(`src/azul/service/repository_controller.py:358`) and for filtering by
inaccessible sources (`src/azul/filters.py:630`). Since a 403 carries no
challenge, the new 403 classes would derive from `ForbiddenError`, not from
`BearerChallengeError`. Not filed.


## Two 403s are undocumented

Inferred from the code, not tested. Two 403s that the service raises aren't
documented in its OpenAPI spec. One is raised when the repository's DRS server
requires requester pays for a file's download
(`src/azul/service/repository_controller.py:358`), the other when a filter names
a source that the user can't access (`src/azul/filters.py:630`). Both are raised
as a plain `ForbiddenError`. Which endpoints reach the second hasn't been
traced. With "A documented 401 or 403 case can be a string" fixed, each would
need an exception class of its own, and a description in the 403 response of
each endpoint that reaches it. Older than this branch. Not filed.


## Derive the message of a documented error from its docstring

The OpenAPI spec already takes the description of each case of a 401 or 403
from the docstring of its exception class (`DocumentedError`,
`src/azul/chalice.py:142`), but the message in the response body is still a
string hard-coded in the class's `__init__`, and siblings often share one, like
the five subclasses of `InvalidBearerPersonalAccessTokenError`
(`src/azul/chalice.py:323`). Deriving the message from the docstring as well
would collect all of a case's text in one place, give each case a distinct
message, and make most leaf `__init__` methods unnecessary. Some conventions
need to be settled first:

- how a dynamic detail is added to the docstring, like the message that
  `RepositoryRejectedBearerTokenError` (`src/azul/chalice.py:286`) forwards from
  the DRS server, or the name of the contract in `UnacceptedContractError`
  (`src/azul/service/index_controller.py:128`)

- whether the sentence that `ReauthorizationRequiredError`
  (`src/azul/chalice.py:366`) appends moves into the docstrings of its
  subclasses, and thereby into the spec

- what a message makes of Markdown, like backticks and the link in the
  description of `UnacceptedContractError`, which only the controller can
  provide

Further considerations: without a cause, `error_description`
(`src/azul/chalice.py:217`) is the message, and `rfc6749_nqschar` rejects `"`
and `\` in it, so a test should keep those out of docstrings. Docstrings would
become a runtime dependency, missing under `python -OO`. Messages would grow
from a few words to one or two sentences. Many unit tests and the integration
test compare messages. Not filed.


## The indexer's OpenAPI spec omits authentication

Inferred from the generated spec and the code, not tested. The indexer
authenticates requests by their HMAC signature (`_authenticate`,
`lambdas/indexer/app.py:104`, through `auth_from_request`,
`src/azul/hmac.py:54`), but its spec declares no security scheme and no
security requirements, globally or for any of its 16 operations. Older than this
branch. Not filed.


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
