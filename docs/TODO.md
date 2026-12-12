# Open and flagged items

Collected on 2026-12-03 on branch `issues/hannes-ucsc/452-reauth-sessions`
(DataBiosphere/azul-private#452).


## H: A revoked authorization yields misleading errors for APATs

When Google rejects the user's stored refresh token, or the access tokens in the
APAT session, most likely because the user's authorization was revoked,
requests authenticated with the user's APATs got responses that misrepresented
the cause and didn't name the remedy. `exchange_token` checks a cached access
token with Google again only after `reverification_interval`
(`src/azul/service/user_service.py:375`), so a revocation can go unnoticed for
up to five minutes. Filed as #8500. This branch implements all five parts of the
fix proposed there. The reproduction in the issue hasn't been repeated against
this branch.


## H: API Gateway renames the `WWW-Authenticate` header

Observed on 2026-12-11 against `hannes.local` at bec31d8e0: a 401 response from
the service carried its challenge in a header named
`x-amzn-remapped-www-authenticate`, and had no `WWW-Authenticate` header. The
Lambda sets `WWW-Authenticate` (`AuthenticationError.to_response`,
`src/azul/chalice.py:254`, and `_default_challenge_middleware`,
`src/azul/chalice.py:719`), and the OpenAPI spec documents the header under that
name (`AuthenticationError.headers_spec`, `src/azul/chalice.py:215`, and
`InvalidBearerRequestError.headers_spec`, `src/azul/chalice.py:539`). A client
that follows RFC 6750 therefore won't find the challenge. The unit tests can't
notice, because they don't go through API Gateway. The challenges were
introduced on this branch. Not filed.

This is documented AWS behavior: for REST APIs, the table in "Amazon API Gateway
important notes"
(https://docs.aws.amazon.com/apigateway/latest/developerguide/api-gateway-known-issues.html)
marks `WWW-Authenticate` as remapped to `X-Amzn-Remapped-WWW-Authenticate` in
responses from every integration type, Lambda proxy included, with no
exceptions. AWS gives no reason. The removal of header remapping announced on
2023-06-14 concerned a different feature, client-controlled remapping of request
headers. Neither an HTTP API, which Chalice can't generate and which lacks
private endpoints, nor a CloudFront distribution of our own is a viable way
around it.

Fix: carry the challenge in a custom header named `Azul-WWW-Authenticate`
instead, in both places that set it. In the spec, document the header under
that name, explain that the standard `WWW-Authenticate` header can't be used
because API Gateway renames it, and tell clients to use the custom header
instead. `src/azul/terra.py` reads `WWW-Authenticate` from responses of other
services and is unaffected.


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


## M: How this branch refers to #8500

This branch implements the fix proposed in #8500, and
`test_repository_deauthorized_apat` covers the responses that the issue
expects, but none of the branch's commits cite the issue. Which of them should
cite it, and whether the PR should link #8500 in addition to #452, so that it
closes both, is undecided.


## M: Document on #452 the limits of the mitigation

An APAT minted with a stolen access token outlives the session of that token
(see "APATs revived by the victim's logins" below). Together with the expiration
of APATs after 7 days, this branch mitigates that as far as is possible without
the cooperation of the Data Browser. Closing the gap further would mean only
minting an APAT within a short time after the login that started the token's
session, say 15 minutes, both in `/user/token` and in the manifest controller.
The Data Browser, and any other UI, would then have to be modified to send the
user through the authorization code flow again before requesting an APAT or a
`curl` manifest. #452 should document this, and that it wasn't done. Not done.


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
therefore revives APATs an attacker minted, up to the APATs' 7-day expiration
(`apat_expiration`, `src/azul/service/user_service.py:369`). Accepted so far,
not revisited.
