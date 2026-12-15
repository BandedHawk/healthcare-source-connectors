# Connecting an identity provider to the control API

For the customer's identity administrator and platform administrator: what to set up in the identity provider,
what to set in the pipeline, where the control API is, and how to check it works. It is the step-by-step part of
[CONTROL-API-DEPLOYMENT.md](CONTROL-API-DEPLOYMENT.md): §3 there gives each setting, and §5 the permission mapping.
Who may hold which permission is [IDENTITY.md](IDENTITY.md) §4; the security official decides it, in writing,
before you start.

**What has been tried.** The control API has been run only with the harness's own token issuer
(`control-harness` `TestIssuer`). None of the providers in §4 has been connected to it in our environments. Their
steps follow the providers' documentation as of 2026-11; check them against your provider's current documentation,
and run §6 before real PHI.

## 1. What you are connecting

```
operator's workstation                    customer's network                  pipeline namespace
┌──────────────────────┐  1. sign in, MFA  ┌────────────────────┐
│ OIDC command-line    │ ────────────────► │ identity provider  │ ◄──── 4. key set (JWKS) ────┐
│ client (device code  │ ◄──────────────── │ (issuer)           │                             │
│ or code + PKCE)      │  2. access token  └────────────────────┘                             │
│                      │                   ┌────────────────────┐  5. re-encrypted  ┌─────────┴──────────┐
│ curl / scripts       │ ── 3. HTTPS ────► │ internal ingress   │ ────────────────► │ sdh-control-<stage>│
└──────────────────────┘  Bearer token     │ /pipelines/<p>/    │   Bearer token    │ 2 pods, port 8443  │
                                           │  stages/<s>/…      │                   └────────────────────┘
                                           └────────────────────┘
```

- **The identity provider** signs people in, enforces MFA, and issues a short-lived **access token** (a signed JWT)
  for the control API's **audience**, naming the person and their groups or app roles.
- **The control API** never sees a password. It checks the token's signature against the provider's published
  keys, and its issuer, audience, expiry and lifetime, and then grants what `sdh.control.permissions` lists for the
  token's roles. It makes no call to the provider per request; it fetches the key set when it needs it.
- **One registration serves every pipeline and stage.** All four stages of every pipeline can share one audience
  and one issuer. Give each pipeline its own groups only if different people run different pipelines.

The API takes tokens (`jwt` mode, for people) or client certificates (`mtls` mode, for automation); this document
covers tokens. Client certificates are CONTROL-API-DEPLOYMENT.md §3.2.

## 2. Where the control API is

There is no single control endpoint. **Each stage of each pipeline has its own control API**: a Deployment and a
Service named `sdh-control-<stage>` in the pipeline's namespace, on port 8443, TLS. The stages are `landing`,
`split`, `convert` and `transform`. Nothing outside the cluster can reach them until you expose them through your
internal ingress (CONTROL-API-DEPLOYMENT.md §2.2), which gives them one host name and a path per stage:

```
https://<control-host>/pipelines/<pipeline>/stages/<stage>/api/v1/<operation>
```

| | |
|---|---|
| `<control-host>` | the host name you give the ingress route, on your internal domain; resolvable only from the operators' path in (VPN, bastion or zero-trust access) |
| `<pipeline>` | the pipeline's name, as in its namespace and its settings (`${PIPELINE}` in `deploy/reference/`) |
| `<stage>` | `landing`, `split`, `convert` or `transform` |
| The contract | `GET …/api/v1/openapi.yaml` on any stage: every operation, its permission and its answers |
| A first call | `GET …/api/v1/status`, which needs only `pipeline.view` |

To find what a cluster has:

```bash
kubectl get deploy,svc -A \
  -l 'app in (sdh-control-landing,sdh-control-split,sdh-control-convert,sdh-control-transform)'
```

Before the ingress exists, a platform administrator can reach one stage from their own workstation with
`kubectl port-forward svc/sdh-control-split 8443:8443 -n <pipeline-namespace>` and call
`https://localhost:8443/api/v1/status`. The pod's certificate won't name `localhost`, so this is for setting up
only; people use the ingress.

## 3. Before you start

Decide, and write down in the change record:

1. **The audience:** one identifier for the control API, such as `sdh-control` or `api://sdh-control`. Some
   providers choose it for you (§4).
2. **The groups or app roles**, one for each line of the approved mapping (IDENTITY.md §4.2). The examples use
   `sdh-viewers`, `sdh-operators`, `sdh-data-shape`, `sdh-phi-export`, `sdh-break-glass`, `sdh-auditors`,
   `sdh-audit-admins`, `sdh-key-admins`, `sdh-data-admins` and `sdh-accounting-reviewers`, `sdh-fhir-loader` for
   the buyer's FHIR loader, a service identity (PIPELINE-ACCOUNTING.md §15), and for debug cases
   `sdh-debuggers`, `sdh-vendor-debuggers` and `sdh-debug-approvers` (SUPPORT-AND-DEBUG-ROLES.md §2). Each permission that needs four
   eyes needs at least two people.
3. **The principal claim:** the claim that names each person uniquely and is never given to anyone else. It is
   how the audit names them, and how their sealing keys are registered, so changing it later orphans both. Never
   an e-mail address or a login name that can be reused.
4. **The operators' client:** the command-line tool that gets tokens on the operators' workstations (§5). It is a
   **public client** (no secret), using the device authorization grant or the authorization code grant with PKCE.
5. **The control host name** and its internal certificate (CONTROL-API-DEPLOYMENT.md §2).

## 4. In the identity provider

Whatever the provider, the result must be an access token that:

| Claim | Must be | Pipeline setting |
|---|---|---|
| `iss` | exactly the issuer URI, including or omitting a trailing `/` exactly as the provider does | `sdh.control.auth.jwt.issuer-uri` |
| `aud` | the audience, alone or in a list; for Cognito, `client_id` instead (§4.4) | `sdh.control.auth.jwt.audience`, and `.audience-claim` (`aud`, or `client_id`) |
| `iat`, `exp` | present, and no more than `max-lifetime` apart; the API refuses a token issued for longer, whatever its time left | `sdh.control.auth.jwt.max-lifetime` (`1h` by default; the profile allows up to `90m`, for Entra ID's default, §4.1) |
| the principal claim | present, unique, immutable | `sdh.control.auth.jwt.principal-claim` |
| the roles claim | a JSON list of strings (or one space-separated string), holding the values the mapping lists: a top-level claim, or a path into an object such as Keycloak's `realm_access.roles` | `sdh.control.auth.jwt.roles-claim` |
| `alg` | RS256–512, PS256–512 or ES256–512 | — |

The roles claim is found by its name first, so a custom claim named by a URL (`https://example.com/roles`) works
as it is; only when no claim has that name is it read as a path, a dot between each object's name and the next.

And the provider must, for every sign-in to the operators' client:
- **require MFA**, through its own policy, **and say so in the access token**: an `acr` value, or an `amr` method,
  that only a multi-factor sign-in gets. Name it in `sdh.control.auth.jwt.mfa.acr` or `.amr`. Either claim may be a
  single value or a list, and either may be read under another name (`mfa.acr-claim`, `mfa.amr-claim`), for
  providers that use one (Entra ID's `acrs`, an Okta hook's claim). A token without it
  is refused, and under the `hipaa` profile a control API that names neither doesn't start (`control-mfa`). Where
  the provider's access tokens can't carry it, waive `control-mfa` with a reason naming the provider's policy that
  enforces MFA, and keep that policy with the security official's record. Each provider's way is below;
  none has been tried against a real tenant (§8);
- end the session after the customer's idle and absolute limits (automatic logoff);
- not let a long-lived refresh token stand in for signing in: refresh tokens no longer than the sign-in session.

### 4.1 Microsoft Entra ID

1. **Register the API.** App registrations → New registration, `sdh-control-api`, single tenant. Under *Expose an
   API*, set the Application ID URI (for example `api://sdh-control`) and add a scope, `control.access`, that
   admins and users can consent to.
2. **Ask for version 2 tokens.** In the API registration's manifest, set `requestedAccessTokenVersion` to `2`.
   Then the issuer is `https://login.microsoftonline.com/<tenant-id>/v2.0` and `aud` is the API registration's
   **application (client) ID**, a GUID, not the Application ID URI. With version 1 tokens the issuer is
   `https://sts.windows.net/<tenant-id>/` and `aud` is the URI. Whichever you choose, set both settings to match.
3. **App roles, not groups.** Under *App roles*, add one role per line of the mapping (display name, value such as
   `sdh-operators`, allowed member types *Users/Groups*). In Enterprise applications → `sdh-control-api` → *Users
   and groups*, assign each role to its group; turn on *Assignment required*. App roles arrive in the `roles`
   claim. Group claims arrive as object IDs, and are left out of the token past a limit of groups (the *overage*),
   which the API can't follow; app roles have neither problem.
4. **The lifetime.** Entra ID gives an access token a random lifetime of 60 to 90 minutes by default, so with the
   API's default `max-lifetime` of an hour most of its tokens would be refused. Set `max-lifetime: 90m`, which the
   `hipaa` profile allows without a waiver for this reason. Or, to keep an hour, create a token lifetime policy
   with `AccessTokenLifetime` of `01:00:00` (Microsoft Graph, `tokenLifetimePolicy`) and assign it to the API's
   service principal; Microsoft documents that tenants using Conditional Access *sign-in frequency* can't override
   the default variation that way. Neither covers clients that negotiate continuous access evaluation, whose
   tokens live for up to 28 hours and are refused; check a real token (§6) either way.
5. **The operators' client.** A second registration, `sdh-control-cli`, a public client: under *Authentication*,
   *Allow public client flows* (for the device code flow), or a mobile and desktop redirect URI
   `http://localhost` for code with PKCE. Under *API permissions*, add `sdh-control-api`'s `control.access`, and
   grant admin consent.
6. **MFA.** A Conditional Access policy for the operators' groups, with `sdh-control-api` as the target resource,
   granting access only with MFA (phishing-resistant strength where you can). **The claim:** Microsoft's answers
   say `amr` is in version 1 tokens only, not version 2. With version 2 tokens, use an *authentication context*:
   create one (for example `c1`, "control API: MFA") under Conditional Access → Authentication contexts, make the
   policy above target it as well as the app, and have the operators' client ask for it in its token request
   (`claims={"access_token":{"acrs":{"essential":true,"value":"c1"}}}`). The access token then lists the contexts
   the sign-in met in `acrs`: set `mfa: { acr: [c1], acr-claim: acrs }`. Or ask for version 1 tokens (step 2's
   other choice) and set `mfa: { amr: [mfa] }`; or waive `control-mfa`, naming the Conditional Access policy.
   Authentication contexts need Entra ID P1. Check a real token (§6) for `acrs` or `amr` before relying on it.

Settings: `issuer-uri: https://login.microsoftonline.com/<tenant-id>/v2.0`, `audience: <api-client-id>`,
`principal-claim: oid`, `roles-claim: roles`, `max-lifetime: 90m`, `mfa: { acr: [c1], acr-claim: acrs }`. `oid`
is the person's object ID in the tenant: unique and never reused. The scope a client asks for is
`api://sdh-control/control.access`.

### 4.2 Okta

1. **A custom authorization server.** Security → API → Authorization Servers → Add, with the audience
   `sdh-control`. The org authorization server can't issue tokens for your own APIs. Its issuer is
   `https://<org>.okta.com/oauth2/<server-id>`, shown on the server's page.
2. **A scope,** `control.access`.
3. **A groups claim.** Claims → Add: name `groups`, include in the *access token*, value type *Groups*, filter
   *Starts with* `sdh-`, so only these groups go in the token.
4. **An access policy** for the operators' client, and a rule allowing its grant types (device authorization, or
   authorization code), the scope `control.access`, an access token lifetime of **1 hour** or less, and refresh
   tokens no longer than the session.
5. **The operators' client.** Applications → Create App Integration → OIDC → *Native application*, with the device
   authorization grant or authorization code with PKCE, assigned to the operators' groups.
6. **MFA.** An authentication policy on that application requiring two factors (phishing-resistant where you
   can). **The claim:** Okta puts `amr` in the ID token, not a custom authorization server's access token. A token
   inline hook can add the session's factors to the access token under a claim of its own, such as
   `session_amr`; then set `mfa: { amr: [mfa], amr-claim: session_amr }` (or `amr` alone if the hook names it
   so). Without the hook, waive `control-mfa`, naming the authentication policy.

Settings: `issuer-uri: https://<org>.okta.com/oauth2/<server-id>`, `audience: sdh-control`, `principal-claim: uid`,
`roles-claim: groups`. **Not `sub`:** in an Okta access token `sub` is by default the person's login, often an
e-mail address; `uid` is their Okta user ID, which isn't reused.

### 4.3 Keycloak

1. **A client for the operators,** `sdh-control-cli` in the realm: *Client authentication* off (public), *OAuth 2.0
   Device Authorization Grant* on, or *Standard flow* with PKCE method `S256`.
2. **The audience.** A client scope `sdh-control`, with an *Audience* mapper whose included custom audience is
   `sdh-control`, added to access tokens; add the scope to the client as a default scope. Without it, Keycloak's
   access tokens don't name the API.
3. **Groups.** Realm groups `sdh-viewers` and the rest. In the same client scope, a *Group Membership* mapper:
   token claim name `groups`, *Full group path* **off** (otherwise the values are `/sdh-viewers`), added to the
   access token.
4. **The lifetime.** Realm settings → Tokens → *Access Token Lifespan*: the default five minutes is fine; never
   over an hour. Set the SSO session idle and maximum to the customer's logoff limits.
5. **MFA.** Require OTP or WebAuthn in the browser and device flows (a required action, or a conditional step in
   the authentication flow), for the operators' groups at least. **The claim:** give the step with the second
   factor a level of authentication (a *Condition - Level Of Authentication* in the flow), map a name to that level
   in the realm's *ACR to LoA mapping* (for example `mfa` to `2`), and make the client ask for it by default. The
   access token's `acr` is then that name after a two-factor sign-in.

Settings: `issuer-uri: https://<keycloak-host>/realms/<realm>`, `audience: sdh-control`, `principal-claim: sub`
(the user's ID, a UUID), `roles-claim: groups`, `mfa: { acr: [mfa] }`. With realm roles instead of groups, no
mapper is needed: `roles-claim: realm_access.roles`.

### 4.4 Amazon Cognito

A Cognito user pool's access token carries `client_id` and **no `aud`**, unless it is requested with a resource
binding (the `resource` parameter, for a resource server you define). Either:
- **check `client_id`:** set `audience-claim: client_id` and `audience` to the operators' app client's ID. Cognito's
  ID tokens name the client in `aud`, not `client_id`, so they are still refused. Any API that accepts that
  client's tokens accepts the same tokens, so give the operators' client to the control API alone; or
- **bind the resource:** define a resource server with the identifier `sdh-control`, have the operators' client
  ask for `resource=sdh-control`, and keep `audience-claim: aud`. Check that your client tool can send the
  parameter.

Groups arrive in `cognito:groups`.

Cognito lists the factors a user completed in the access token's `amr` (such as `pwd`, `otp`, `mfa`), and a user
federated from another provider gets `fed` instead: require MFA in the user pool, and for federated users at
their own provider, whose tokens then can't show it (waive `control-mfa` for such a pool, naming the policy).

Settings: `issuer-uri: https://cognito-idp.<region>.amazonaws.com/<user-pool-id>`, `audience: <app-client-id>`,
`audience-claim: client_id` (or `audience: sdh-control` with a resource binding), `principal-claim: sub`,
`roles-claim: cognito:groups`, `mfa: { amr: [mfa] }`.

### 4.5 Other providers

Any provider works that issues **JWT access tokens for an API of your own**, with an asymmetric signature and a
discovery document at `<issuer>/.well-known/openid-configuration` (PingFederate, Auth0, ForgeRock, AD FS and
others). A provider whose access tokens are opaque, or are meant only for its own APIs, can't be used directly:
federate it through one that issues them. Where the pods can't reach the discovery document, set
`sdh.control.auth.jwt.jwk-set-uri` to a key set they can reach; the issuer is still checked.

## 5. In the pipeline

1. **The settings,** in each stage's ConfigMap `sdh-control-<stage>` (`application.yml`), the same on all four:

   ```yaml
   sdh:
     control:
       tls: { certificate: /run/control/tls.crt, key: /run/control/tls.key }
       auth:
         mode: jwt
         jwt:
           issuer-uri: https://<issuer>          # exactly the tokens' iss
           audience: sdh-control                 # exactly what the tokens' aud holds
           audience-claim: aud                   # §4.4: client_id for Cognito without a resource binding
           principal-claim: oid                  # §4: oid, uid or sub
           roles-claim: roles                    # §4: roles, groups, cognito:groups or realm_access.roles
           max-lifetime: 1h                      # §4.1: 90m for Entra ID's default lifetimes
           mfa: { amr: [mfa] }                   # §4: what shows an MFA sign-in, acr or amr
       permissions:                              # the approved mapping; nothing is granted unless listed
         "[pipeline.view]": [sdh-viewers, sdh-operators, sdh-debuggers,
                             sdh-vendor-debuggers, sdh-debug-approvers]
         "[pipeline.operate]": [sdh-operators]
         "[phi.export]": [sdh-phi-export]
         "[data.shape]": [sdh-data-shape]
         "[phi.break-glass]": [sdh-break-glass]
         "[audit.read]": [sdh-auditors]
         "[audit.admin]": [sdh-audit-admins]
         "[keys.admin]": [sdh-key-admins]
         "[data.admin]": [sdh-data-admins]
         "[accounting.acknowledge]": [sdh-accounting-reviewers]
         "[accounting.deliver]": [sdh-fhir-loader]
         "[debug.request]": [sdh-debuggers, sdh-vendor-debuggers]
         "[phi.debug]": [sdh-debuggers, sdh-vendor-debuggers]
         "[debug.approve]": [sdh-debug-approvers]
   ```

   The values in `permissions` are those the roles claim carries: role values, group names, or (for Entra ID
   group claims) object IDs. The brackets keep each permission's dot.
2. **The egress.** The control pods' NetworkPolicy must let them reach the issuer on 443, for its discovery
   document and key set. Where the provider is outside the cluster's allowed egress, use `jwk-set-uri` (§4.5).
3. **Apply and restart:** `kubectl apply` the ConfigMaps, then `kubectl rollout restart deploy/sdh-control-<stage>`
   for each stage. A pod that can't read a setting it needs refuses to start and names it. A pod that can't reach
   the provider starts, and refuses calls until it can fetch the keys.
4. **The ingress,** CONTROL-API-DEPLOYMENT.md §2.2. It passes the `Authorization` header through and never logs it.

## 6. Getting a token, and checking it

### 6.1 A token on the operator's workstation

Use the customer's approved OIDC command-line client. Without one, the device authorization grant needs only
`curl` and `jq` (the endpoints come from the provider's discovery document):

```bash
issuer=https://<issuer>; client=<operators-client-id>; scope='openid <api-scope>'
conf=$(curl -sS "$issuer/.well-known/openid-configuration")
device=$(curl -sS -d "client_id=$client" --data-urlencode "scope=$scope" \
  "$(jq -r .device_authorization_endpoint <<<"$conf")")
echo "Open $(jq -r .verification_uri <<<"$device") and enter $(jq -r .user_code <<<"$device")"
while sleep "$(jq -r '.interval // 5' <<<"$device")"; do
  answer=$(curl -sS -d "client_id=$client" -d "device_code=$(jq -r .device_code <<<"$device")" \
    -d grant_type=urn:ietf:params:oauth:grant-type:device_code "$(jq -r .token_endpoint <<<"$conf")")
  token=$(jq -r '.access_token // empty' <<<"$answer") && [ -n "$token" ] && break
done
```

`<api-scope>` is `api://sdh-control/control.access` on Entra ID, `control.access` on Okta, and nothing more on
Keycloak, whose default scope adds the audience. Keep the token in a shell variable, never in a file or the shell
history, and don't paste it into a ticket: it is a credential for an hour.

### 6.2 Read the token before calling

```bash
jq -R 'split(".")[1] | gsub("-";"+") | gsub("_";"/") | . + ("=" * ((4 - length % 4) % 4)) | @base64d | fromjson
  | {iss, aud, lifetime: (.exp - .iat), oid, uid, sub, roles, groups}' <<<"$token"
```

Check `iss` and `aud` (or `client_id`) against the settings character for character, `lifetime` at or under
`max-lifetime` (3600 for an hour, 5400 for `90m`), the principal claim present, and the roles claim holding the
values the mapping lists.

### 6.3 Call it

```bash
base=https://<control-host>/pipelines/<pipeline>/stages/split/api/v1
curl -sS --fail-with-body -H "Authorization: Bearer $token" "$base/status"
```

Then run CONTROL-API-DEPLOYMENT.md §8's checklist on each stage: no token, an expired token and a token for another
audience refused with `401`; a viewer's `POST /pause` refused with `403 permission-required`; the same mapping on
every stage in `GET /settings`; and each refusal in the audit (`control.unauthenticated`, or the operation's event
with `decision=denied`). Record the results with the change.

## 7. When it doesn't work

The API's `401` says only `unauthenticated`. Its audit event, `control.unauthenticated`, names the class of the
reason in `sdh.reason`, never a claim's value; read it, and the token (§6.2):

| `sdh.reason` | What was wrong |
|---|---|
| `no-credential` | no bearer token, or no client certificate |
| `signature` | the token couldn't be read, or wasn't signed by the issuer's keys (another key, HS256) |
| `keys-unavailable` | the issuer's key set couldn't be fetched |
| `issuer` | `iss` isn't `issuer-uri` |
| `audience` | the audience claim doesn't name `audience` |
| `expired` | past `exp`, or before `nbf` (a minute's clock skew is allowed) |
| `lifetime` | issued for longer than `max-lifetime`, or with no `iat` or `exp` |
| `mfa` | no accepted `acr` value or `amr` method |
| `principal` | no principal claim, or one too long or with control characters |
| `not-listed` | a client certificate whose subject has no roles |
| `other` | another of Spring Security's checks (such as the token's `typ`) |

| What you see | Likely cause | Fix |
|---|---|---|
| `401` on every call; the token looks right | `iss` differs from `issuer-uri`, often by a trailing `/` or a version path (Entra ID `v2.0`) | copy `iss` from a real token |
| `401`; `aud` holds something else | Entra ID: version 2 tokens carry the client ID; Keycloak: no audience mapper; Cognito: no resource binding | §4.1 step 2, §4.3 step 2, §4.4 |
| `401` for some tokens, not others (`lifetime`) | the lifetime is over `max-lifetime`: Entra ID's default 60–90 minutes | §4.1 step 4 |
| `401` with an HS256 token | an HMAC-signed token | sign with the provider's asymmetric key |
| `401` until a pod restarts | the pods couldn't reach the issuer's key set, or the provider rotated keys and they can't fetch the new ones | §5 step 2 |
| `403 permission-required` for someone who should have it | the roles claim is missing, nested under a path `roles-claim` doesn't give, a full group path (`/sdh-operators`), group IDs where the mapping has names, or past Entra ID's group overage | §4; compare §6.2's output with `GET /settings` |
| `403` only on one stage | that stage's mapping differs | the same ConfigMap on all four (§5) |
| A person removed from a group still gets in | their current token is still valid | at most `max-lifetime`; to stop them now, disable the account and remove their sealing keys (IDENTITY.md §8) |
| The audit names the wrong person, or changes their name | the principal claim is an e-mail or login, or was changed | §3 step 3; re-register their sealing keys under the new name |

## 8. Findings

- **No real identity provider has been connected.** The harness uses its own test issuer; §4's steps are from the
  providers' documentation, untested here.
- **MFA in the access token depends on the provider** (since 2026-11-28, `control-mfa`). Keycloak (`acr`) and
  Cognito (`amr`) put it there. By Microsoft's and Okta's own forums, Entra ID's version 2 tokens and Okta's
  custom authorization servers don't carry `amr`; since 2026-11-29 (DESIGN.md (gd)) the API reads Entra ID's
  authentication contexts (`acrs`) and a hook's claim of another name (§4.1 step 6, §4.2 step 6), untried
  against either provider.
- **Entra ID's default token lifetime** (60–90 minutes) is allowed by a `max-lifetime` of `90m`, which the
  profile accepts without a waiver since 2026-11-29 (DESIGN.md (gd)). The limit stays on the token's issued
  lifetime (`exp − iat`), not its time left: checking the time left would refuse a 90-minute token for its
  first half hour and accept it after. Tokens of continuous access evaluation, up to 28 hours, are still refused.
- **The roles claim may be a path** (`realm_access.roles`) and **Cognito's `client_id` may be the audience**,
  both since 2026-11-29 (DESIGN.md (gd)), untried against Keycloak and Cognito.
- **A refusal names the class of its reason** in the audit (§7) since 2026-11-29, still naming no claim's value;
  the caller's `401` still says only `unauthenticated`.

## Sources

| Statement | Source |
|---|---|
| The token checks, the lifetime as `exp − iat`, the audience claim, the signing algorithms, key set discovery | `connector-stage` `control/ControlConfiguration` (`jwtDecoder`, `validator`, `audience`, `lifetime`, `SIGNATURES`) |
| The roles claim: a list or space-separated string, by name or path | `ControlConfiguration.roles`, `.claim`; `ControlSettings.Jwt` |
| The refusal's audit event and its reason classes | `ControlConfiguration.unauthenticated`, `.Refusal`; AUDIT-EVENTS.md §6.3 |
| The profile's 90-minute limit | `connector-runtime` `compliance/ComplianceRules.CONTROL_TOKEN_LIMIT` |
| Control Deployments, Services, ports, paths | each kit's README, "Control API"; CONTROL-API-DEPLOYMENT.md §1, §2 |
| The harness's issuer | `control-harness` `TestIssuer` |
| Entra ID: 60–90 minute default, token lifetime policies and their limits | [Microsoft: access tokens](https://learn.microsoft.com/en-us/entra/identity-platform/access-tokens); [Microsoft: configurable token lifetimes](https://learn.microsoft.com/en-us/entra/identity-platform/configurable-token-lifetimes) |
| Okta: custom authorization servers, `uid` and `sub`, the groups claim | [Okta: authorization servers](https://developer.okta.com/docs/concepts/auth-servers/); [Okta: claims and scopes](https://developer.okta.com/docs/concepts/oauth-claims/); [Okta: groups claim on a custom authorization server](https://developer.okta.com/docs/guides/customize-tokens-groups-claim/add-groups-claim-custom-as/) |
| MFA claims: Entra ID's `amr` in version 1 tokens only; Okta's `amr` in ID tokens, an inline hook for access tokens; Cognito's `amr` and `fed` | [Microsoft Q&A: amr in v2.0 tokens](https://learn.microsoft.com/en-us/answers/questions/953276/is-there-an-option-to-add-an-optional-oidc-claim-a); [Microsoft: access token claims](https://learn.microsoft.com/en-us/entra/identity-platform/access-token-claims-reference); [Okta forum: amr in an access token](https://devforum.okta.com/t/how-to-add-session-amr-to-access-token-custom-claim/21972); [AWS: Cognito step-up authentication](https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-step-up-authentication.html) |
| Entra ID: authentication contexts, the `acrs` claim and the claims request | [Microsoft: developer guide to Conditional Access authentication context](https://learn.microsoft.com/entra/identity-platform/developer-guide-conditional-access-authentication-context); [Microsoft: claims challenges and claims requests](https://learn.microsoft.com/entra/identity-platform/claims-challenge); [Microsoft Graph: authenticationContextClassReference](https://learn.microsoft.com/graph/api/resources/authenticationcontextclassreference) |
| Keycloak: `acr` from a level of authentication | [Keycloak forum: checking the ACR level](https://forum.keycloak.org/t/how-to-check-acr-level-to-decide-when-step-up-authentication-is-needed/23346) |
| Cognito: `client_id` and no `aud` unless resource-bound | [AWS: the access token](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-using-the-access-token.html); [AWS: verifying JWTs](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-using-tokens-verifying-a-jwt.html) |
