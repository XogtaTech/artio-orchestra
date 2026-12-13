# Workload-identity trust wiring (G4 deployment-owned acceptance)

Artio Orchestra mints leases against identity references (`irsa:…`, `gke-wi:…`,
`azure-wi:…`, `spiffe:…`, `vault:…`). The references are only as real as the
trust plane behind them: these templates document the minimum IAM resources an
installation must create so each scheme resolves to a working workload
identity. Everything here is environment-owned; nothing in this directory is
applied by Artio Orchestra's charts.

| Scheme | Trust resource | Artio Orchestra side |
| --- | --- | --- |
| `irsa:` | EKS OIDC provider + IAM role trusting the agent service account (see `irsa-trust-policy.example.json`) | ServiceAccount annotation `eks.amazonaws.com/role-arn`, `runtime_identity_ref: irsa:<role-name>` |
| `gke-wi:` | Google IAM service account + Workload Identity Federation binding to the agent Kubernetes service account (`gke-wi-role-binding.example.yaml`) | Workload-enabled namespace/SA, `runtime_identity_ref: gke-wi:<sa-email>` |
| `azure-wi:` | Managed identity + federated identity credential on the cluster OIDC issuer (`azure-federated-credential.example.json`) | Pod label `azure.workload.identity/use: "true"`, `runtime_identity_ref: azure-wi:<client-id-or-name>` |
| `spiffe:` | SPIFFE server / trust domain registration | `runtime_identity_ref: spiffe://<trust-domain>/<path>` |
| `vault:` | Vault auth backend + policy granting `read` on the referenced credential path | `ARTIO_ORCHESTRA_VAULT_*` session configuration, `identity_ref: vault:<path>` |
| `oidc-exchange:` | Per cloud: an IAM OIDC provider + role trusting Orchestra's issuer with pinned `sub` (`aws-identity-exchange-trust-policy.example.json`); a workload identity pool provider + `roles/iam.workloadIdentityUser` binding; or an Entra federated identity credential | A profile in `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE` (`identity-exchange.example.json`), the issuer key pair, `runtime_identity_ref: oidc-exchange:<profile>`; see [docs/design/identity-exchange.md](../../docs/design/identity-exchange.md) |

## Live credential round-trip

`ci/livecheck_credentials.py` is the executable acceptance check. Run it once
per environment after wiring the trust plane; it fails closed when a check it
was asked to run cannot prove both issuance and expiry:

```sh
# Vault: full mint -> unwrap -> renew -> revoke through the real API.
ARTIO_ORCHESTRA_LIVECHECK_VAULT_ADDR=https://vault.internal:8200 \
ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN=<token> \
ARTIO_ORCHESTRA_LIVECHECK_VAULT_PATH=database/creds/finance-reader \
    python ci/livecheck_credentials.py --only vault

# IRSA: proves the pod's ambient identity resolves through the trust policy.
python ci/livecheck_credentials.py --only irsa        # requires AWS_ROLE_ARN + token file (in-cluster)

# GKE Workload Identity: metadata-server token with expiry.
python ci/livecheck_credentials.py --only gke-wi      # requires GCE metadata access

# Azure Workload Identity: federation exchange with expiry.
ARTIO_ORCHESTRA_LIVECHECK_AZURE_TENANT_ID=<tenant> \
ARTIO_ORCHESTRA_LIVECHECK_AZURE_CLIENT_ID=<client-id> \
    python ci/livecheck_credentials.py --only azure-wi
```

Every check asserts that the returned credential carries an expiry bounded by
the requested TTL and, where the provider supports it, that revocation or
renewal behaves before the script exits. Checks that were not requested are
reported as skipped; a requested check that cannot run is a failure, not a
skip.
