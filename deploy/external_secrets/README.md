# deploy/external_secrets — ESO contract

External Secrets Operator resources so a uniform secret reference resolves to the
right backend per overlay (Secrets Manager / Key Vault / Secret Manager / Vault).

`contract.json` defines the Kubernetes Secret names and keys consumed by the
Artio Orchestra Helm charts. Provider-specific authentication and remote key syntax remain
in `deploy/overlays/*`; `validate.py` verifies that every overlay materializes
the same local contract without embedding credentials.

Run the validation directly with:

```bash
python deploy/external_secrets/validate.py
```
