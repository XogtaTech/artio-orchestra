# Tidal fixture provenance

No public Tidal job-definition dumps exist (exports require the licensed
Transporter utility). `tes_job_create.xml` follows the documented TES servlet
XML contract from Cisco's official "TWA REST API Reference Guide" (Job.create
example, page 38) — the format every Tidal customer can dump through their own
REST API. The legacy `finance_close.json` shape is Artio Orchestra-defined and kept for
regression only.
