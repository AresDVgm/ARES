# Security

Do not commit data directories, SQLite files, credentials, bot tokens, invitations, session tokens or private watchlists. Keep private files restricted to the service account. Run on loopback for local development; never expose the internal HTTP port directly. A public deployment needs an independent review, HTTPS, dedicated RPC, abuse controls, operational monitoring and tested encrypted backups. This beta is not audited or production-ready.

Report a vulnerability privately through GitHub's private security reporting once configured by the maintainer. Until then do not post exploit details, private addresses or tokens in public issues. No reporting mailbox is included in this preparation snapshot.
