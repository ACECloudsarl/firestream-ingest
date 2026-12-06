# Repository Guidelines

## Project Structure

- `ingest.js` handles HTTP PUT uploads for HLS media and writes files atomically. `transfers.js` pulls encoded assets from encoders with `aria2c`. `config.js` loads environment settings and the IP allowlist.
- `scripts/` contains poster and subtitle services, cold-storage workers, maintenance commands, and PostgreSQL schema files. `ecosystem.config.cjs` lists PM2 processes. `nginx.conf` and `ingest-firestream` provide Nginx configuration.
- Runtime media lives under `INGEST_DIR` and `MISC_DIR`. See `HOMEPAGE_COLD_STORAGE_INTEGRATION.md` for the restore API and homepage polling flow.

## Build and Local Development

- `npm ci` installs dependencies from `package-lock.json`. The service runs directly in Node.js without a build step.
- Copy `.env.example` to `.env` for local setup. Set `INGEST_DIR` and `MISC_DIR` to disposable paths and `DATABASE_URL` to a development database before starting services. Keep `.env` and generated `allowed_ips.json` out of commits.
- `npm start` starts the ingest server on port `2999` by default. `./updateservers.sh` refreshes the IP allowlist from PostgreSQL and signals ingest to reload it. Use `pm2 start ecosystem.config.cjs` on a configured deployment host to start the full service set.

## Coding Style and Naming

Use two-space indentation, single quotes, and no trailing semicolons in JavaScript. Match nearby code. Use ES modules for `.js` files and CommonJS for the PM2 `.cjs` file. Follow `camelCase` for functions and variables, `UPPER_SNAKE_CASE` for configuration constants, and kebab-case for script filenames. No formatter or linter is configured.

## Testing

There is no automated test suite or coverage threshold. Run `node --check ingest.js` or substitute each changed JavaScript file. Use `bash -n` for shell edits. With ingest running locally, `curl -fsS http://127.0.0.1:2999/health` should return JSON with `status` set to `ok`. Exercise changed upload or worker flows with disposable media and development services.

## Commits and Pull Requests

Use short, action-oriented commit subjects. Recent history mixes plain subjects with `fix:` and `feat:` prefixes. In the PR, explain the behavior change, list verification steps, link related issues when available, and flag any schema, configuration, or deployment changes.
