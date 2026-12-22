# @intx/admin-ui

The browser single-page application operators use to manage the
control plane. A React 19 app built and served with Vite, talking
to the hub API through `@intx/hub-client`.

`src/main.tsx` mounts the React root, installs a TanStack Query
client, and renders the TanStack Router defined in `src/router.tsx`.
The router gates every authenticated route behind a `/api/me`
session check (redirecting to `/login` on failure) and exposes the
tenant-management console: a dashboard plus per-tenant pages for
approvals, principals, roles, grants, credentials, wallets,
offerings, models, model providers, model offerings, and workflows,
each with a list and detail view, plus a detail view for each run.

Develop with `bun run dev` (Vite dev server), build with
`bun run build`, and preview a production build with
`bun run preview`. The dev server proxies `/api` and `/ws`, and the
preview server proxies `/api`, to the hub at `ADMIN_UI_HUB_ORIGIN`
(default `http://localhost:3000`). Both send that origin as the `Origin`
header on `/api` requests. `bin/dev` sets `ADMIN_UI_HUB_ORIGIN` from the
hub's `PORT`; a direct `bun run dev` reads it from the shell. If the hub
runs on another port, `BETTER_AUTH_BASE_URL` must match that port, or
auth requests that carry a session cookie fail with 403.
