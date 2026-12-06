# Frontend Architecture

The Phase 10 frontend is a React 18, Vite, TypeScript, Tailwind CSS, Recharts, and Lucide application under `frontend/`.

## Structure

- `src/App.tsx`: application routing, layout, and integrated dashboard pages
- `src/services/api.ts`: centralized authenticated API client
- `src/index.css`: theme, layout, table, chart, feedback, and responsive styles
- `src/vite-env.d.ts`: Vite environment type declarations

## Authentication

The login page exchanges credentials with `POST /api/v1/auth/token`. The bearer token and role are stored in `sessionStorage`, not `localStorage`. This is appropriate for local development but browser-accessible storage is not as strong as an HttpOnly secure cookie. A future production implementation should move token issuance and refresh handling to secure HttpOnly cookies.

## Data access

Protected pages call the real FastAPI endpoints. Loading, empty, API-error, and service-unavailable states are displayed without fake dashboard statistics. Manual refresh is available where the page needs it.

## Security

- API tokens are attached centrally as bearer headers.
- Tokens are removed on 401 responses.
- Administrative issue updates and pipeline triggers are role-gated in the UI and remain server-authorized by the backend.
