# Dashboard fonts

- Britti Sans Variable: copied from `monad-exp/ts-project-template`,
  `apps/frontend-template/src/fonts/britti-sans-variable.woff2`.
  This is the template's proprietary Monad display font.
- Inter (400, 500, 600) and Roboto Mono (400, 500): Google Fonts, downloaded
  from the CSS response for these families on 2026-09-19.

## Loading

The dashboard serves fonts locally.
It does not request Google Fonts during page load.
The dashboard uses the template's MDS-2026 light appearance. Status foregrounds
and muted text use stronger shades for small data text on light backgrounds.
