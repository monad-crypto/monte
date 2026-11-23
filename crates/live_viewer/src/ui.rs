//! The viewer page, assembled from the files in `ui/` and the shared market
//! filters. The binary embeds them at compile time; `--ui-from-source` reads
//! them from the source tree on every page load instead.

use anyhow::{Context, Result};
use std::borrow::Cow;
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

enum Part {
    Markup(&'static str),
    /// A path relative to `src/`, and the file's contents at build time.
    File(&'static str, &'static str),
}

macro_rules! file_part {
    ($path:literal) => {
        Part::File($path, include_str!($path))
    };
}

const PARTS: &[Part] = &[
    Part::Markup(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>LiveViewer</title>
<script>
try {
  const theme = localStorage.getItem("live-viewer-theme") ?? localStorage.getItem("market-data-viewer-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
} catch (_) { /* Storage can be unavailable in private browser contexts. */ }
</script>
<style>
"#,
    ),
    file_part!("ui/fonts.css"),
    file_part!("ui/viewer.css"),
    file_part!("../../../apps/live-viewer/market-filters.css"),
    Part::Markup(
        r#"
</style>
</head>
"#,
    ),
    file_part!("ui/body.html"),
    Part::Markup("<script>\n"),
    file_part!("../../../apps/live-viewer/market-filters.js"),
    Part::Markup("\n\n"),
    file_part!("ui/strategy_chart.js"),
    Part::Markup("\n\n"),
    file_part!("ui/viewer.js"),
    Part::Markup(
        r#"</script>
</body>
</html>
"#,
    ),
];

pub(crate) static INDEX_HTML: LazyLock<String> = LazyLock::new(|| {
    PARTS
        .iter()
        .map(|part| match part {
            Part::Markup(text) | Part::File(_, text) => *text,
        })
        .collect()
});

/// Show the mode from server configuration, independent of browser state.
pub(crate) fn with_read_only_tag(page: &str, read_only: bool) -> Cow<'_, str> {
    if read_only {
        Cow::Owned(page.replacen(
            "class=\"read-only-tag\" hidden",
            "class=\"read-only-tag\"",
            1,
        ))
    } else {
        Cow::Borrowed(page)
    }
}

/// The page as the source tree this binary was built from has it now, so a UI
/// edit shows on the next refresh without a rebuild or restart.
pub(crate) fn index_html_from_source() -> Result<String> {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut page = String::new();
    for part in PARTS {
        match part {
            Part::Markup(text) => page.push_str(text),
            Part::File(path, _) => {
                let path = src.join(path);
                let text = fs::read_to_string(&path)
                    .with_context(|| format!("failed to read {}", path.display()))?;
                page.push_str(&text);
            }
        }
    }
    Ok(page)
}
