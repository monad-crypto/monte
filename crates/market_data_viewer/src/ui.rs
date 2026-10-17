//! The viewer page, assembled at compile time from the files in `ui/`.

pub(crate) const INDEX_HTML: &str = concat!(
    r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Market Data Viewer</title>
<style>
"#,
    include_str!("ui/viewer.css"),
    include_str!("../../../apps/market-data-viewer/market-filters.css"),
    r#"
</style>
</head>
"#,
    include_str!("ui/body.html"),
    "<script>\n",
    include_str!("../../../apps/market-data-viewer/market-filters.js"),
    "\n\n",
    include_str!("ui/viewer.js"),
    r#"</script>
</body>
</html>
"#
);
