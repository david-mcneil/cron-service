//! Checks that the code in `code-guide.html` is the code of the service.

use std::fs;
use std::path::Path;

/// Stands for lines that an excerpt leaves out.
const LEFT_OUT: &str = "// …";

#[test]
fn the_guide_shows_the_code_as_it_is() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let read = |file: &str| fs::read_to_string(root.join(file)).unwrap();
    let guide = read("code-guide.html");

    let excerpts: Vec<_> = guide.split("<pre data-from=\"").skip(1).collect();
    assert!(!excerpts.is_empty());
    for excerpt in excerpts {
        let (file, rest) = excerpt.split_once("\">").unwrap();
        let (shown, _) = rest.split_once("</pre>").unwrap();
        let shown = without_indentation(&shown.replace("&lt;", "<").replace("&amp;", "&"));
        let code = without_indentation(&read(file));
        // The parts have to be in the file in the same order.
        let mut rest = code.as_str();
        for part in shown.split(&format!("\n{LEFT_OUT}\n")) {
            let found = rest.split_once(part);
            (_, rest) = found.unwrap_or_else(|| panic!("{file} does not have this:\n{part}"));
        }
    }
}

fn without_indentation(text: &str) -> String {
    let lines: Vec<_> = text.lines().map(str::trim).collect();
    lines.join("\n")
}
