//! The ignore list: which paths are never stored.
//!
//! Patterns use the same syntax as `.gitignore`. They come from two places:
//! the built-in [`DEFAULT_IGNORES`] and the `.lifeboatignore` file at the top
//! of the folder. A local state folder `.lifeboat/` is always ignored, at
//! any depth (a connected folder nested inside another one keeps its own
//! identity out of the outer store), even if a pattern tries to un-ignore
//! it.

use std::path::{Component, Path};

use ignore::gitignore::{Gitignore, GitignoreBuilder};

use crate::error::{Error, Result};
use crate::local::STATE_DIR;

/// Name of the ignore file at the top of the folder.
pub const IGNORE_FILE: &str = ".lifeboatignore";

/// Patterns that are always active. Things in here can be downloaded or
/// rebuilt again, so storing them would only cost money. The last two are
/// lifeboat's own hidden temporary files of `cat --output` and `restore`
/// (normally in `.lifeboat/tmp/`, but next to the target outside a
/// connected folder); a half-written one must never be committed.
pub const DEFAULT_IGNORES: &[&str] = &[
    "node_modules/",
    ".cache/",
    ".*.lifeboat-cat-*",
    ".*.lifeboat-restore-*",
];

/// Compiled ignore patterns for one folder.
pub(crate) struct IgnoreRules {
    matcher: Gitignore,
}

impl IgnoreRules {
    /// Loads the defaults plus `<root>/.lifeboatignore` (if it exists).
    pub(crate) fn load(root: &Path) -> Result<Self> {
        let mut builder = GitignoreBuilder::new(root);
        for pattern in DEFAULT_IGNORES {
            builder
                .add_line(None, pattern)
                .expect("built-in ignore patterns are valid");
        }
        let file = root.join(IGNORE_FILE);
        if file.is_file() {
            if let Some(err) = builder.add(&file) {
                return Err(Error::Invalid(format!("{}: {err}", file.display())));
            }
        }
        let matcher = builder
            .build()
            .map_err(|e| Error::Invalid(format!("{}: {e}", file.display())))?;
        Ok(Self { matcher })
    }

    /// Is this path (relative to the folder) ignored? A path is also ignored
    /// when one of its parent folders is.
    pub(crate) fn is_ignored(&self, rel: &Path, is_dir: bool) -> bool {
        let state_dir = Component::Normal(STATE_DIR.as_ref());
        if rel.components().any(|c| c == state_dir) {
            return true;
        }
        if rel.as_os_str().is_empty() {
            return false;
        }
        self.matcher
            .matched_path_or_any_parents(rel, is_dir)
            .is_ignore()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_custom_patterns() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(IGNORE_FILE), "*.tmp\nbuild/\n!keep.tmp\n").unwrap();
        let rules = IgnoreRules::load(dir.path()).unwrap();
        let ignored = |p: &str, d: bool| rules.is_ignored(Path::new(p), d);

        assert!(ignored("node_modules", true));
        assert!(ignored("web/node_modules/react/index.js", false));
        assert!(ignored(".cache/x", false));
        assert!(ignored(".lifeboat", true));
        assert!(ignored(".lifeboat/state.json", false));
        assert!(ignored("nested/.lifeboat", true));
        assert!(ignored("nested/.lifeboat/config.json", false));
        assert!(ignored("a.tmp", false));
        assert!(ignored("build/out.bin", false));
        assert!(!ignored("keep.tmp", false));
        assert!(!ignored("events/0000001.edn", false));
        assert!(!ignored(IGNORE_FILE, false));
        assert!(ignored(".notes.md.lifeboat-cat-123-456", false));
        assert!(ignored("sub/.copy.lifeboat-restore-123-456", true));
        assert!(!ignored("lifeboat-cat.md", false));
    }
}
