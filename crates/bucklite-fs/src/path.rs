use bucklite_core::{BuckliteError, Result};

/// Normalizes and validates a POSIX-style VFS path.
///
/// Rules:
/// - Must start with `/`.
/// - Must not contain NUL bytes.
/// - Collapses repeated slashes (`//` -> `/`).
/// - Rejects `.` and `..` path segments.
/// - Strips trailing `/` except for the root path `"/"`.
pub fn normalize_path(path: &str) -> Result<String> {
    if path.is_empty() || !path.starts_with('/') {
        return Err(BuckliteError::invalid_input(format!(
            "VFS path must start with '/': {path:?}"
        )));
    }
    if path.contains('\0') {
        return Err(BuckliteError::invalid_input(format!(
            "VFS path must not contain NUL bytes: {path:?}"
        )));
    }
    let mut parts = Vec::new();
    for seg in path.split('/') {
        if seg.is_empty() {
            continue;
        }
        if seg == "." || seg == ".." {
            return Err(BuckliteError::invalid_input(format!(
                "VFS path must not contain '.' or '..' segments: {path:?}"
            )));
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

/// Splits a normalized path into its individual component names (empty for `"/"`).
pub fn path_components(normalized: &str) -> Vec<&str> {
    if normalized == "/" {
        Vec::new()
    } else {
        normalized[1..].split('/').collect()
    }
}

/// Splits a normalized non-root path into `(parent_path, name)`.
pub fn split_parent(normalized: &str) -> Result<(String, String)> {
    if normalized == "/" {
        return Err(BuckliteError::invalid_input("root path '/' has no parent"));
    }
    match normalized.rsplit_once('/') {
        Some(("", name)) => Ok(("/".to_string(), name.to_string())),
        Some((parent, name)) => Ok((parent.to_string(), name.to_string())),
        None => Err(BuckliteError::invalid_input(format!(
            "invalid normalized path: {normalized:?}"
        ))),
    }
}

/// Joins a normalized parent path and a single child segment name.
pub fn join_child(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_and_splits_paths() {
        assert_eq!(normalize_path("/").unwrap(), "/");
        assert_eq!(normalize_path("///").unwrap(), "/");
        assert_eq!(normalize_path("/a//b/c/").unwrap(), "/a/b/c");
        assert_eq!(path_components("/"), Vec::<&str>::new());
        assert_eq!(path_components("/a/b/c"), vec!["a", "b", "c"]);
        assert_eq!(
            split_parent("/report.pdf").unwrap(),
            ("/".to_string(), "report.pdf".to_string())
        );
        assert_eq!(
            split_parent("/a/b/c").unwrap(),
            ("/a/b".to_string(), "c".to_string())
        );
        assert_eq!(join_child("/", "a"), "/a");
        assert_eq!(join_child("/a", "b"), "/a/b");
    }

    #[test]
    fn rejects_invalid_paths() {
        assert!(normalize_path("").is_err());
        assert!(normalize_path("relative/path").is_err());
        assert!(normalize_path("/a/../b").is_err());
        assert!(normalize_path("/a/./b").is_err());
        assert!(normalize_path("/a\0b").is_err());
    }
}
